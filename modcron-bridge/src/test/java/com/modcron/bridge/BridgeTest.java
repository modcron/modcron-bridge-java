package com.modcron.bridge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.standin.MemoryWire;
import com.modcron.bridge.standin.StandInModcron;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

class BridgeTest {
  @BridgeEvent(name = "signup", description = "A visitor signed up")
  record Signup(String email, String name, Instant at) {}

  record InviteRequest(String email) {}

  record InviteLink(String url) {}

  record CreditRequest(String company) {}

  record CreditCheck(String company, int score) {}

  /** The app's handlers. */
  public static class Invites {
    final List<String> made = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "create-invite", description = "Makes an invite link for an email address")
    public InviteLink createInvite(InviteRequest request, BridgeContext context) {
      if (request.email().isBlank()) {
        throw new IllegalArgumentException("no email address");
      }
      made.add(request.email() + " " + context.messageId());
      return new InviteLink("https://example.com/invite/" + request.email());
    }
  }

  /** The stand-in's flows. */
  public static final class Flows {
    final List<JsonNode> signups = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "signup", description = "Takes signups")
    public void signup(JsonNode payload) {
      signups.add(payload);
    }

    @BridgeHandler(name = "credit-check", description = "Checks a company")
    public CreditCheck creditCheck(CreditRequest request) {
      return new CreditCheck(request.company(), 42);
    }
  }

  @TempDir Path dir;
  private Bridge app;
  private StandInModcron modcron;

  @AfterEach
  void stop() {
    if (modcron != null) {
      modcron.close();
    }
    if (app != null) {
      app.close();
    }
  }

  /** The web server has accepted a connection whose handshake has not come: the app closes it too when it stops. */
  @Test
  void anAppThatStopsClosesAConnectionStillInItsHandshake() {
    app = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).build();
    List<String> closes = new CopyOnWriteArrayList<>();
    Session session = app.accept(new Link() {
      @Override
      public CompletableFuture<Void> send(ByteBuffer message) {
        return CompletableFuture.completedFuture(null);
      }

      @Override
      public void close(String reason) {
        closes.add(reason);
      }
    });
    app.close();
    assertThat(session.isClosed()).isTrue();
    assertThat(closes).containsExactly("the app is stopping");
  }

  /** A connection can end just as it opens, and its end be told first: it must not be taken for the one in use. */
  @Test
  void aConnectionWhoseEndWasToldBeforeItsOpeningIsNotTheOneInUse() throws Exception {
    app = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).build();
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
        new MemoryWire(() -> app, 50));
    modcron.paste(app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text());
    modcron.start();
    awaitTrue(() -> app.status().isUp());
    java.lang.reflect.Field current = Bridge.class.getDeclaredField("current");
    current.setAccessible(true);
    Session ended = (Session) current.get(app);
    modcron.close();
    awaitTrue(ended::isClosed);
    awaitTrue(() -> !app.status().isUp());
    java.lang.reflect.Field listener = Bridge.class.getDeclaredField("sessionListener");
    listener.setAccessible(true);
    ((com.modcron.bridge.protocol.session.SessionListener) listener.get(app)).opened(ended, ended.otherHello());
    assertThat(current.get(app)).isNull();
    assertThat(app.status().isUp()).isFalse();

    // nor does it end the next one, which is in use by the time the late opening is told
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
        new MemoryWire(() -> app, 50));
    modcron.start();
    awaitTrue(() -> app.status().isUp());
    Session inUse = (Session) current.get(app);
    ((com.modcron.bridge.protocol.session.SessionListener) listener.get(app)).opened(ended, ended.otherHello());
    assertThat(current.get(app)).isSameAs(inUse);
    assertThat(inUse.isOpen()).isTrue();
    assertThat(app.status().isUp()).isTrue();
  }

  @Test
  void eventsCallsAndHandlersCrossBothWays() throws Exception {
    Invites invites = new Invites();
    Flows flows = new Flows();
    app = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).events(Signup.class)
        .handlers(invites).build();
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    var code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge"));
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.PAIRING);

    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
        new MemoryWire(() -> app, 50), flows);
    modcron.paste(code.text());
    modcron.start();
    assertThat(modcron.awaitUp(Duration.ofSeconds(5)).name()).isEqualTo("investor-site");
    awaitTrue(() -> app.status().isUp());
    assertThat(app.status().otherSide().name()).isEqualTo("modcron-1");

    app.send(new Signup("a@example.com", "Ann", Instant.parse("2026-12-10T23:00:00Z")));
    awaitTrue(() -> flows.signups.size() == 1);
    assertThat(flows.signups.getFirst().get("email").asString()).isEqualTo("a@example.com");
    awaitTrue(() -> app.status().counts().sent() == 1 && app.status().counts().waiting() == 0);

    Frame.Answer invite = modcron.call("create-invite", new InviteRequest("b@example.com"), Duration.ofSeconds(5))
        .get(5, TimeUnit.SECONDS);
    assertThat(invite.payload().get("url").asString()).isEqualTo("https://example.com/invite/b@example.com");

    Frame.Answer refused = null;
    assertThatThrownBy(() -> modcron.call("create-invite", new InviteRequest(""), Duration.ofSeconds(5))
        .get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(BridgeRefused.class).hasMessageContaining("no email address");
    assertThat(refused).isNull();

    CreditCheck check = app.call("credit-check", new CreditRequest("Acme"), Duration.ofSeconds(5),
        CreditCheck.class);
    assertThat(check).isEqualTo(new CreditCheck("Acme", 42));

    assertThatThrownBy(() -> app.call("nothing-here", new CreditRequest("Acme"), Duration.ofSeconds(5),
        CreditCheck.class)).isInstanceOf(BridgeRefused.class).hasMessage("modcron-1 has nothing that takes 'nothing-here'");

    modcron.send("create-invite", new InviteRequest("c@example.com"));
    awaitTrue(() -> invites.made.size() == 2);
    assertThat(app.status().otherSideTakes()).extracting(Frame.Take::name).containsExactlyInAnyOrder("signup", "credit-check");
  }

  @Test
  void handlersAreFoundThroughASubclassAndTheSameCodeIsTakenOnce() throws Exception {
    Invites proxied = new Invites() {
      @Override
      public InviteLink createInvite(InviteRequest request, BridgeContext context) {
        return super.createInvite(request, context);
      }
    };
    Flows flows = new Flows();
    app = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).handlers(proxied).build();
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
        new MemoryWire(() -> app, 50), flows);
    String code = modcron.makeCode().text();
    app.pairWith(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> app.status().isUp());
    app.pairWith(code);
    assertThat(app.status().isUp()).isTrue();
    modcron.send("create-invite", new InviteRequest("d@example.com"));
    awaitTrue(() -> proxied.made.size() == 1);
  }

  @Test
  void aConnectionWhoseHandshakeFinishesAfterCloseIsClosedAtOnceAndNeverSaysUp() throws Exception {
    Flows flows = new Flows();
    app = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).build();
    List<BridgeStatus> ups = new CopyOnWriteArrayList<>();
    app.addListener(new BridgeListener() {
      @Override
      public void up(BridgeStatus status) {
        ups.add(status);
      }
    });
    MemoryWire wire = new MemoryWire(() -> app, 50);
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")), wire, flows);
    app.pairWith(modcron.makeCode().text());
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> app.status().isUp());

    // a new connection the app has taken, whose handshake can finish only after the app has closed
    java.util.concurrent.atomic.AtomicBoolean appClosed = new java.util.concurrent.atomic.AtomicBoolean();
    wire.holdTowardsAppUntil(appClosed::get);
    wire.cut();
    awaitTrue(wire::holdingTowardsApp);
    int upsBefore = ups.size();
    Bridge closing = app;
    app = null;
    closing.close();
    appClosed.set(true);

    // what the stand-in hears of that close depends on timing (the bye, or its own send failing): what the app did not
    awaitTrue(() -> wire.heldConnectionClosedByApp() != null || ups.size() > upsBefore);
    assertThat(ups).as("up after close").hasSize(upsBefore);
    assertThat(wire.heldConnectionClosedByApp()).isEqualTo("the app is stopping");
    assertThat(closing.status().isUp()).isFalse();
  }

  @Test
  void aConnectionTakenAfterCloseIsClosedAtOnceInWordsAndNoExceptionReachesTheWebServer() {
    Bridge closing = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).build();
    closing.close();
    List<String> closedWith = new CopyOnWriteArrayList<>();
    Link link = new Link() {
      @Override
      public CompletableFuture<Void> send(ByteBuffer message) {
        return CompletableFuture.completedFuture(null);
      }

      @Override
      public void close(String reason) {
        closedWith.add(reason);
      }
    };

    // the web server still takes connections while the app stops
    Session session = closing.accept(link);

    assertThat(closedWith).containsExactly("the app is stopping");
    assertThat(session.isClosed()).isTrue();
    assertThat(session.closeReason()).isEqualTo("the app is stopping");
    // fed as usual by the web server, it reads nothing and closes nothing again
    session.received(ByteBuffer.wrap(new byte[] {1, 2, 3}));
    session.linkClosed("going away");
    assertThat(closedWith).hasSize(1);
  }

  @Test
  void listenersNeverHearUpAfterDownWhenTheAppClosesWhileTheyAreToldUp() throws Exception {
    Bridge closing = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).build();
    AtomicReference<Thread> closer = new AtomicReference<>();
    CountDownLatch downHeard = new CountDownLatch(1);
    closing.addListener(new BridgeListener() {
      @Override
      public void up(BridgeStatus status) {
        // the app closes on another thread while the listeners are being told up: give its down time to come
        closer.set(Thread.ofPlatform().start(closing::close));
        try {
          downHeard.await(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }

      @Override
      public void down(BridgeStatus status) {
        downHeard.countDown();
      }
    });
    List<String> heard = new CopyOnWriteArrayList<>();
    closing.addListener(new BridgeListener() {
      @Override
      public void up(BridgeStatus status) {
        heard.add("up");
      }

      @Override
      public void down(BridgeStatus status) {
        heard.add("down");
      }
    });
    MemoryWire wire = new MemoryWire(() -> closing, 50);
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")), wire, new Flows());
    closing.pairWith(modcron.makeCode().text());
    modcron.start();

    awaitTrue(() -> closer.get() != null);
    closer.get().join(TimeUnit.SECONDS.toMillis(15));
    assertThat(closer.get().isAlive()).isFalse();
    assertThat(heard).containsExactly("up", "down");
  }

  @Test
  void aListenerThatClosesTheAppInItsUpIsToldDownAndTheListenersAfterItHearNeither() throws Exception {
    Bridge closing = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).build();
    List<String> heard = new CopyOnWriteArrayList<>();
    closing.addListener(new BridgeListener() {
      @Override
      public void up(BridgeStatus status) {
        heard.add("first up");
        closing.close();
      }

      @Override
      public void down(BridgeStatus status) {
        heard.add("first down");
      }
    });
    closing.addListener(new BridgeListener() {
      @Override
      public void up(BridgeStatus status) {
        heard.add("second up");
      }

      @Override
      public void down(BridgeStatus status) {
        heard.add("second down");
      }
    });
    MemoryWire wire = new MemoryWire(() -> closing, 50);
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")), wire, new Flows());
    closing.pairWith(modcron.makeCode().text());
    modcron.start();

    awaitTrue(() -> heard.contains("first down"));
    // nothing more is to come: give a late up or down the time to show
    Thread.sleep(500);
    assertThat(heard).containsExactly("first up", "first down");
  }

  /**
   * Waits up to {@code within} for the condition. Each second it prints what {@code seen} reports, so a slow run shows
   * whether the count was still climbing or stuck; on failure the message carries the last report.
   */
  static void awaitTrue(java.util.function.BooleanSupplier condition, java.util.function.Supplier<String> seen,
      Duration within) throws InterruptedException {
    long start = System.nanoTime();
    long end = start + within.toNanos();
    long nextReport = start + TimeUnit.SECONDS.toNanos(1);
    while (!condition.getAsBoolean()) {
      long now = System.nanoTime();
      if (now > end) {
        throw new AssertionError("condition not met within " + within.toSeconds() + " s; seen: " + seen.get());
      }
      if (now > nextReport) {
        System.err.println("waiting " + TimeUnit.NANOSECONDS.toSeconds(now - start) + " s; seen: " + seen.get());
        nextReport += TimeUnit.SECONDS.toNanos(1);
      }
      Thread.sleep(10);
    }
  }

  static void awaitTrue(java.util.function.BooleanSupplier condition) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("condition not met within 10 s");
      }
      Thread.sleep(10);
    }
  }
}
