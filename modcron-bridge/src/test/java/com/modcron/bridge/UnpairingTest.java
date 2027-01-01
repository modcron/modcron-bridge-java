package com.modcron.bridge;

import static com.modcron.bridge.BridgeTest.awaitTrue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.session.Timing;
import com.modcron.bridge.standin.MemoryWire;
import com.modcron.bridge.standin.StandInModcron;
import java.net.URI;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/** Unpairing is said before the keys go: what the app shows, and that its outbox is kept for the next pairing. */
class UnpairingTest {
  @BridgeEvent(name = "signup", description = "A visitor signed up")
  record Signup(int seq) {}

  /** The flows of a Modcron that takes signups. */
  public static final class Flows {
    final List<JsonNode> signups = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "signup", description = "Takes signups")
    public void signup(JsonNode payload) {
      signups.add(payload);
    }
  }

  private static final String UNPAIRED = "'modcron-1' unpaired this app: make a new pairing code to pair again";

  @TempDir Path dir;
  private Bridge app;
  private StandInModcron modcron;
  private MemoryWire wire;
  private final List<BridgeStatus> downs = new CopyOnWriteArrayList<>();
  /** What the listener was told, in order: "up" and "down". */
  private final List<String> told = new CopyOnWriteArrayList<>();

  @AfterEach
  void stop() {
    if (modcron != null) {
      modcron.close();
    }
    if (app != null) {
      app.close();
    }
  }

  /** A stand-in from the given folder; with no flows, it takes nothing, so the app's events wait in its outbox. */
  private StandInModcron standIn(String folder, Object... flows) {
    wire = new MemoryWire(() -> app, 20);
    return new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve(folder)), wire, flows);
  }

  private void pairWithAStandInThatTakesNothing() throws Exception {
    startPairing(() -> {});
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> told.contains("up"));
    assertThat(app.status().isUp()).isTrue();
  }

  private void startPairing(Runnable beforeTheStart) {
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    app.addListener(new BridgeListener() {
      @Override
      public void up(BridgeStatus status) {
        told.add("up");
      }

      @Override
      public void down(BridgeStatus status) {
        told.add("down");
        downs.add(status);
      }
    });
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    modcron = standIn("modcron");
    modcron.paste(code);
    beforeTheStart.run();
    modcron.start();
  }

  /** Waits for a down (at most 5 s), and leaves it to the test to say what was told instead. */
  private void awaitADown() throws InterruptedException {
    long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (downs.isEmpty() && System.nanoTime() - end < 0) {
      Thread.sleep(10);
    }
  }

  @Test
  void anAppThatUnpairsAsSoonAsItsStatusSaysUpHearsUpAndThenDown() throws Exception {
    // the app has the connection but has not told its listeners yet, for half a second: a status that said up now
    // would let the app unpair before its listeners hear anything
    long until = System.nanoTime() + Duration.ofMillis(500).toNanos();
    startPairing(() -> wire.holdAppOpeningUntil(() -> !app.status().isUp() && System.nanoTime() - until > 0));
    awaitTrue(() -> app.status().isUp());
    app.unpair();
    assertThat(wire.appOpeningHeld()).as("the app was held before it told its listeners").isTrue();
    awaitADown();
    // the stand-in notes the reason once it has saved what the close changed: nothing is written after the test
    awaitTrue(() -> !modcron.closeReasons().isEmpty());
    assertThat(told).as("what the listener was told").containsExactly("up", "down");
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
  }

  /** The app has checked the other side's key, unpairs, and only then does the connection open. */
  @Test
  void anAppThatUnpairsWhileAConnectionIsOpeningTellsTheOtherSideAndNeverHearsUp() throws Exception {
    pairWithAStandInThatTakesNothing();
    wire.beforeAppReadsHello(app::unpair);
    wire.cut();
    awaitUnpairedAndTheOtherSideKnows();
    assertThat(wire.heldConnectionClosedByApp())
        .isEqualTo("unpaired by test-app: make a new pairing code to pair again");
    assertThat(told).as("what the listener was told").containsExactly("up", "down");
    assertThat(app.status().reason()).isEqualTo("Unpaired here: make a new pairing code to pair again");
  }

  /** The other side gets nothing yet, so it cannot answer: the connection is closed as soon as it has opened. */
  @Test
  void aConnectionThatOpensAfterTheUnpairIsClosedWithoutWaitingForAnAnswer() throws Exception {
    pairWithAStandInThatTakesNothing();
    CountDownLatch goOn = new CountDownLatch(1);
    java.util.concurrent.CompletableFuture<String> closedWith = new java.util.concurrent.CompletableFuture<>();
    wire.beforeAppReadsHello(() -> {
      app.unpair();
      wire.holdTowardsStandInUntil(() -> goOn.getCount() == 0);
    });
    wire.afterAppReadsHello(() -> closedWith.complete(String.valueOf(wire.heldConnectionClosedByApp())));
    wire.cut();
    assertThat(closedWith.get(10, java.util.concurrent.TimeUnit.SECONDS))
        .isEqualTo("unpaired by test-app: make a new pairing code to pair again");
    goOn.countDown();
    awaitUnpairedAndTheOtherSideKnows();
  }

  /** As above, on the connection that would have paired an app into which the code was pasted. */
  @Test
  void anAppThatUnpairsWhileThePastedCodeIsPairingStaysUnpaired() throws Exception {
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    modcron = standIn("modcron");
    app.pairWith(modcron.makeCode().text());
    java.util.concurrent.atomic.AtomicBoolean unpaired = new java.util.concurrent.atomic.AtomicBoolean();
    wire.beforeAppReadsHello(() -> {
      app.unpair();
      unpaired.set(true);
    });
    modcron.start();
    awaitTrue(unpaired::get);
    awaitUnpairedAndTheOtherSideKnows();
  }

  /** A new code ends the pairing too: the connection that was opening with the old key does not stay. */
  @Test
  void aConnectionOpeningWhileTheAppMakesANewCodeIsClosedInWords() throws Exception {
    pairWithAStandInThatTakesNothing();
    wire.beforeAppReadsHello(() -> app.newPairingCode(URI.create("ws://localhost/modcron-bridge")));
    wire.cut();
    awaitTrue(() -> wire.heldConnectionClosedByApp() != null);
    assertThat(wire.heldConnectionClosedByApp())
        .isEqualTo("the pairing this connection was made with has ended here");
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.PAIRING);
    assertThat(told).as("what the listener was told").containsExactly("up", "down");
  }

  /** Another code pasted while the first one is pairing: the maker of the first is not the one to pair with any more. */
  @Test
  void aSecondCodePastedWhileTheFirstIsPairingIsNotPairedWithTheFirstMaker() throws Exception {
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    modcron = standIn("modcron");
    app.pairWith(modcron.makeCode().text());
    SecureRandom random = new SecureRandom();
    String second = PairingCode.make(null, X25519KeyPair.generate(random).publicKey(), "modcron-2", Instant.now(),
        random).text();
    AtomicReference<Thread> reader = new AtomicReference<>();
    wire.beforeAppReadsHello(() -> {
      reader.set(Thread.currentThread());
      app.pairWith(second);
    });
    modcron.start();
    awaitTrue(() -> wire.heldConnectionClosedByApp() != null || app.status().isUp());
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.PAIRING);
    assertThat(wire.heldConnectionClosedByApp())
        .isEqualTo("the pairing this connection was made with has ended here");
    awaitEnd(reader.get());
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.PAIRING);
  }

  /**
   * The app has paired with another Modcron, and is connected to it, by the time a connection made with its earlier
   * pairing opens: that one is closed in words, and the present one stays, without a down.
   */
  @Test
  void aConnectionOfAnEarlierPairingThatOpensLateLeavesThePresentOneAlone() throws Exception {
    pairWithAStandInThatTakesNothing();
    CountDownLatch pairedAgain = new CountDownLatch(1);
    AtomicReference<Thread> reader = new AtomicReference<>();
    MemoryWire earlierWire = wire;
    earlierWire.beforeAppReadsHello(() -> {
      reader.set(Thread.currentThread());
      awaitLatch(pairedAgain);
    });
    earlierWire.cut();
    awaitTrue(() -> reader.get() != null);
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    try (StandInModcron present = new StandInModcron(StandInModcron.Settings.of("modcron-2",
        dir.resolve("modcron-2")), new MemoryWire(() -> app, 20))) {
      present.paste(code);
      present.start();
      awaitTrue(() -> told.size() >= 3);
      Instant since = app.status().since();
      pairedAgain.countDown();
      awaitTrue(() -> earlierWire.heldConnectionClosedByApp() != null);
      assertThat(earlierWire.heldConnectionClosedByApp())
          .isEqualTo("the pairing this connection was made with has ended here");
      // the app has done all it does about that close
      awaitEnd(reader.get());
      assertThat(told).as("what the listener was told").containsExactly("up", "down", "up");
      assertThat(app.status().isUp()).isTrue();
      assertThat(app.status().since()).as("up since").isEqualTo(since);
      assertThat(app.status().otherSide().name()).isEqualTo("modcron-2");
      assertThat(present.closeReasons()).as("closes of the present connection").isEmpty();
    }
  }

  /**
   * The unpair finds an older, dead connection and is saying its bye on it when the next connection opens, with the
   * keys still there: that one is told and closed too.
   */
  @Test
  void anUnpairStillClosingAnOlderConnectionAlsoClosesTheOneThatOpenedMeanwhile() throws Exception {
    pairWithAStandInThatTakesNothing();
    // never done: the bye on the dead connection takes as long as the app allows it, about a second
    wire.holdAppDeadSendsUntil(() -> false);
    AtomicReference<Thread> unpairing = new AtomicReference<>();
    CountDownLatch goOn = new CountDownLatch(1);
    CountDownLatch read = new CountDownLatch(1);
    wire.beforeAppReadsHello(() -> {
      unpairing.set(Thread.ofPlatform().start(app::unpair));
      awaitCondition(wire::appDeadSendHeld);
      wire.holdTowardsStandInUntil(() -> goOn.getCount() == 0);
    });
    wire.afterAppReadsHello(read::countDown);
    wire.halfCut(false, 20);
    awaitTrue(() -> unpairing.get() != null);
    awaitEnd(unpairing.get());
    assertThat(read.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    assertThat(wire.heldConnectionClosedByApp()).as("closed without waiting for an answer, which cannot come yet")
        .isEqualTo("unpaired by test-app: make a new pairing code to pair again");
    goOn.countDown();
    awaitUnpairedAndTheOtherSideKnows();
    assertThat(wire.heldConnectionClosedByApp())
        .isEqualTo("unpaired by test-app: make a new pairing code to pair again");
    // whether listeners heard of the newer connection depends on timing; each up has its down
    awaitTrue(() -> told.size() % 2 == 0);
    assertThat(told.getLast()).as("told last, of %s", told).isEqualTo("down");
  }

  /**
   * The app stops while a newer connection has replaced the open one and listeners have not been told: the one down they
   * hear is the stop, not the replacement.
   */
  @Test
  void anAppThatStopsBeforeAReplacementIsToldSaysThatItIsStopping() throws Exception {
    pairWithAStandInThatTakesNothing();
    java.util.concurrent.atomic.AtomicBoolean closing = new java.util.concurrent.atomic.AtomicBoolean();
    wire.holdAppOpeningUntil(closing::get);
    wire.halfCut(false, 20);
    awaitTrue(() -> wire.appOpeningHeld());
    // the close is held before listeners are told of it, and the opening goes on: a wrong down shows at once, and none
    // is given half a second to show
    java.util.concurrent.atomic.AtomicLong from = new java.util.concurrent.atomic.AtomicLong();
    wire.holdAppCloseUntil(() -> {
      if (closing.compareAndSet(false, true)) {
        from.set(System.nanoTime());
      }
      return !downs.isEmpty() || System.nanoTime() - from.get() > Duration.ofMillis(500).toNanos();
    });
    app.close();
    awaitADown();
    assertThat(told).as("what the listener was told").containsExactly("up", "down");
    assertThat(downs.getFirst().reason()).isEqualTo("the app is stopping");
  }

  private static void awaitEnd(Thread thread) throws InterruptedException {
    thread.join(Duration.ofSeconds(10));
    assertThat(thread.isAlive()).as("%s still runs", thread).isFalse();
  }

  private static void awaitLatch(CountDownLatch latch) {
    awaitCondition(() -> latch.getCount() == 0);
  }

  /** For a hook on the app's reading thread: waits at most 10 s, and leaves it to the test to see what came of it. */
  private static void awaitCondition(BooleanSupplier condition) {
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (!condition.getAsBoolean() && System.nanoTime() - end < 0) {
      LockSupport.parkNanos(2_000_000);
    }
  }

  /**
   * Unpairs on another thread from just before a connection opens to about a millisecond after. Each time the other
   * side unpairs too, or is refused in words when it connects again (it may miss the bye when a send of its own fails
   * first, as the app has closed the connection), and the status never says up again.
   */
  @Test
  void anUnpairAtAnyMomentAroundTheOpeningReachesTheOtherSide() throws Exception {
    int tries = 60;
    int toldIt = 0;
    int refused = 0;
    int neither = 0;
    int upAfter = 0;
    pairWithAStandInThatTakesNothing();
    for (int i = 0; i < tries; i++) {
      if (i > 0) {
        modcron.paste(app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text());
        awaitTrue(() -> app.status().isUp() && modcron.isUp());
      }
      int closedBefore = modcron.closeReasons().size();
      long wait = i * 20_000L;
      java.util.concurrent.CompletableFuture<Boolean> up = new java.util.concurrent.CompletableFuture<>();
      wire.beforeAppReadsHello(() -> Thread.ofPlatform().start(() -> {
        long start = System.nanoTime();
        while (System.nanoTime() - start < wait) {
          Thread.onSpinWait();
        }
        app.unpair();
        up.complete(app.status().isUp());
      }));
      wire.cut();
      boolean wasUp = up.get(10, java.util.concurrent.TimeUnit.SECONDS);
      long end = System.nanoTime() + Duration.ofSeconds(3).toNanos();
      boolean known = false;
      while (!known && System.nanoTime() - end < 0) {
        wasUp |= app.status().isUp();
        known = !modcron.isPaired() || refusedSince(closedBefore);
        Thread.sleep(2);
      }
      if (!modcron.isPaired()) {
        toldIt++;
      } else if (known) {
        refused++;
      } else {
        neither++;
      }
      upAfter += wasUp ? 1 : 0;
    }
    String count = "of " + tries + ": told " + toldIt + ", refused at its next connect " + refused + ", neither "
        + neither + "; status up after the unpair " + upAfter;
    System.out.println("unpairing around the opening, " + count);
    assertThat(neither).as(count).isZero();
    assertThat(upAfter).as(count).isZero();
  }

  private boolean refusedSince(int closedBefore) {
    List<String> reasons = List.copyOf(modcron.closeReasons());
    return reasons.subList(closedBefore, reasons.size()).stream().anyMatch(r -> r.contains("not paired with"));
  }

  /**
   * The app is unpaired, and the other side is too, or was refused in words when it connected again (at most 5 s): it
   * may miss the bye when a send of its own fails first, as the app has closed the connection.
   */
  private void awaitUnpairedAndTheOtherSideKnows() throws InterruptedException {
    long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while ((app.status().state() != BridgeStatus.State.UNPAIRED || (modcron.isPaired() && !refusedSince(0)))
        && System.nanoTime() - end < 0) {
      Thread.sleep(10);
    }
    assertThat(app.status().state()).as("the app").isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(!modcron.isPaired() || refusedSince(0))
        .as("the other side knows; still connected: %s, closed so far: %s", modcron.isUp(), modcron.closeReasons())
        .isTrue();
  }

  @Test
  void aConnectionThatEndsBeforeListenersHearOfItStillEndsTheOneItReplaced() throws Exception {
    pairWithAStandInThatTakesNothing();
    // only the stand-in notices that the connection is dead, so its next one replaces it while the app is still up;
    // that one ends before the app has told its listeners of it
    java.time.Instant since = app.status().since();
    java.util.concurrent.atomic.AtomicBoolean ended = new java.util.concurrent.atomic.AtomicBoolean();
    wire.holdAppOpeningUntil(ended::get);
    wire.halfCut(false, 20);
    awaitTrue(() -> wire.appOpeningHeld());
    assertThat(app.status().isUp()).isTrue();
    assertThat(app.status().since()).as("up since").isEqualTo(since);
    app.unpair();
    ended.set(true);
    awaitADown();
    assertThat(told).as("what the listener was told").containsExactly("up", "down");
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
  }

  @Test
  void aConnectionThatEndsWhileTheOneItReplacesIsStillClosingLosesNoDown() throws Exception {
    pairWithAStandInThatTakesNothing();
    // as above, but the new one ends while the old one still says its bye, so the old one closes last
    java.util.concurrent.atomic.AtomicBoolean ended = new java.util.concurrent.atomic.AtomicBoolean();
    wire.holdAppDeadSendsUntil(ended::get);
    wire.halfCut(false, 20);
    awaitTrue(() -> wire.appDeadSendHeld());
    app.unpair();
    ended.set(true);
    awaitADown();
    // the new connection is over for the stand-in too, and what that changed is saved. It need not have unpaired: when
    // its first send on that connection fails because the app has closed it, it never reads the bye, and learns that it
    // was unpaired when its next connection is refused
    awaitTrue(() -> modcron.closeReasons().stream()
        .anyMatch(reason -> reason.startsWith("unpaired by test-app") || reason.startsWith("the connection failed")));
    assertThat(told).as("what the listener was told").containsExactly("up", "down");
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
  }

  /** Guards against a second up with no down between: an app that counts ups and downs would never get back to zero. */
  @Test
  void aNewerConnectionThatReplacesAnOpenOneIsToldAsDownAndThenUp() throws Exception {
    // only so that the wire notes with which words the app closes this first connection
    startPairing(() -> wire.beforeAppReadsHello(() -> {}));
    awaitTrue(() -> told.contains("up"));
    // only the stand-in notices that the connection is dead, so its next one finds the app still up
    wire.halfCut(false, 20);
    awaitTrue(() -> told.size() >= 2);
    // a copy: the next up may come while the first two are looked at
    assertThat(List.copyOf(told).subList(0, 2)).as("what the listener was told first").containsExactly("up", "down");
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.DOWN);
    assertThat(downs.getFirst().reason()).isEqualTo("replaced by a newer connection");
    awaitTrue(() -> told.size() >= 3);
    assertThat(wire.heldConnectionClosedByApp()).as("said to the other side on the older connection")
        .isEqualTo("replaced by a newer connection");
    assertThat(app.status().isUp()).isTrue();
    assertThat(app.status().reason()).isNull();
    app.unpair();
    awaitTrue(() -> told.size() >= 4);
    assertThat(told).as("what the listener was told").containsExactly("up", "down", "up", "down");
  }

  @Test
  void aListenerThatClosesTheAppAsItsConnectionIsReplacedHearsNoFurtherUp() throws Exception {
    java.util.concurrent.CountDownLatch closed = new java.util.concurrent.CountDownLatch(1);
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).build();
    app.addListener(new BridgeListener() {
      @Override
      public void up(BridgeStatus status) {
        told.add("up");
      }

      @Override
      public void down(BridgeStatus status) {
        told.add("down");
        app.close();
        closed.countDown();
      }
    });
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    modcron = standIn("modcron");
    modcron.paste(code);
    modcron.start();
    awaitTrue(() -> told.contains("up"));
    wire.halfCut(false, 20);
    assertThat(closed.await(15, java.util.concurrent.TimeUnit.SECONDS)).as("told down, and closed: %s", told).isTrue();
    // the thread that told the down goes on to the up: give a wrong one the time to show
    Thread.sleep(500);
    assertThat(told).as("what the listener was told").containsExactly("up", "down");
    assertThat(app.status().isUp()).isFalse();
  }

  @Test
  void aDownThatWaitsForASlowListenerIsToldAlsoWhenTheNextConnectionIsHere() throws Exception {
    // the listener is still in its up when the app notices that the connection is silent; the next connection comes
    // before the down can be told, and is held before its own up
    java.util.concurrent.CountDownLatch goOn = new java.util.concurrent.CountDownLatch(1);
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app"))
        .timing(new Timing(Duration.ofMillis(500), Duration.ofSeconds(2))).build();
    app.addListener(new BridgeListener() {
      @Override
      public void up(BridgeStatus status) {
        told.add("up");
        try {
          goOn.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }

      @Override
      public void down(BridgeStatus status) {
        told.add("down");
        downs.add(status);
      }
    });
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    modcron = standIn("modcron");
    modcron.paste(code);
    modcron.start();
    awaitTrue(() -> told.contains("up"));
    wire.holdAppOpeningUntil(() -> !downs.isEmpty());
    wire.halfCut(false, 4_000);
    awaitTrue(() -> wire.appOpeningHeld());
    goOn.countDown();
    awaitTrue(() -> told.size() >= 2);
    // a copy: the next up may come while the first two are looked at
    assertThat(List.copyOf(told).subList(0, 2)).as("what the listener was told first").containsExactly("up", "down");
    awaitTrue(() -> told.size() >= 3);
    assertThat(told).as("what the listener was told").containsExactly("up", "down", "up");
    // the next connection is still the one that was held: the down did not wait for that one to end too
    assertThat(modcron.closeReasons()).as("connections that ended").hasSize(1);
  }

  @Test
  void modcronUnpairingWhileConnectedLeavesTheAppUnpairedInWordsWithItsOutboxKept() throws Exception {
    pairWithAStandInThatTakesNothing();
    for (int i = 0; i < 3; i++) {
      app.send(new Signup(i));
    }
    assertThat(app.status().counts().waiting()).isEqualTo(3);

    modcron.unpairAndSaySo();
    String words = UNPAIRED + "; 3 events wait to be sent after you pair again";
    awaitTrue(() -> app.status().state() == BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).isEqualTo(words);
    assertThat(app.status().counts().waiting()).isEqualTo(3);
    awaitTrue(() -> !downs.isEmpty());
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(downs.getFirst().reason()).isEqualTo(words);
    assertThatThrownBy(() -> app.call("quote", "x", Duration.ofSeconds(1), Void.class))
        .isInstanceOf(BridgeOffline.class).hasMessage(words + ": cannot call 'quote'");

    // the stand-in keeps dialling with its new key, as an older Modcron would: refused, and the words stay
    int before = modcron.closeReasons().size();
    awaitTrue(() -> modcron.closeReasons().size() >= before + 2);
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).isEqualTo(words);
    app.send(new Signup(3));
    assertThat(app.status().reason())
        .isEqualTo(UNPAIRED + "; 4 events wait to be sent after you pair again");

    // still said after a restart, from the note in the pairing file
    modcron.close();
    java.time.Instant since = app.status().since();
    app.close();
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason())
        .isEqualTo(UNPAIRED + "; 4 events wait to be sent after you pair again");
    assertThat(app.status().since()).isEqualTo(since);

    // whichever Modcron pairs next gets every event that waited: never a loss
    Flows flows = new Flows();
    modcron = standIn("modcron-2", flows);
    modcron.paste(app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text());
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.PAIRING);
    modcron.start();
    awaitTrue(() -> flows.signups.size() == 4);
    assertThat(flows.signups).extracting(s -> s.get("seq").asInt()).containsExactly(0, 1, 2, 3);
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(app.status().reason()).isNull();
  }

  @Test
  void theAppUnpairingForgetsItsKeysEvenWhenTheOtherSideClosesBeforeTheUnpairingGoesOn() throws Exception {
    pairWithAStandInThatTakesNothing();
    // the bye arrives, the stand-in unpairs and closes, and the app hears the close before the thread that said
    // the bye goes on: the app forgets its keys all the same, and whoever hears it is down hears it is unpaired
    wire.holdAppSendsUntil(() -> !downs.isEmpty());
    app.unpair();
    awaitTrue(() -> !modcron.isPaired());
    assertThat(downs).isNotEmpty();
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
  }

  @Test
  void aCloseHeardLateAfterTheAppUnpairedLeavesTheNextPairingAlone() throws Exception {
    pairWithAStandInThatTakesNothing();
    // the app's session closes on the thread that hears the stand-in close, and that thread is held before the app
    // handles the close, while unpair() returns and the app makes a new code: the late close must leave it alone
    java.util.concurrent.atomic.AtomicBoolean newCode = new java.util.concurrent.atomic.AtomicBoolean();
    wire.holdAppSendsUntil(() -> !app.status().isUp());
    wire.holdAppCloseUntil(newCode::get);
    app.unpair();
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    newCode.set(true);
    awaitTrue(() -> !downs.isEmpty());

    modcron.close();
    modcron = standIn("modcron-2");
    modcron.paste(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> app.status().isUp());
  }

  @Test
  void anAppThatUnpairsItselfSaysUnpairedHereAlsoAfterARestart() throws Exception {
    pairWithAStandInThatTakesNothing();
    app.unpair();
    awaitTrue(() -> !modcron.isPaired());
    String here = "Unpaired here: make a new pairing code to pair again";
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).isEqualTo(here);

    modcron.close();
    app.close();
    // no "by" at all: a JSON null reads back as "" on Jackson 3.0.0, so this holds the line on every Jackson version
    Path file = dir.resolve("app").resolve("pairing.json");
    assertThat(java.nio.file.Files.readString(file)).contains("\"unpaired\"").doesNotContain("\"by\"");
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).isEqualTo(here);
    app.close();

    // a note written with "by": null (as a build before this fix did) still reads as unpaired here
    String json = java.nio.file.Files.readString(file);
    java.nio.file.Files.writeString(file,
        json.replaceFirst("\"unpaired\"\\s*:\\s*\\{", "\"unpaired\": {\"by\": null, "));
    assertThat(java.nio.file.Files.readString(file)).contains("\"by\": null");
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    assertThat(app.status().reason()).isEqualTo(here);
  }

  @Test
  void theAppUnpairingWhileConnectedSaysSoAndTheOtherSideUnpairsToo() throws Exception {
    pairWithAStandInThatTakesNothing();
    app.unpair();
    awaitTrue(() -> !modcron.isPaired());
    // the stand-in drops the key before it notes the close's reason
    awaitTrue(() -> modcron.closeReasons().contains("unpaired by test-app: make a new pairing code to pair again"));
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).doesNotContain("unpaired this app");
    // told after the keys went: whoever hears it is down hears it is unpaired
    awaitTrue(() -> !downs.isEmpty());
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
  }

  @Test
  void anAppUnpairedWhileAwayIsNotTakenAsUnpairedButSaysWhatMayHaveHappened() throws Exception {
    pairWithAStandInThatTakesNothing();
    modcron.close();
    awaitTrue(() -> !app.status().isUp());
    app.send(new Signup(0));

    // unpaired over there while the app was away: it never heard a bye that says so
    modcron = standIn("modcron");
    modcron.unpair();
    modcron.start();
    awaitTrue(() -> Bridge.NOT_RECOGNISED.equals(app.status().reason()));
    assertThat(Bridge.NOT_RECOGNISED)
        .isEqualTo("the other side does not recognise this pairing; if it was unpaired there, make a new pairing code");
    BridgeStatus status = app.status();
    assertThat(status.state()).isEqualTo(BridgeStatus.State.DOWN);
    assertThat(status.otherSide().name()).isEqualTo("modcron-1");
    assertThat(status.counts().waiting()).isEqualTo(1);
  }

  @Test
  void aDamagedUnpairedNoteIsRefusedInWordsAtTheStart() throws Exception {
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).build();
    app.close();
    app = null;
    Path file = dir.resolve("app").resolve("pairing.json");
    String json = java.nio.file.Files.readString(file);
    java.nio.file.Files.writeString(file, json.replaceFirst("\\{", "{\"unpaired\": {},"));
    assertThatThrownBy(() -> Bridge.builder().name("test-app").dataDir(dir.resolve("app")).build())
        .isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot read")
        .hasMessageEndingWith("the unpaired note has no time");
    java.nio.file.Files.writeString(file, json.replaceFirst("\\{", "{\"unpaired\": {\"at\": \"soon\"},"));
    assertThatThrownBy(() -> Bridge.builder().name("test-app").dataDir(dir.resolve("app")).build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageEndingWith("the unpaired note's time 'soon' is not a date and time");
  }

  @Test
  void theWordsCountWhatWaits() {
    assertThat(Bridge.unpairedWords("modcron-1", 0)).isEqualTo(UNPAIRED);
    assertThat(Bridge.unpairedWords("modcron-1", 1))
        .isEqualTo(UNPAIRED + "; 1 event waits to be sent after you pair again");
    assertThat(Bridge.unpairedWords("modcron-1", 2))
        .isEqualTo(UNPAIRED + "; 2 events wait to be sent after you pair again");
  }
}
