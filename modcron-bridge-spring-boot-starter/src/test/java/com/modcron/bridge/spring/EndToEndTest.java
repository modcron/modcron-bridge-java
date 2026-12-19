package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.Attachment;
import com.modcron.bridge.Bridge;
import com.modcron.bridge.BridgeContext;
import com.modcron.bridge.BridgeEvent;
import com.modcron.bridge.BridgeException;
import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.BridgeOffline;
import com.modcron.bridge.BridgeOutboxFull;
import com.modcron.bridge.BridgeTimedOut;
import com.modcron.bridge.ReceivedAttachment;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.spring.testapp.TestApp;
import com.modcron.bridge.standin.ConnectorWire;
import com.modcron.bridge.standin.StandInModcron;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.IntFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * The library proven end to end in a running Spring Boot app, over real WebSockets, against the stand-in Modcron. Fixed
 * seed.
 */
class EndToEndTest {
  static final long SEED = 20261210L;

  /**
   * A document with an attachment: not in the test app's package, so added when first sent.
   *
   * @param title its title
   */
  @BridgeEvent(name = "document", description = "A document was uploaded")
  public record Document(String title) {}

  /** The stand-in's flows. */
  public static final class Flows {
    final Map<String, List<Integer>> handedOn = new ConcurrentHashMap<>();
    final Map<UUID, AtomicInteger> byId = new ConcurrentHashMap<>();
    final List<String> documents = new CopyOnWriteArrayList<>();
    final List<Integer> slowChecks = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "signup", description = "Takes signups")
    public void signup(JsonNode payload, BridgeContext context) {
      record("signup", payload, context);
    }

    @BridgeHandler(name = "visit", description = "Takes visits")
    public void visit(JsonNode payload, BridgeContext context) {
      record("visit", payload, context);
    }

    @BridgeHandler(name = "credit-check", description = "Checks credit")
    public TestApp.CreditCheck creditCheck(TestApp.CreditRequest request, BridgeContext context)
        throws InterruptedException {
      byId.computeIfAbsent(context.messageId(), id -> new AtomicInteger()).incrementAndGet();
      if (request.seq() < 0) {
        slowChecks.add(request.seq());
        Thread.sleep(request.seq() == -1 ? 2_000 : 0);
      }
      return new TestApp.CreditCheck(request.seq(), 7);
    }

    @BridgeHandler(name = "document", description = "Takes documents")
    public void document(JsonNode payload, BridgeContext context) throws Exception {
      ReceivedAttachment attachment = context.attachments().getFirst();
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      try (InputStream in = new DigestInputStream(Files.newInputStream(attachment.file()), digest)) {
        in.transferTo(OutputStream.nullOutputStream());
      }
      documents.add(attachment.size() + " " + HexFormat.of().formatHex(digest.digest()));
    }

    private void record(String name, JsonNode payload, BridgeContext context) {
      byId.computeIfAbsent(context.messageId(), id -> new AtomicInteger()).incrementAndGet();
      handedOn.computeIfAbsent(name, k -> new CopyOnWriteArrayList<>()).add(payload.get("seq").asInt());
    }
  }

  @TempDir Path dir;
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final Flows flows = new Flows();
  private final ReentrantReadWriteLock appLock = new ReentrantReadWriteLock();
  private final ReentrantReadWriteLock modcronLock = new ReentrantReadWriteLock();
  private RunningApp app;
  private volatile StandInModcron modcron;

  @BeforeEach
  void clear() {
    TestApp.RECORD.clear();
  }

  @AfterEach
  void stop() {
    if (modcron != null) {
      modcron.close();
    }
    if (app != null) {
      app.close();
    }
    scheduler.shutdownNow();
  }

  private StandInModcron startModcron(Random jitter) {
    StandInModcron standIn = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
        new ConnectorWire(app.address(), scheduler, jitter, Duration.ofMillis(50)), flows);
    return standIn;
  }

  private void pair() throws Exception {
    app = new RunningApp(dir.resolve("app")).start();
    String code = app.makeCode();
    modcron = startModcron(new Random(SEED));
    modcron.paste(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(10));
    awaitFor(() -> app.bridge().status().isUp() && !app.bridge().status().otherSideTakes().isEmpty(), 20);
  }

  @Test
  void hundredThousandMessagesOverWebSocketsThroughCutsAndRestarts() throws Exception {
    final int events = 40_000;
    final int sends = 10_000;
    final int modcronCalls = 5_000;
    final int appCalls = 5_000;
    Random random = new Random(SEED);
    pair();

    AtomicLong progress = new AtomicLong();
    List<Thread> threads = new ArrayList<>();
    threads.add(appSender("signup", events, progress, i -> new TestApp.Signup(i, "u" + i + "@example.com")));
    threads.add(appSender("visit", events, progress, i -> new TestApp.Visit(i, "/p/" + i)));
    threads.add(Thread.ofPlatform().name("modcron-sends").start(() -> {
      for (int i = 0; i < sends; i++) {
        modcronLock.readLock().lock();
        try {
          modcron.send("create-invite", new TestApp.InviteRequest(i, "x"));
        } finally {
          modcronLock.readLock().unlock();
        }
        progress.incrementAndGet();
      }
    }));
    AtomicInteger modcronCallsAnswered = new AtomicInteger();
    threads.add(Thread.ofPlatform().name("modcron-calls").start(() -> {
      for (int i = 0; i < modcronCalls; i++) {
        final int seq = i;
        java.util.concurrent.CompletableFuture<Frame.Answer> future;
        modcronLock.readLock().lock();
        try {
          future = modcron.call("create-invite", new TestApp.InviteRequest(seq, "y"), Duration.ofSeconds(3));
        } finally {
          modcronLock.readLock().unlock();
        }
        try {
          Frame.Answer answer = future.get(15, TimeUnit.SECONDS);
          assertThat(answer.payload().get("seq").asInt()).isEqualTo(seq);
          modcronCallsAnswered.incrementAndGet();
        } catch (Exception e) {
          // timed out during a cut or a restart: allowed, counted below
        }
        progress.incrementAndGet();
      }
    }));
    AtomicInteger appCallsAnswered = new AtomicInteger();
    threads.add(Thread.ofPlatform().name("app-calls").start(() -> {
      for (int i = 0; i < appCalls; i++) {
        appLock.readLock().lock();
        try {
          TestApp.CreditCheck check = app.bridge().call("credit-check", new TestApp.CreditRequest(i),
              Duration.ofSeconds(3), TestApp.CreditCheck.class);
          assertThat(check.seq()).isEqualTo(i);
          appCallsAnswered.incrementAndGet();
        } catch (BridgeOffline e) {
          i--;
          sleep(10);
          continue;
        } catch (BridgeException e) {
          // timed out during a cut: allowed, counted below
        } finally {
          appLock.readLock().unlock();
        }
        progress.incrementAndGet();
      }
    }));

    long total = 2L * events + sends + modcronCalls + appCalls;
    boolean appRestarted = false;
    boolean modcronRestarted = false;
    int cuts = 0;
    long started = System.nanoTime();
    // cuts follow the progress, not the clock, so a fast run is cut as often as a slow one
    long cutEvery = total / 40;
    long nextCut = cutEvery;
    long lastChange = 0;
    while (threads.stream().anyMatch(Thread::isAlive)) {
      Thread.sleep(5);
      long done = progress.get();
      long gap = TimeUnit.MILLISECONDS.toNanos(5 + random.nextInt(10));
      if (done < nextCut || System.nanoTime() - lastChange < gap) {
        continue;
      }
      nextCut = done + cutEvery;
      lastChange = System.nanoTime();
      if (!appRestarted && done > total * 3 / 10) {
        appLock.writeLock().lock();
        try {
          app.stop();
          app.start();
        } finally {
          appLock.writeLock().unlock();
        }
        appRestarted = true;
      } else if (!modcronRestarted && done > total * 6 / 10) {
        modcronLock.writeLock().lock();
        try {
          modcron.close();
          modcron = startModcron(new Random(SEED + 1));
          modcron.start();
        } finally {
          modcronLock.writeLock().unlock();
        }
        modcronRestarted = true;
      } else {
        modcron.cut();
        cuts++;
      }
    }

    awaitFor(() -> size("signup") == events && size("visit") == events && sendsHandled() == sends
        && app.bridge().status().counts().waiting() == 0 && modcron.waiting() == 0, 180);
    System.out.printf("end to end: %d messages in %d s, %d cuts, app and Modcron restarted; app calls answered %d of "
        + "%d, Modcron calls answered %d of %d%n", total, TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started),
        cuts, appCallsAnswered.get(), appCalls, modcronCallsAnswered.get(), modcronCalls);

    assertThat(appRestarted && modcronRestarted).isTrue();
    assertThat(cuts).isGreaterThan(20);
    assertExactlyOnceInOrder(flows.handedOn.get("signup"), events);
    assertExactlyOnceInOrder(flows.handedOn.get("visit"), events);
    assertExactlyOnceInOrder(TestApp.RECORD.handedOn.get("send"), sends);
    assertThat(flows.byId.values()).allSatisfy(n -> assertThat(n.get()).as("handed on once").isEqualTo(1));
    assertThat(TestApp.RECORD.byId.values()).allSatisfy(n -> assertThat(n.get()).as("handed on once").isEqualTo(1));
    assertThat(appCallsAnswered.get()).isGreaterThan(appCalls * 9 / 10);
    assertThat(modcronCallsAnswered.get()).isGreaterThan(modcronCalls * 9 / 10);
  }

  @Test
  void a16MibAttachmentAndAWithdrawnCallOverAWebSocket() throws Exception {
    pair();
    Path file = dir.resolve("big.bin");
    byte[] data = new byte[16 << 20];
    new Random(SEED).nextBytes(data);
    Files.write(file, data);
    String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    Bridge bridge = app.bridge();
    bridge.send(new Document("big"), new Attachment("big.bin", "application/octet-stream", file));
    awaitFor(() -> flows.documents.size() == 1, 60);
    assertThat(flows.documents).containsExactly((16 << 20) + " " + sha);

    Thread slow = Thread.ofVirtual().start(() -> bridge.call("credit-check", new TestApp.CreditRequest(-1),
        Duration.ofSeconds(10), TestApp.CreditCheck.class));
    awaitFor(() -> flows.slowChecks.contains(-1), 20);
    try {
      bridge.call("credit-check", new TestApp.CreditRequest(-2), Duration.ofMillis(300), TestApp.CreditCheck.class);
      throw new AssertionError("the call should have timed out");
    } catch (BridgeTimedOut e) {
      assertThat(e.taken()).isFalse();
      assertThat(e.getMessage()).isEqualTo("no answer within 300 milliseconds: withdrawn, never handed on");
    }
    slow.join();
    Thread.sleep(500);
    assertThat(flows.slowChecks).containsExactly(-1);
  }

  private int sendsHandled() {
    List<Integer> list = TestApp.RECORD.handedOn.get("send");
    return list == null ? 0 : list.size();
  }

  private int size(String name) {
    List<Integer> list = flows.handedOn.get(name);
    return list == null ? 0 : list.size();
  }

  static void assertExactlyOnceInOrder(List<Integer> handedOn, int count) {
    assertThat(handedOn).as("handed on").isNotNull();
    assertThat(handedOn).as("each handed on once").doesNotHaveDuplicates().hasSize(count);
    assertThat(handedOn).as("in order").isSorted();
  }

  private Thread appSender(String name, int count, AtomicLong progress, IntFunction<Object> event) {
    return Thread.ofPlatform().name("app-" + name).start(() -> {
      for (int i = 0; i < count; i++) {
        while (true) {
          appLock.readLock().lock();
          try {
            app.bridge().send(event.apply(i));
            break;
          } catch (BridgeOutboxFull e) {
            sleep(20);
          } finally {
            appLock.readLock().unlock();
          }
        }
        progress.incrementAndGet();
      }
    });
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void awaitFor(java.util.function.BooleanSupplier condition, int seconds)
      throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("condition not met within " + seconds + " s");
      }
      Thread.sleep(50);
    }
  }
}
