package com.modcron.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.session.Timing;
import com.modcron.bridge.standin.MemoryWire;
import com.modcron.bridge.standin.StandInModcron;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * 100,000 messages across both ways with the connection cut at random and each side restarted from its files: none
 * lost, none handed on twice, order per name kept. Fixed seed.
 *
 * <p>Every few cuts is half-open, as a vehicle losing signal: nothing gets through and only one side is told. When the
 * app is told, the stand-in finds out from its own liveness timeout and then reconnects. When the stand-in is told, it
 * reconnects racing the app's timeout: well before it (the newer connection replaces a session the app still thinks
 * alive), at about the same moment, or after it.
 */
class ReliabilityTest {
  static final long SEED = 20261210L;
  /** Short liveness times on both sides, so half-open links are found out within the run. */
  static final Timing TIMING = new Timing(Duration.ofMillis(200), Duration.ofMillis(600));
  /** Every this many cuts, one is half-open. */
  static final int HALF_OPEN_EVERY = 6;

  /** The half-open cuts, in turn: who is told, and when the stand-in reconnects if it is. */
  enum HalfOpen {
    APP_TOLD(true, 0),
    MODCRON_TOLD_RECONNECTS_WELL_BEFORE_THE_APP_TIMES_OUT(false, 150),
    MODCRON_TOLD_RECONNECTS_AS_THE_APP_TIMES_OUT(false, 600),
    MODCRON_TOLD_RECONNECTS_AFTER_THE_APP_TIMED_OUT(false, 1_000);

    final boolean appTold;
    final long reconnectMillis;

    HalfOpen(boolean appTold, long reconnectMillis) {
      this.appTold = appTold;
      this.reconnectMillis = reconnectMillis;
    }
  }

  @BridgeEvent(name = "signup", description = "A visitor signed up")
  record Signup(int seq, String email) {}

  @BridgeEvent(name = "visit", description = "A page was visited")
  record Visit(int seq, String page) {}

  record InviteRequest(int seq, String email) {}

  record InviteLink(int seq, String url) {}

  record CreditRequest(int seq) {}

  record CreditCheck(int seq, int score) {}

  /** What the app takes: invites, sent (Bridge Out) and called (Bridge Call). */
  public static final class AppHandlers {
    final Map<String, List<Integer>> handedOn = new ConcurrentHashMap<>();
    final Map<UUID, AtomicInteger> byId = new ConcurrentHashMap<>();

    @BridgeHandler(name = "create-invite", description = "Makes an invite link")
    public InviteLink createInvite(InviteRequest request, BridgeContext context) {
      byId.computeIfAbsent(context.messageId(), id -> new AtomicInteger()).incrementAndGet();
      handedOn.computeIfAbsent(context.isCall() ? "call" : "send", k -> new CopyOnWriteArrayList<>())
          .add(request.seq());
      return new InviteLink(request.seq(), "https://example.com/i/" + request.seq());
    }
  }

  /** What the stand-in takes: the two events, and the app's credit-check calls. */
  public static final class Flows {
    final Map<String, List<Integer>> handedOn = new ConcurrentHashMap<>();
    final Map<UUID, AtomicInteger> byId = new ConcurrentHashMap<>();

    @BridgeHandler(name = "signup", description = "Takes signups")
    public void signup(JsonNode payload, BridgeContext context) {
      record("signup", payload, context);
    }

    @BridgeHandler(name = "visit", description = "Takes visits")
    public void visit(JsonNode payload, BridgeContext context) {
      record("visit", payload, context);
    }

    @BridgeHandler(name = "credit-check", description = "Checks credit")
    public CreditCheck creditCheck(CreditRequest request, BridgeContext context) {
      byId.computeIfAbsent(context.messageId(), id -> new AtomicInteger()).incrementAndGet();
      return new CreditCheck(request.seq(), 7);
    }

    private void record(String name, JsonNode payload, BridgeContext context) {
      byId.computeIfAbsent(context.messageId(), id -> new AtomicInteger()).incrementAndGet();
      handedOn.computeIfAbsent(name, k -> new CopyOnWriteArrayList<>()).add(payload.get("seq").asInt());
    }
  }

  @TempDir Path dir;

  private volatile Bridge app;
  private volatile StandInModcron modcron;
  private final ReentrantReadWriteLock appLock = new ReentrantReadWriteLock();
  private final ReentrantReadWriteLock modcronLock = new ReentrantReadWriteLock();
  private final AppHandlers appHandlers = new AppHandlers();
  private final Flows flows = new Flows();
  private MemoryWire wire;

  private Bridge startApp() {
    return Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class, Visit.class)
        .handlers(appHandlers).firstBusyWait(Duration.ofMillis(50)).timing(TIMING).build();
  }

  private StandInModcron startModcron() {
    wire = new MemoryWire(() -> app, 20);
    return new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")).timing(TIMING), wire,
        flows);
  }

  @Test
  void hundredThousandMessagesThroughCutsAndRestarts() throws Exception {
    run(SEED);
  }

  /**
   * One run: the traffic, the cuts and the restarts, then the checks.
   *
   * @param seed decides when the cuts and restarts come
   * @return a line saying what happened
   * @throws Exception if a check fails
   */
  String run(long seed) throws Exception {
    try {
      return runOnce(seed);
    } finally {
      // a failed run leaves nothing running behind it: the next explore seed, and the test JVM's end, must not wait
      // on its threads
      closeQuietly(modcron);
      closeQuietly(app);
    }
  }

  private static void closeQuietly(AutoCloseable side) {
    if (side == null) {
      return;
    }
    try {
      side.close();
    } catch (Exception e) {
      System.out.println("reliability: closing after the run: " + e);
    }
  }

  private String runOnce(long seed) throws Exception {
    final int events = 40_000;
    final int sends = 10_000;
    final int modcronCalls = 5_000;
    final int appCalls = 5_000;
    Random random = new Random(seed);

    app = startApp();
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    modcron = startModcron();
    modcron.paste(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(10));

    AtomicLong progress = new AtomicLong();
    List<Thread> threads = new ArrayList<>();
    threads.add(appSender("signup", events, progress, i -> new Signup(i, "u" + i + "@example.com")));
    threads.add(appSender("visit", events, progress, i -> new Visit(i, "/p/" + i)));
    threads.add(Thread.ofPlatform().daemon().name("modcron-sends").start(() -> {
      for (int i = 0; i < sends; i++) {
        modcronLock.readLock().lock();
        try {
          modcron.send("create-invite", new InviteRequest(i, "x"));
        } finally {
          modcronLock.readLock().unlock();
        }
        progress.incrementAndGet();
      }
    }));
    AtomicInteger modcronCallsAnswered = new AtomicInteger();
    AtomicInteger modcronCallsFailed = new AtomicInteger();
    threads.add(Thread.ofPlatform().daemon().name("modcron-calls").start(() -> {
      for (int i = 0; i < modcronCalls; i++) {
        final int seq = i;
        var future = withModcron(m -> m.call("create-invite", new InviteRequest(seq, "y"), Duration.ofSeconds(2)));
        try {
          Frame.Answer answer = future.get(10, TimeUnit.SECONDS);
          assertThat(answer.payload().get("seq").asInt()).isEqualTo(i);
          modcronCallsAnswered.incrementAndGet();
        } catch (Exception e) {
          modcronCallsFailed.incrementAndGet();
        }
        progress.incrementAndGet();
      }
    }));
    Map<String, Integer> failures = new ConcurrentHashMap<>();
    AtomicInteger appCallsAnswered = new AtomicInteger();
    AtomicInteger appCallsFailed = new AtomicInteger();
    AtomicInteger appCallsOffline = new AtomicInteger();
    threads.add(Thread.ofPlatform().daemon().name("app-calls").start(() -> {
      for (int i = 0; i < appCalls; i++) {
        appLock.readLock().lock();
        try {
          CreditCheck check = app.call("credit-check", new CreditRequest(i), Duration.ofSeconds(2),
              CreditCheck.class);
          assertThat(check.seq()).isEqualTo(i);
          appCallsAnswered.incrementAndGet();
        } catch (BridgeOffline e) {
          appCallsOffline.incrementAndGet();
          i--;
          sleep(5);
          continue;
        } catch (BridgeException e) {
          appCallsFailed.incrementAndGet();
          failures.merge(e.getClass().getSimpleName() + ": " + e.getMessage().replaceAll("[0-9a-f-]{36}", "<id>"),
              1, Integer::sum);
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
    Map<HalfOpen, Integer> halfOpen = new java.util.EnumMap<>(HalfOpen.class);
    while (threads.stream().anyMatch(Thread::isAlive)) {
      Thread.sleep(20 + random.nextInt(200));
      long done = progress.get();
      if (!appRestarted && done > total * 3 / 10) {
        appLock.writeLock().lock();
        try {
          app.close();
          app = startApp();
        } finally {
          appLock.writeLock().unlock();
        }
        appRestarted = true;
      } else if (!modcronRestarted && done > total * 6 / 10) {
        modcronLock.writeLock().lock();
        try {
          modcron.close();
          modcron = startModcron();
          modcron.start();
        } finally {
          modcronLock.writeLock().unlock();
        }
        modcronRestarted = true;
      } else if (cuts % HALF_OPEN_EVERY == HALF_OPEN_EVERY - 1) {
        HalfOpen kind = HalfOpen.values()[halfOpen.values().stream().mapToInt(Integer::intValue).sum()
            % HalfOpen.values().length];
        // jitter around the app's timeout, so "about the same moment" falls on either side of it across runs
        wire.halfCut(kind.appTold, kind.reconnectMillis + random.nextInt(50));
        halfOpen.merge(kind, 1, Integer::sum);
        cuts++;
        Thread.sleep(kind.reconnectMillis);
      } else {
        wire.cut();
        cuts++;
      }
    }
    assertThat(appRestarted && modcronRestarted).isTrue();
    // the fixed seed must meet every kind; a fresh seed with a short run may not
    assertThat(seed != SEED || halfOpen.size() == HalfOpen.values().length).as("every kind of half-open cut came")
        .isTrue();
    assertThat(halfOpen.keySet()).as("only known kinds").isSubsetOf(java.util.EnumSet.allOf(HalfOpen.class));

    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
    while (System.nanoTime() < end && !(size(flows, "signup") == events && size(flows, "visit") == events
        && sendsHandled() == sends && app.status().counts().waiting() == 0 && modcron.waiting() == 0)) {
      Thread.sleep(50);
    }
    String report = String.format("seed %d: %d cuts (half-open %s); app calls %d answered, %d failed (%d tries offline); modcron "
        + "calls %d answered, %d failed", seed, cuts, halfOpen, appCallsAnswered.get(), appCallsFailed.get(),
        appCallsOffline.get(), modcronCallsAnswered.get(), modcronCallsFailed.get());
    System.out.println("reliability: " + report);
    failures.forEach((words, n) -> System.out.println("  " + n + " x " + words));

    assertExactlyOnceInOrder(flows.handedOn.get("signup"), events);
    assertExactlyOnceInOrder(flows.handedOn.get("visit"), events);
    assertExactlyOnceInOrder(appHandlers.handedOn.get("send"), sends);
    assertThat(flows.byId.values()).allSatisfy(n -> assertThat(n.get()).isEqualTo(1));
    assertThat(appHandlers.byId.values()).allSatisfy(n -> assertThat(n.get()).isEqualTo(1));
    assertThat(app.status().counts().waiting()).isZero();
    assertThat(modcron.waiting()).isZero();
    assertThat(appCallsAnswered.get() + appCallsFailed.get()).isEqualTo(appCalls);
    assertThat(modcronCallsAnswered.get() + modcronCallsFailed.get()).isEqualTo(modcronCalls);
    assertThat(appCallsAnswered.get()).isGreaterThan(appCalls / 2);
    assertThat(modcronCallsAnswered.get()).isGreaterThan(modcronCalls / 2);
    return report;
  }

  /** Points the next run at a fresh folder. */
  void useFolder(Path folder) {
    this.dir = folder;
  }

  private int sendsHandled() {
    List<Integer> list = appHandlers.handedOn.get("send");
    return list == null ? 0 : list.size();
  }

  private static int size(Flows flows, String name) {
    List<Integer> list = flows.handedOn.get(name);
    return list == null ? 0 : list.size();
  }

  static void assertExactlyOnceInOrder(List<Integer> handedOn, int count) {
    assertThat(handedOn).as("handed on").isNotNull();
    assertThat(handedOn).as("each handed on once").doesNotHaveDuplicates().hasSize(count);
    assertThat(handedOn).as("in order").isSorted();
  }

  private <T> T withModcron(java.util.function.Function<StandInModcron, T> action) {
    modcronLock.readLock().lock();
    try {
      return action.apply(modcron);
    } finally {
      modcronLock.readLock().unlock();
    }
  }

  private Thread appSender(String name, int count, AtomicLong progress,
      java.util.function.IntFunction<Object> event) {
    return Thread.ofPlatform().daemon().name("app-" + name).start(() -> {
      for (int i = 0; i < count; i++) {
        while (true) {
          appLock.readLock().lock();
          try {
            app.send(event.apply(i));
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
}
