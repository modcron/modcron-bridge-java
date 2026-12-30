package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.Purpose;
import java.net.URI;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A host that gives its threads: everything that a session, an acceptor or a connector does runs on those, and nothing
 * that may wait runs on the scheduler, which serves other sessions too.
 */
class HostThreadsTest {
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final Timing SHORT = new Timing(Duration.ofMillis(200), Duration.ofSeconds(2));
  private static final Timing PATIENT = new Timing(Duration.ofSeconds(10), Duration.ofSeconds(30));
  /** The host's threads by name: its clock, its executor's and those that read its connections. */
  private static final String CLOCK = "host-clock";
  private static final String TASK = "host-task";
  private static final String READER = "host-reader";
  private final ScheduledExecutorService clock = Executors.newSingleThreadScheduledExecutor(
      Thread.ofPlatform().daemon().name(CLOCK).factory());
  private final Executor tasks = task -> Thread.ofPlatform().daemon().name(TASK).start(task);
  /** What ran where: the thread names seen for each kind of step. */
  private final Map<String, Set<String>> ran = new ConcurrentHashMap<>();

  @AfterEach
  void stop() {
    clock.shutdownNow();
  }

  private void note(String step) {
    ran.computeIfAbsent(step, s -> java.util.Collections.synchronizedSet(new TreeSet<>()))
        .add((Thread.currentThread().isVirtual() ? "virtual " : "") + Thread.currentThread().getName());
  }

  /** One end of a connection, read on a thread of the host. */
  private final class Wire implements Link {
    private final ExecutorService reader = Executors.newSingleThreadExecutor(
        Thread.ofPlatform().daemon().name(READER).factory());
    private final CompletableFuture<Session> far = new CompletableFuture<>();
    private final AtomicBoolean gone = new AtomicBoolean();
    /** When set, a send holds its thread until the connection is closed, as a blocking socket does. */
    private volatile CountDownLatch held;

    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      note("send");
      CountDownLatch now = held;
      if (now != null) {
        try {
          now.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return CompletableFuture.failedFuture(new java.io.IOException("closed"));
      }
      put(() -> far.join().received(message));
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public void close(String reason) {
      note("close");
      CountDownLatch now = held;
      if (now != null) {
        now.countDown();
      }
      put(() -> far.join().linkClosed(reason));
    }

    private void put(Runnable step) {
      if (gone.get()) {
        return;
      }
      try {
        reader.execute(step);
      } catch (RejectedExecutionException e) {
        // the test is over
      }
    }
  }

  private final class Told implements SessionListener {
    final CompletableFuture<Void> opened = new CompletableFuture<>();
    final CompletableFuture<Frame> frame = new CompletableFuture<>();
    final CompletableFuture<String> closed = new CompletableFuture<>();
    volatile boolean refusing;

    @Override
    public void opened(Session session, Hello other) {
      note("listener");
      opened.complete(null);
    }

    @Override
    public Refusal beforeRead(Session session, byte[] json) {
      return refusing ? new Refusal(Frame.Result.BUSY, "not now") : null;
    }

    @Override
    public void frame(Session session, Frame got) {
      note("listener");
      frame.complete(got);
    }

    @Override
    public void chunk(Session session, Chunk chunk) {}

    @Override
    public void closed(Session session, String reason) {
      note("listener");
      closed.complete(reason);
    }
  }

  private record Pair(Session a, Told atA, Wire fromA, Session b, Told atB, Wire fromB, Acceptor acceptor) {}

  private Pair open(Timing timing) throws Exception {
    X25519KeyPair keysA = X25519KeyPair.generate(RANDOM);
    X25519KeyPair keysB = X25519KeyPair.generate(RANDOM);
    Wire fromA = new Wire();
    Wire fromB = new Wire();
    Told atA = new Told();
    Told atB = new Told();
    Acceptor acceptor = new Acceptor(link -> Session.listening(link,
        new ByteStreamTest.Keys(keysB, keysA, Purpose.MESSAGES), atB, SessionTest.hello("b", Kind.SERVER, 1), timing,
        clock, RANDOM, tasks), tasks);
    Session b = acceptor.accept(fromB);
    fromA.far.complete(b);
    CompletableFuture<Session> starting = new CompletableFuture<>();
    // the host starts it on a thread of its own, as a connector does
    tasks.execute(() -> starting.complete(Session.connecting(fromA,
        new ByteStreamTest.Keys(keysA, keysB, Purpose.MESSAGES), atA, SessionTest.hello("a", Kind.SERVER, 1), timing,
        clock, RANDOM, tasks)));
    Session a = starting.get(10, TimeUnit.SECONDS);
    fromB.far.complete(a);
    atA.opened.get(10, TimeUnit.SECONDS);
    atB.opened.get(10, TimeUnit.SECONDS);
    return new Pair(a, atA, fromA, b, atB, fromB, acceptor);
  }

  @Test
  void aSessionUsesTheHostsThreadsOnlyAndWaitsOnNoneOfTheSchedulers() throws Exception {
    Pair pair = open(SHORT);
    // a message refused before it is read is answered by the listener's default
    pair.atB().refusing = true;
    tasks.execute(() -> pair.a().send(new Frame.Msg(UUID.randomUUID(), "x", false, null, null, Map.of(), null, "t",
        List.of(), List.of())));
    assertThat(pair.atA().frame.get(10, TimeUnit.SECONDS)).isInstanceOf(Frame.Ack.class);
    pair.atB().refusing = false;
    // pings and pongs, then silence
    Thread.sleep(SHORT.pingAfter().multipliedBy(5).toMillis());
    pair.fromA().gone.set(true);
    pair.fromB().gone.set(true);
    assertThat(pair.atA().closed.get(20, TimeUnit.SECONDS)).startsWith("the other side is gone");
    assertThat(pair.atB().closed.get(20, TimeUnit.SECONDS)).startsWith("the other side is gone");

    Pair stopped = open(PATIENT);
    tasks.execute(() -> stopped.acceptor().close("this side is stopping"));
    assertThat(stopped.atA().closed.get(20, TimeUnit.SECONDS)).isEqualTo("this side is stopping");
    stopped.atB().closed.get(20, TimeUnit.SECONDS);
    assertThat(ran.keySet()).containsExactlyInAnyOrder("send", "close", "listener");
    assertThat(ran.values()).allSatisfy(threads -> assertThat(threads).isSubsetOf(TASK, READER));
  }

  @Test
  void aConnectorDialsOnTheHostsThreadsAndNotOnTheScheduler() throws Exception {
    CountDownLatch dials = new CountDownLatch(3);
    CountDownLatch cancelled = new CountDownLatch(1);
    Connector connector = new Connector(URI.create("ws://example.invalid/x"), link -> null, clock, new Random(1),
        (address, openTimeout, inbound) -> {
          note("dial");
          dials.countDown();
          // it does not settle, so the connector gives it up
          CompletableFuture<Link> never = new CompletableFuture<>();
          var unused = never.whenComplete((link, failure) -> {
            note("given up");
            cancelled.countDown();
          });
          return never;
        }, Duration.ofMillis(10), Duration.ofMillis(20), Duration.ofMillis(10), tasks).onDialFailed(
            cause -> note("told"));
    connector.start();
    assertThat(dials.await(20, TimeUnit.SECONDS)).isTrue();
    assertThat(cancelled.await(10, TimeUnit.SECONDS)).isTrue();
    // on the scheduler's side of the test nothing is left to give up here
    Map<String, Set<String>> seen = Map.copyOf(ran);
    connector.close();
    assertThat(seen.keySet()).containsExactlyInAnyOrder("dial", "given up", "told");
    assertThat(seen.get("dial")).containsExactly(TASK);
    assertThat(seen.get("told")).containsExactly(TASK);
  }

  /** The link holds the thread that sends, and the other side takes nothing: a close still returns, and is told. */
  @Test
  void aCloseReturnsWhenTheLinkHoldsTheThreadThatSends() throws Exception {
    for (boolean anotherSendIsHeld : new boolean[] {false, true}) {
      Pair pair = open(PATIENT);
      pair.fromA().held = new CountDownLatch(1);
      if (anotherSendIsHeld) {
        tasks.execute(() -> {
          try {
            pair.a().send(new Frame.Withdraw(UUID.randomUUID()));
          } catch (SessionClosed e) {
            // as it should
          }
        });
        Thread.sleep(200);
      }
      CompletableFuture<Void> closing = new CompletableFuture<>();
      tasks.execute(() -> {
        pair.a().close("stopping");
        closing.complete(null);
      });
      closing.get(10, TimeUnit.SECONDS);
      assertThat(pair.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo("stopping");
    }
  }
}
