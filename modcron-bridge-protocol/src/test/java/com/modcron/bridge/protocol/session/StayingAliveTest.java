package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.Purpose;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.JsonNodeFactory;

/** What keeps a connection, and what notices that it is gone, goes on whatever else the process is doing. */
class StayingAliveTest {
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final Timing SHORT = new Timing(Duration.ofMillis(300), Duration.ofSeconds(3));
  private static final Purpose BYTES = new Purpose("tsl1:", "test-alive", Purpose.Carries.BYTES,
      Purpose.CodeTime.MAKER,
      new Purpose.Words("test code", "Test Alive code", "joined", "join again", "test protocol"));
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  /** What the sessions are given; a test puts another in its place. */
  private volatile Executor executorOfA = Apart.EACH_ITS_THREAD;
  private volatile Executor executorOfB = Apart.EACH_ITS_THREAD;

  @AfterEach
  void stop() {
    scheduler.shutdownNow();
  }

  /** Counts what a session tells its side. */
  private static class Side implements SessionListener {
    final List<String> heard = new CopyOnWriteArrayList<>();
    final CompletableFuture<Void> opened = new CompletableFuture<>();
    final CompletableFuture<String> closed = new CompletableFuture<>();
    final CountDownLatch holding = new CountDownLatch(1);
    final CountDownLatch letGo = new CountDownLatch(1);

    @Override
    public void opened(Session session, Hello other) {
      heard.add("opened");
      opened.complete(null);
    }

    @Override
    public void frame(Session session, Frame frame) {
      if (frame instanceof Frame.Msg) {
        bytes(session, null);
      }
    }

    @Override
    public void chunk(Session session, Chunk chunk) {}

    @Override
    public void bytes(Session session, ByteBuffer data) {
      holding.countDown();
      try {
        assertThat(letGo.await(30, TimeUnit.SECONDS)).isTrue();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    @Override
    public void closed(Session session, String reason) {
      heard.add("closed");
      closed.complete(reason);
    }
  }

  /** Notes, for each short message (a ping or a pong), whether it was sent on a virtual thread. */
  private record Watched(Link to, List<Boolean> virtual) implements Link {
    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      virtual.add(Thread.currentThread().isVirtual());
      return to.send(message);
    }

    @Override
    public void close(String reason) {
      to.close(reason);
    }
  }

  private record Pair(Session a, Side atA, Session b, Side atB, MemoryLink fromA, MemoryLink fromB,
      List<Boolean> virtual) {}

  private Pair open(Purpose purpose) throws Exception {
    X25519KeyPair keysA = X25519KeyPair.generate(RANDOM);
    X25519KeyPair keysB = X25519KeyPair.generate(RANDOM);
    MemoryLink[] links = MemoryLink.pair();
    links[0].room = 4;
    links[1].room = 4;
    List<Boolean> virtual = new CopyOnWriteArrayList<>();
    Side atA = new Side();
    Side atB = new Side();
    Session b = Session.listening(new Watched(links[1], virtual),
        new ByteStreamTest.Keys(keysB, keysA, purpose), atB, SessionTest.hello("b", Kind.SERVER, 1), SHORT,
        scheduler, RANDOM, task -> executorOfB.execute(task));
    links[0].deliverTo(b);
    Session a = Session.connecting(new Watched(links[0], virtual),
        new ByteStreamTest.Keys(keysA, keysB, purpose), atA, SessionTest.hello("a", Kind.SERVER, 1), SHORT,
        scheduler, RANDOM, task -> executorOfA.execute(task));
    links[1].deliverTo(a);
    atA.opened.get(20, TimeUnit.SECONDS);
    atB.opened.get(20, TimeUnit.SECONDS);
    return new Pair(a, atA, b, atB, links[0], links[1], virtual);
  }

  @Test
  void pingsAndPongsGoOutOnOrdinaryThreads() throws Exception {
    Pair pair = open(Purpose.MESSAGES);
    // handshake and hellos
    int before = pair.virtual().size();
    awaitCount(pair.virtual(), before + 6);
    assertThat(pair.virtual().subList(before, before + 6)).containsOnly(false);
    pair.a().close("done");
  }

  @Test
  void aCheckThatFailsDoesNotEndTheChecks() throws Exception {
    Pair pair = open(Purpose.MESSAGES);
    AtomicInteger failures = new AtomicInteger();
    // what a system does that gives no thread, and what nobody foresees
    Executor failing = task -> {
      if (failures.incrementAndGet() % 2 == 0) {
        throw new OutOfMemoryError("unable to create native thread (thrown by the test)");
      }
      throw new InternalError("thrown by the test");
    };
    executorOfA = failing;
    executorOfB = failing;
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (failures.get() < 4 && System.nanoTime() < end) {
      Thread.sleep(10);
    }
    assertThat(failures.get()).as("pings tried again").isGreaterThanOrEqualTo(4);
    // no ping goes out on either side any more: each must notice the silence
    assertThat(pair.atA().closed.get(20, TimeUnit.SECONDS)).isNotNull();
    assertThat(pair.atB().closed.get(20, TimeUnit.SECONDS)).isNotNull();
    assertThat(List.of(pair.atA().closed.get(), pair.atB().closed.get())).anyMatch(
        reason -> reason.startsWith("the other side is gone: nothing heard for"));
  }

  /** A stall shorter than the silence limit is nothing; a longer one ends the session, told once on each side. */
  @Test
  void aShortStallChangesNothingAndALongOneIsToldOnce() throws Exception {
    Pair pair = open(Purpose.MESSAGES);
    for (int i = 0; i < 3; i++) {
      pair.fromA().stall(Duration.ofSeconds(1));
      pair.fromB().stall(Duration.ofSeconds(1));
      Thread.sleep(2_000);
    }
    assertThat(pair.a().isOpen() && pair.b().isOpen()).isTrue();
    assertThat(pair.atA().heard).containsExactly("opened");
    assertThat(pair.atB().heard).containsExactly("opened");
    assertThat(pair.a().heardAgo()).isLessThan(SHORT.goneAfter());

    pair.fromA().gone = true;
    pair.fromB().gone = true;
    assertThat(pair.atA().closed.get(20, TimeUnit.SECONDS)).startsWith("the other side is gone: nothing heard for");
    assertThat(pair.atB().closed.get(20, TimeUnit.SECONDS)).startsWith("the other side is gone: nothing heard for");
    Duration atTheEnd = pair.a().heardAgo();
    assertThat(atTheEnd).as("counted from when it was last heard").isGreaterThanOrEqualTo(SHORT.goneAfter());
    Thread.sleep(200);
    assertThat(pair.a().heardAgo()).as("it goes on counting").isGreaterThan(atTheEnd);
    assertThat(pair.atA().heard).containsExactly("opened", "closed");
    assertThat(pair.atB().heard).containsExactly("opened", "closed");
  }

  /** Only bytes may hold the reader: a session that carries messages counts the time a listener takes as silence. */
  @Test
  void aMessageThatIsHeldBuysNoTime() throws Exception {
    Pair pair = open(Purpose.MESSAGES);
    pair.b().send(new Frame.Msg(UUID.randomUUID(), "signup", false, null, JsonNodeFactory.instance.stringNode("x"),
        null, null, null, null, List.of()));
    assertThat(pair.atA().holding.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(pair.atA().closed.get(20, TimeUnit.SECONDS)).as("while it is held")
        .startsWith("the other side is gone: nothing heard for");
    pair.atA().letGo.countDown();
  }

  /** A send held back for a long time, while the other side goes on pinging: its pings do not pile up threads here. */
  @Test
  void pingsThatCannotBeAnsweredYetWaitAsOne() throws Exception {
    Pair pair = open(BYTES);
    AtomicInteger pongs = new AtomicInteger();
    Thread sending = Thread.ofPlatform().daemon().start(() -> {
      try {
        pair.a().sendBytes(ByteBuffer.allocate(3_000_000));
      } catch (SessionClosed e) {
        // the test is over
      }
    });
    assertThat(pair.atB().holding.await(10, TimeUnit.SECONDS)).isTrue();
    // the send has filled what the connection holds by now
    Thread.sleep(300);
    // while its send is held back this side sends no ping: all it starts here are pongs
    executorOfA = task -> {
      pongs.incrementAndGet();
      Apart.EACH_ITS_THREAD.execute(task);
    };
    AtomicInteger pings = new AtomicInteger();
    pair.fromB().tap = message -> pings.incrementAndGet();
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (pings.get() < 6 && System.nanoTime() < end) {
      Thread.sleep(20);
    }
    assertThat(pings.get()).as("pings of the held side").isGreaterThanOrEqualTo(6);
    assertThat(sending.isAlive()).as("the send is held back").isTrue();
    assertThat(pongs.get()).as("threads that wait to answer").isLessThanOrEqualTo(1);
    pair.b().close("done");
    pair.atB().letGo.countDown();
  }

  private static void awaitCount(List<?> list, int count) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (list.size() < count && System.nanoTime() < end) {
      Thread.sleep(10);
    }
    assertThat(list).hasSizeGreaterThanOrEqualTo(count);
  }
}
