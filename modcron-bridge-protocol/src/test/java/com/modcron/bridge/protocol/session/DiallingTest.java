package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** What a host learns from dialling: why an opening failed, and one dial that is not tried again. */
class DiallingTest {
  private static final URI ADDRESS = URI.create("wss://example.invalid/modcron-bridge");
  private static final Timing PATIENT = new Timing(Duration.ofSeconds(10), Duration.ofSeconds(30));
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final HostDialler dialler = new HostDialler();

  @AfterEach
  void stop() {
    scheduler.shutdownNow();
  }

  /** A host's dialler, settled by the test. */
  private static final class HostDialler implements Dialler {
    final List<CompletableFuture<Link>> dials = new CopyOnWriteArrayList<>();
    final List<Inbound> inbounds = new CopyOnWriteArrayList<>();
    final AtomicBoolean closed = new AtomicBoolean();

    @Override
    public CompletableFuture<Link> dial(URI address, Duration openTimeout, Inbound inbound) {
      CompletableFuture<Link> dial = new CompletableFuture<>();
      inbounds.add(inbound);
      dials.add(dial);
      return dial;
    }

    @Override
    public void close() {
      closed.set(true);
    }
  }

  private static final class OpenLink implements Link {
    final List<ByteBuffer> sent = new CopyOnWriteArrayList<>();
    final List<String> closes = new CopyOnWriteArrayList<>();

    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      sent.add(message);
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public void close(String reason) {
      closes.add(reason);
    }
  }

  private static final class Quiet implements SessionListener {
    final CompletableFuture<String> closed = new CompletableFuture<>();

    @Override
    public void opened(Session session, Hello other) {}

    @Override
    public void frame(Session session, Frame frame) {}

    @Override
    public void chunk(Session session, Chunk chunk) {}

    @Override
    public void closed(Session session, String reason) {
      closed.complete(reason);
    }
  }

  private Session start(Link link, SessionListener listener) {
    return Session.connecting(link, new MemoryPairing("modcron-1"), listener,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, new SecureRandom());
  }

  @Test
  void aConnectorSaysWhyEachOpeningFailedAndTriesAgain() throws Exception {
    List<Throwable> causes = new CopyOnWriteArrayList<>();
    Connector connector = new Connector(ADDRESS, link -> start(link, new Quiet()), scheduler, new Random(1), dialler,
        Duration.ofMillis(10), Duration.ofMillis(20), Duration.ofSeconds(5)).onDialFailed(causes::add);
    connector.start();
    IOException first = new IOException("refused");
    awaitCount(dialler.dials, 1);
    dialler.dials.getFirst().completeExceptionally(first);
    awaitCount(dialler.dials, 2);
    IOException second = new IOException("no such host");
    dialler.dials.get(1).completeExceptionally(second);
    awaitCount(dialler.dials, 3);
    assertThat(causes).containsExactly(first, second);
    connector.close();
    assertThat(dialler.dials.get(2)).isCancelled();
    assertThat(causes).as("a dial given up by close() is no failure").hasSize(2);
  }

  @Test
  void theJdkDiallersFailureIsHandedOnWithItsCause() throws Exception {
    int nobody;
    try (ServerSocket free = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      nobody = free.getLocalPort();
    }
    try (Dialler jdk = Dialler.jdk()) {
      CompletableFuture<Session> dial = Connector.once(URI.create("ws://127.0.0.1:" + nobody + "/x"),
          link -> start(link, new Quiet()), scheduler, jdk);
      assertThatThrownBy(() -> dial.get(20, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
          .hasCauseInstanceOf(IOException.class);
    }
  }

  @Test
  void aCloseWhileTheSessionStartsClosesThatSessionToo() throws Exception {
    CountDownLatch starting = new CountDownLatch(1);
    CountDownLatch goOn = new CountDownLatch(1);
    CompletableFuture<Session> started = new CompletableFuture<>();
    Quiet told = new Quiet();
    Connector connector = new Connector(ADDRESS, link -> {
      starting.countDown();
      await(goOn);
      Session session = start(link, told);
      started.complete(session);
      return session;
    }, scheduler, new Random(1), dialler);
    connector.start();
    awaitCount(dialler.dials, 1);
    OpenLink link = new OpenLink();
    Thread.ofPlatform().daemon().start(() -> dialler.dials.getFirst().complete(link));
    await(starting);
    connector.close();
    goOn.countDown();
    Session session = started.get(10, TimeUnit.SECONDS);
    assertThat(told.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the other side stopped");
    assertThat(session.isClosed()).isTrue();
    assertThat(link.closes).containsExactly("the other side stopped");
  }

  private Connector connector(java.util.function.Function<Link, Session> sessions, Duration first, Duration longest) {
    return new Connector(ADDRESS, sessions, scheduler, new Random(1), dialler, first, longest, Duration.ofSeconds(5));
  }

  /** A host's dialler that breaks its promise: it does not report that a connection ended. */
  @Test
  void aConnectionWhoseSessionIsOverIsDialledAgainAlsoWhenTheDiallerSaysNothing() throws Exception {
    List<Session> sessions = new CopyOnWriteArrayList<>();
    Connector connector = connector(link -> {
      Session session = start(link, new Quiet());
      sessions.add(session);
      return session;
    }, Duration.ofMillis(10), Duration.ofMillis(20));
    connector.start();
    awaitCount(dialler.dials, 1);
    dialler.dials.getFirst().complete(new OpenLink());
    awaitCount(sessions, 1);
    sessions.getFirst().close("nothing heard");
    awaitCount(dialler.dials, 2);
    // told late after all: the connection that is being opened now is left alone
    dialler.inbounds.getFirst().ended("late");
    Thread.sleep(200);
    assertThat(dialler.dials).hasSize(2);
    connector.close();
  }

  @Test
  void aSessionThatCannotStartIsTriedAgainAlsoWhenTheDiallerSaysNothing() throws Exception {
    List<Error> thrown = List.of(new InternalError("thrown by the test"), new OutOfMemoryError("thrown by the test"));
    java.util.concurrent.atomic.AtomicInteger starts = new java.util.concurrent.atomic.AtomicInteger();
    Connector connector = connector(link -> {
      int start = starts.getAndIncrement();
      if (start < thrown.size()) {
        throw thrown.get(start);
      }
      throw new IllegalStateException("no keys");
    }, Duration.ofMillis(10), Duration.ofMillis(20));
    connector.start();
    for (int i = 0; i < 4; i++) {
      awaitCount(dialler.dials, i + 1);
      OpenLink link = new OpenLink();
      dialler.dials.get(i).complete(link);
      awaitCount(link.closes, 1);
    }
    awaitCount(dialler.dials, 5);
    connector.close();
  }

  @Test
  void aDiallerThatThrowsIsAskedAgain() throws Exception {
    java.util.concurrent.atomic.AtomicInteger asked = new java.util.concurrent.atomic.AtomicInteger();
    List<Throwable> causes = new CopyOnWriteArrayList<>();
    Connector connector = new Connector(ADDRESS, link -> start(link, new Quiet()), scheduler, new Random(1),
        (address, openTimeout, inbound) -> {
          if (asked.incrementAndGet() % 2 == 0) {
            throw new IllegalStateException("thrown by the test");
          }
          throw new OutOfMemoryError("unable to create native thread (thrown by the test)");
        }, Duration.ofMillis(10), Duration.ofMillis(20), Duration.ofSeconds(5)).onDialFailed(causes::add);
    connector.start();
    awaitCount(causes, 4);
    connector.close();
    assertThat(causes.subList(0, 4)).hasOnlyElementsOfTypes(OutOfMemoryError.class, IllegalStateException.class);
  }

  @Test
  void aHostCanAskWhenItIsTriedNextAndHaveItTriedNow() throws Exception {
    Connector connector = connector(link -> start(link, new Quiet()), Duration.ofHours(1), Duration.ofHours(4));
    assertThat(connector.sinceLastTry()).isNull();
    assertThat(connector.untilNextTry()).isNull();
    connector.start();
    awaitCount(dialler.dials, 1);
    assertThat(connector.untilNextTry()).as("while it opens").isNull();
    assertThat(connector.tryNow()).as("while it opens").isFalse();
    dialler.dials.getFirst().completeExceptionally(new IOException("refused"));
    assertThat(nextTry(connector)).isBetween(Duration.ofMinutes(47), Duration.ofMinutes(73));
    assertThat(connector.sinceLastTry()).isLessThan(Duration.ofMinutes(5));
    assertThat(connector.tryNow()).isTrue();
    awaitCount(dialler.dials, 2);
    dialler.dials.get(1).completeExceptionally(new IOException("refused"));
    assertThat(nextTry(connector)).as("the waits start from the first again").isLessThan(Duration.ofMinutes(73));
    connector.close();
    assertThat(connector.untilNextTry()).isNull();
    assertThat(connector.tryNow()).isFalse();
    assertThat(dialler.dials).hasSize(2);
  }

  /** The next try is just coming up, or waits for the host's executor: there is nothing left to bring forward. */
  @Test
  void tryingNowAsATryComesUpDoesNotDialTwice() throws Exception {
    List<Runnable> notRunYet = new CopyOnWriteArrayList<>();
    List<Boolean> triedNow = new CopyOnWriteArrayList<>();
    java.util.concurrent.atomic.AtomicReference<Connector> itself =
        new java.util.concurrent.atomic.AtomicReference<>();
    Connector connector = new Connector(ADDRESS, link -> start(link, new Quiet()), scheduler, new Random(1), dialler,
        Duration.ofMillis(10), Duration.ofMillis(20), Duration.ofSeconds(5), task -> {
          // on the scheduler's thread, as it hands the try over
          triedNow.add(itself.get().tryNow());
          notRunYet.add(task);
        });
    itself.set(connector);
    connector.start();
    awaitCount(notRunYet, 1);
    assertThat(connector.tryNow()).as("handed over, not run yet").isFalse();
    Thread.sleep(200);
    assertThat(triedNow).as("while it is handed over").containsExactly(false);
    assertThat(notRunYet).hasSize(1);
    notRunYet.getFirst().run();
    assertThat(dialler.dials).hasSize(1);
    connector.close();
  }

  /** A scheduler whose tasks the test runs itself, also one that was cancelled too late to be stopped. */
  private static final class ByHand {
    /** What was scheduled, in order. */
    record Task(Runnable run, long millis) {}

    final List<Task> tasks = new CopyOnWriteArrayList<>();
    final ScheduledExecutorService scheduler = (ScheduledExecutorService) java.lang.reflect.Proxy.newProxyInstance(
        DiallingTest.class.getClassLoader(), new Class<?>[] {ScheduledExecutorService.class},
        (proxy, method, args) -> {
          if (!method.getName().equals("schedule") || !(args[0] instanceof Runnable run)) {
            throw new AssertionError("not expected here: " + method);
          }
          tasks.add(new Task(run, ((TimeUnit) args[2]).toMillis((long) args[1])));
          return java.lang.reflect.Proxy.newProxyInstance(DiallingTest.class.getClassLoader(),
              new Class<?>[] {java.util.concurrent.ScheduledFuture.class},
              (future, called, with) -> called.getName().equals("cancel") ? true : null);
        });
  }

  /** The try was already coming up when {@code tryNow()} put another in its place: both run, and one dials. */
  @Test
  void aTryThatCameUpAsAnotherTookItsPlaceDialsOnceBetweenThem() {
    ByHand byHand = new ByHand();
    Connector connector = new Connector(ADDRESS, link -> start(link, new Quiet()), byHand.scheduler, new Random(1),
        dialler, Duration.ofSeconds(1), Duration.ofSeconds(15), Duration.ofSeconds(5), Runnable::run);
    connector.start();
    assertThat(connector.tryNow()).isTrue();
    assertThat(byHand.tasks).hasSize(2);
    ByHand.Task old = byHand.tasks.get(0);
    ByHand.Task inItsPlace = byHand.tasks.get(1);
    old.run().run();
    assertThat(dialler.dials).hasSize(1);
    inItsPlace.run().run();
    assertThat(dialler.dials).hasSize(1);
    connector.close();
  }

  @Test
  void eachWaitIsSpreadByAFifthBothWays() {
    for (double drawn : new double[] {0, 0.5, Math.nextDown(1.0)}) {
      ByHand byHand = new ByHand();
      HostDialler failing = new HostDialler();
      Connector connector = new Connector(ADDRESS, link -> start(link, new Quiet()), byHand.scheduler, new Random() {
        private static final long serialVersionUID = 1L;

        @Override
        public double nextDouble() {
          return drawn;
        }
      }, failing, Duration.ofSeconds(1), Duration.ofSeconds(15), Duration.ofSeconds(5), Runnable::run);
      connector.start();
      List<Long> waits = new CopyOnWriteArrayList<>();
      for (int i = 0; i < 6; i++) {
        byHand.tasks.getLast().run().run();
        failing.dials.getLast().completeExceptionally(new IOException("refused"));
        waits.add(byHand.tasks.getLast().millis());
      }
      long percent = Math.round(80 + 40 * drawn);
      assertThat(waits).as("drawn: %s", drawn).containsExactly(10 * percent, 20 * percent, 40 * percent, 80 * percent,
          150 * percent, 150 * percent);
      connector.close();
    }
  }

  /** The wait grows to the longest and no further; a session that opened starts it from the first again. */
  @Test
  void theWaitGrowsToTheLongestAndStartsAgainAfterASessionThatOpened() throws Exception {
    MemoryPairing listening = new MemoryPairing("modcron-2");
    MemoryPairing connecting = new MemoryPairing("modcron-1");
    connecting.paste(listening.make(null));
    CompletableFuture<Session> opened = new CompletableFuture<>();
    Connector connector = connector(link -> Session.connecting(link, connecting, new SessionListener() {
      @Override
      public void opened(Session session, Hello other) {
        opened.complete(session);
      }

      @Override
      public void frame(Session session, Frame frame) {}

      @Override
      public void chunk(Session session, Chunk chunk) {}

      @Override
      public void closed(Session session, String reason) {}
    }, SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, new SecureRandom()), Duration.ofMinutes(1),
        Duration.ofMinutes(15));
    connector.start();
    int dials = 0;
    // 1, 2, 4, 8, 15 and 15 minutes, each spread by a fifth
    for (int minutes : new int[] {1, 2, 4, 8, 15, 15}) {
      awaitCount(dialler.dials, ++dials);
      dialler.dials.get(dials - 1).completeExceptionally(new IOException("refused"));
      Duration wait = nextTry(connector);
      assertThat(wait).isBetween(Duration.ofSeconds(minutes * 60L * 8 / 10 - 30), Duration.ofSeconds(
          minutes * 60L * 12 / 10 + 1));
      attemptNow(connector);
    }
    awaitCount(dialler.dials, ++dials);
    Dialler.Inbound inbound = dialler.inbounds.get(dials - 1);
    java.util.concurrent.ExecutorService wire = Executors.newSingleThreadExecutor();
    try {
      Session far = Session.listening(new Link() {
        @Override
        public CompletableFuture<Void> send(ByteBuffer message) {
          wire.execute(() -> inbound.received(message));
          return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close(String reason) {}
      }, listening, new Quiet(), SessionTest.hello("modcron-2", Kind.SERVER, 1), PATIENT, scheduler,
          new SecureRandom());
      java.util.concurrent.ExecutorService toFar = Executors.newSingleThreadExecutor();
      try {
        dialler.dials.get(dials - 1).complete(new Link() {
          @Override
          public CompletableFuture<Void> send(ByteBuffer message) {
            toFar.execute(() -> far.received(message));
            return CompletableFuture.completedFuture(null);
          }

          @Override
          public void close(String reason) {}
        });
        opened.get(20, TimeUnit.SECONDS);
        assertThat(connector.untilNextTry()).as("while it is connected").isNull();
        inbound.ended("cut");
        assertThat(nextTry(connector)).isLessThan(Duration.ofSeconds(73));
      } finally {
        toFar.shutdownNow();
      }
    } finally {
      wire.shutdownNow();
      connector.close();
    }
  }

  /** The wait before the next try, once the connector has seen the last one fail. */
  private static Duration nextTry(Connector connector) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    Duration next = connector.untilNextTry();
    while (next == null && System.nanoTime() < end) {
      Thread.sleep(5);
      next = connector.untilNextTry();
    }
    assertThat(next).as("a next try is waiting").isNotNull();
    return next;
  }

  /** Runs the waiting try at once and leaves the waits as they are, which {@link Connector#tryNow()} does not. */
  private static void attemptNow(Connector connector) throws Exception {
    java.lang.reflect.Field pending = Connector.class.getDeclaredField("pending");
    pending.setAccessible(true);
    ((java.util.concurrent.ScheduledFuture<?>) pending.get(connector)).cancel(false);
    java.lang.reflect.Method attempt = Connector.class.getDeclaredMethod("attemptApart");
    attempt.setAccessible(true);
    attempt.invoke(connector);
  }

  @Test
  void oneDialThatFailsSaysWhyAndIsNotTriedAgain() throws Exception {
    IOException refused = new IOException("refused");
    CompletableFuture<Session> dial = Connector.once(ADDRESS, link -> start(link, new Quiet()), scheduler, dialler);
    dialler.dials.getFirst().completeExceptionally(refused);
    assertThatThrownBy(() -> dial.get(10, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class).cause()
        .isSameAs(refused);
    // longer than a connector's first wait with its jitter
    Thread.sleep(1_500);
    assertThat(dialler.dials).hasSize(1);
    assertThat(dialler.closed).as("the dialler serves other dials").isFalse();
  }

  @Test
  void oneDialGivesItsSessionAndItsEndIsNotDialledAgain() throws Exception {
    OpenLink link = new OpenLink();
    Quiet told = new Quiet();
    CompletableFuture<Session> dial = Connector.once(ADDRESS, l -> start(l, told), scheduler, dialler);
    dialler.dials.getFirst().complete(link);
    Session session = dial.get(10, TimeUnit.SECONDS);
    assertThat(link.sent).as("the first handshake message").hasSize(1);
    dialler.inbounds.getFirst().ended("gone");
    assertThat(told.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the connection closed: gone");
    assertThat(session.isClosed()).isTrue();
    Thread.sleep(1_500);
    assertThat(dialler.dials).hasSize(1);
  }

  @Test
  void oneDialThatIsCancelledGivesTheOpeningUp() {
    CompletableFuture<Session> dial = Connector.once(ADDRESS, link -> start(link, new Quiet()), scheduler, dialler);
    dial.cancel(true);
    assertThat(dialler.dials.getFirst()).isCancelled();
  }

  private static void await(CountDownLatch latch) {
    try {
      assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void awaitCount(List<?> list, int count) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (list.size() < count && System.nanoTime() < end) {
      Thread.sleep(5);
    }
    assertThat(list).hasSizeGreaterThanOrEqualTo(count);
  }
}
