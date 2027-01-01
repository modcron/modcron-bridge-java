package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.pairing.PairingWords;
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
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** How a session ends: the goodbye goes out also while this side is sending, and its listener hears things in order. */
class ClosingTest {
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final Timing PATIENT = new Timing(Duration.ofSeconds(10), Duration.ofSeconds(30));
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

  @AfterEach
  void stop() {
    scheduler.shutdownNow();
  }

  /** Records what a session tells its side, and lets a test act while it is told that the session opened. */
  private static class Told implements SessionListener {
    final List<String> heard = new CopyOnWriteArrayList<>();
    final CompletableFuture<String> closed = new CompletableFuture<>();
    final CompletableFuture<Void> opened = new CompletableFuture<>();

    @Override
    public void opened(Session session, Hello other) {
      heard.add("opened");
      opened.complete(null);
    }

    @Override
    public void frame(Session session, Frame frame) {}

    @Override
    public void chunk(Session session, Chunk chunk) {}

    @Override
    public void closed(Session session, String reason) {
      heard.add("closed");
      closed.complete(reason);
    }
  }

  /** A connection that takes a while for each message, as a slow line does. */
  private record SlowLink(Link to, ScheduledExecutorService scheduler, Duration each) implements Link {
    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      return to.send(message).thenCompose(sent -> {
        CompletableFuture<Void> later = new CompletableFuture<>();
        var unused = scheduler.schedule(() -> later.complete(null), each.toMillis(), TimeUnit.MILLISECONDS);
        return later;
      });
    }

    @Override
    public void close(String reason) {
      to.close(reason);
    }
  }

  private record Sides(Session app, Session server, List<MemoryLink> links) {}

  private Sides open(Pairing app, Told appTold, Duration eachSendOfTheApp, Pairing server,
      Told serverTold) {
    MemoryLink[] links = MemoryLink.pair();
    Link appLink = eachSendOfTheApp.isZero() ? links[1] : new SlowLink(links[1], scheduler, eachSendOfTheApp);
    Session appSession = Session.listening(appLink, app, appTold, SessionTest.hello("investor-site", Kind.APP, 1),
        PATIENT, scheduler, RANDOM);
    links[0].deliverTo(appSession);
    Session serverSession = Session.connecting(links[0], server, serverTold,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM);
    links[1].deliverTo(serverSession);
    return new Sides(appSession, serverSession, List.of(links));
  }

  /** Two paired sides, both open, that say what the test tells them to. */
  private Sides paired(Told appTold, Told serverTold) throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    Sides sides = open(app, appTold, Duration.ZERO, server, serverTold);
    appTold.opened.get(10, TimeUnit.SECONDS);
    serverTold.opened.get(10, TimeUnit.SECONDS);
    return sides;
  }

  @Test
  void anUnpairingIsAnswered() throws Exception {
    Told appTold = new Told();
    Told serverTold = new Told();
    Sides sides = paired(appTold, serverTold);
    sides.app().closeUnpaired("unpaired by investor-site");
    assertThat(sides.app().saidUnpaired()).isTrue();
    assertThat(sides.app().unpairingAnswered().get(10, TimeUnit.SECONDS)).isTrue();
    assertThat(appTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("unpaired by investor-site");
    assertThat(serverTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("unpaired by investor-site");
    assertThat(sides.server().otherSideUnpaired()).isTrue();
    // the answer is none of these: each side still says who unpaired
    assertThat(sides.server().saidUnpaired()).isFalse();
    assertThat(sides.server().unpairingAnswered().get(10, TimeUnit.SECONDS)).isFalse();
    assertThat(sides.app().otherSideUnpaired()).isFalse();
    assertThat(appTold.heard).containsExactly("opened", "closed");
    assertThat(serverTold.heard).containsExactly("opened", "closed");
  }

  /** The bye goes out into a connection whose other end is gone: nobody closes it, and nobody answers. */
  @Test
  void anUnpairingThatNobodyHearsIsNotAnswered() throws Exception {
    Told appTold = new Told();
    Sides sides = paired(appTold, new Told());
    sides.links().forEach(link -> link.gone = true);
    long began = System.nanoTime();
    sides.app().closeUnpaired("unpaired by investor-site");
    assertThat(sides.app().unpairingAnswered()).as("who unpairs does not wait").isNotDone();
    assertThat(sides.app().saidUnpaired()).as("it went out").isTrue();
    assertThatThrownBy(() -> sides.app().send(new Chunk(UUID.randomUUID(), 0, 0, ByteBuffer.allocate(1))))
        .isInstanceOf(SessionClosed.class).hasMessage("unpaired by investor-site");
    assertThat(sides.app().unpairingAnswered().get(10, TimeUnit.SECONDS)).isFalse();
    assertThat(Duration.ofNanos(System.nanoTime() - began)).as("its time, and as much again for a slow machine")
        .isLessThan(Duration.ofSeconds(4));
    assertThat(appTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("unpaired by investor-site");
  }

  /**
   * The check for a silent side ends the session too, and what it starts gets no thread: the end of the wait comes all
   * the same. Both are on one clock with one thread, so the check has been there before, however slow the machine is.
   */
  @Test
  void theWaitForTheAnswerEndsAlsoWhileAnotherEndIsUnderWay() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    Told appTold = new Told();
    Told serverTold = new Told();
    MemoryLink[] links = MemoryLink.pair();
    AtomicBoolean waitIsOver = new AtomicBoolean();
    ScheduledExecutorService clock = new ScheduledThreadPoolExecutor(1, task -> new Thread(task, "clock")) {
      @Override
      public ScheduledFuture<?> schedule(Runnable task, long delay, TimeUnit unit) {
        // the check is scheduled with a fixed delay: only the end of the wait comes by here
        return super.schedule(() -> {
          waitIsOver.set(true);
          task.run();
        }, delay, unit);
      }
    };
    Executor executor = task -> {
      if (waitIsOver.get() || !Thread.currentThread().getName().equals("clock")) {
        Thread.ofPlatform().daemon().start(task);
      }
    };
    try {
      Session appSession = Session.listening(links[1], app, appTold, SessionTest.hello("investor-site", Kind.APP, 1),
          new Timing(Duration.ofMillis(300), Duration.ofSeconds(1)), clock, RANDOM, executor);
      links[0].deliverTo(appSession);
      Session serverSession = Session.connecting(links[0], server, serverTold,
          SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM);
      links[1].deliverTo(serverSession);
      appTold.opened.get(10, TimeUnit.SECONDS);
      serverTold.opened.get(10, TimeUnit.SECONDS);

      links[0].gone = true;
      links[1].gone = true;
      appSession.closeUnpaired("unpaired by investor-site");
      assertThat(appSession.unpairingAnswered().get(20, TimeUnit.SECONDS)).isFalse();
      assertThat(appTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("unpaired by investor-site");
    } finally {
      clock.shutdownNow();
    }
  }

  /** What was on its way when this side unpaired is nothing to its host any more. */
  @Test
  void whatComesWhileTheAnswerIsAwaitedIsDropped() throws Exception {
    Told appTold = new Told() {
      @Override
      public void chunk(Session session, Chunk chunk) {
        heard.add("chunk");
      }
    };
    Sides sides = paired(appTold, new Told());
    sides.links().get(0).stall(Duration.ofMillis(300));
    sides.server().send(new Chunk(UUID.randomUUID(), 0, 0, ByteBuffer.allocate(10)));
    sides.app().closeUnpaired("unpaired by investor-site");
    assertThat(sides.app().unpairingAnswered().get(10, TimeUnit.SECONDS)).isTrue();
    appTold.closed.get(10, TimeUnit.SECONDS);
    assertThat(appTold.heard).containsExactly("opened", "closed");
  }

  /** A host that has no room for messages is not asked about the answer: it is no message. */
  @Test
  void theAnswerIsReadWithoutAskingTheHost() throws Exception {
    AtomicBoolean asked = new AtomicBoolean();
    AtomicBoolean full = new AtomicBoolean();
    Told appTold = new Told() {
      @Override
      public Refusal beforeRead(Session session, byte[] json) {
        asked.set(full.get());
        return full.get() ? new Refusal(Frame.Result.BUSY, "no room") : null;
      }
    };
    Sides sides = paired(appTold, new Told());
    full.set(true);
    sides.app().closeUnpaired("unpaired by investor-site");
    assertThat(sides.app().unpairingAnswered().get(10, TimeUnit.SECONDS)).isTrue();
    assertThat(asked).isFalse();
  }

  /** One send of this side is under way and another waits behind it as the other side unpairs: only the answer goes. */
  @Test
  void aSendThatWaitsAsTheOtherSideUnpairsDoesNotGoBeforeTheAnswer() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    AtomicReference<CompletableFuture<Void>> held = new AtomicReference<>();
    CountDownLatch underWay = new CountDownLatch(1);
    AtomicInteger sends = new AtomicInteger();
    MemoryLink[] links = MemoryLink.pair();
    AtomicReference<Thread> reader = new AtomicReference<>();
    Told appTold = new Told() {
      @Override
      public Refusal beforeRead(Session session, byte[] json) {
        reader.set(Thread.currentThread());
        return null;
      }
    };
    Session listening = Session.listening(new Link() {
      @Override
      public CompletableFuture<Void> send(ByteBuffer message) {
        sends.incrementAndGet();
        CompletableFuture<Void> hold = held.getAndSet(null);
        CompletableFuture<Void> sent = links[1].send(message);
        if (hold == null) {
          return sent;
        }
        underWay.countDown();
        return hold;
      }

      @Override
      public void close(String reason) {
        links[1].close(reason);
      }
    }, app, appTold, SessionTest.hello("investor-site", Kind.APP, 1), PATIENT, scheduler, RANDOM);
    links[0].deliverTo(listening);
    Told serverTold = new Told();
    Session unpairing = Session.connecting(links[0], server, serverTold,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM);
    links[1].deliverTo(unpairing);
    appTold.opened.get(10, TimeUnit.SECONDS);
    serverTold.opened.get(10, TimeUnit.SECONDS);

    CompletableFuture<Void> first = new CompletableFuture<>();
    held.set(first);
    Thread sending = Thread.ofPlatform().daemon().start(() -> listening.send(new Frame.Withdraw(UUID.randomUUID())));
    assertThat(underWay.await(10, TimeUnit.SECONDS)).isTrue();
    CompletableFuture<String> second = new CompletableFuture<>();
    Thread waiting = Thread.ofPlatform().daemon().start(() -> {
      try {
        listening.send(new Frame.Withdraw(UUID.randomUUID()));
        second.complete("sent");
      } catch (SessionClosed e) {
        second.complete(e.getMessage());
      }
    });
    awaitState(waiting, Thread.State.WAITING);
    int before = sends.get();
    unpairing.closeUnpaired("unpaired by modcron-1");
    awaitState(reader.get(), Thread.State.TIMED_WAITING);
    first.complete(null);

    assertThat(second.get(10, TimeUnit.SECONDS)).isEqualTo("unpaired by modcron-1");
    assertThat(unpairing.unpairingAnswered().get(10, TimeUnit.SECONDS)).isTrue();
    appTold.closed.get(10, TimeUnit.SECONDS);
    assertThat(sends.get() - before).as("messages after the other side unpaired: the answer").isEqualTo(1);
    sending.join(10_000);
  }

  /** The other side closes for a reason of its own in that very moment: it drops what still comes. */
  @Test
  void aSideThatIsOnlyStoppingDoesNotAnswer() throws Exception {
    Told appTold = new Told();
    Told serverTold = new Told();
    Sides sides = paired(appTold, serverTold);
    // what the server says arrives late: the app does not know yet that it stops
    sides.links().get(0).stall(Duration.ofMillis(500));
    sides.server().close("the server is stopping");
    sides.app().closeUnpaired("unpaired by investor-site");
    assertThat(sides.app().saidUnpaired()).as("it went out").isTrue();
    assertThat(sides.app().unpairingAnswered().get(10, TimeUnit.SECONDS)).isFalse();
    assertThat(serverTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the server is stopping");
    assertThat(sides.server().otherSideUnpaired()).isFalse();
  }

  /** A host that stops, or has waited long enough, closes the session: it stays said, in the words it was said in. */
  @Test
  void aCloseEndsTheWaitForTheAnswer() throws Exception {
    Told appTold = new Told();
    Sides sides = paired(appTold, new Told());
    sides.links().forEach(link -> link.gone = true);
    sides.app().closeUnpaired("unpaired by investor-site");
    sides.app().close("the app is stopping");
    assertThat(sides.app().unpairingAnswered()).isCompletedWithValue(false);
    assertThat(sides.app().saidUnpaired()).isTrue();
    assertThat(appTold.closed).isCompletedWithValue("unpaired by investor-site");
  }

  @Test
  void bothUnpairAtOnceAndBothKnowIt() throws Exception {
    Told appTold = new Told();
    Told serverTold = new Told();
    Sides sides = paired(appTold, serverTold);
    sides.links().forEach(link -> link.stall(Duration.ofMillis(300)));
    CompletableFuture<Void> other = CompletableFuture.runAsync(
        () -> sides.server().closeUnpaired("unpaired by modcron-1"), scheduler);
    sides.app().closeUnpaired("unpaired by investor-site");
    other.get(10, TimeUnit.SECONDS);
    assertThat(sides.app().unpairingAnswered().get(10, TimeUnit.SECONDS)).isTrue();
    assertThat(sides.server().unpairingAnswered().get(10, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void aSessionThatNobodyUnpairedHasNoAnswer() throws Exception {
    Sides sides = paired(new Told(), new Told());
    assertThat(sides.app().unpairingAnswered()).isNotDone();
    sides.app().close("back soon");
    assertThat(sides.app().unpairingAnswered()).isCompletedWithValue(false);
    assertThat(sides.server().unpairingAnswered().get(10, TimeUnit.SECONDS)).isFalse();
  }

  @Test
  void theGoodbyeArrivesWhileAnotherThreadSendsChunksWithoutPause() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    Told appTold = new Told();
    Told serverTold = new Told();
    // slow enough that the sender, which takes its turn again at once, leaves the goodbye few chances in its second
    Sides sides = open(app, appTold, Duration.ofMillis(300), server, serverTold);
    appTold.opened.get(10, TimeUnit.SECONDS);
    serverTold.opened.get(10, TimeUnit.SECONDS);

    CountDownLatch underWay = new CountDownLatch(2);
    CompletableFuture<String> sender = new CompletableFuture<>();
    Thread.ofPlatform().daemon().start(() -> {
      try {
        while (true) {
          sides.app().send(new Chunk(UUID.randomUUID(), 0, 0, ByteBuffer.allocate(60_000)));
          underWay.countDown();
        }
      } catch (SessionClosed e) {
        sender.complete(e.getMessage());
      }
    });
    assertThat(underWay.await(10, TimeUnit.SECONDS)).isTrue();

    sides.app().closeUnpaired("unpaired by investor-site");

    assertThat(sides.app().saidUnpaired()).as("the goodbye went out").isTrue();
    assertThat(serverTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("unpaired by investor-site");
    assertThat(sides.server().otherSideUnpaired()).isTrue();
    assertThat(sides.server().otherSideSaidBye()).isTrue();
    assertThat(sides.app().otherSideSaidBye()).isFalse();
    assertThat(sender.get(10, TimeUnit.SECONDS)).as("why the sender stopped").isEqualTo("unpaired by investor-site");
  }

  /** One send is under way and another waits behind it when this side closes: after the first comes only the goodbye. */
  @Test
  void aSendThatWaitsAsThisSideClosesDoesNotGoBeforeTheGoodbye() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    java.util.concurrent.atomic.AtomicReference<CompletableFuture<Void>> held =
        new java.util.concurrent.atomic.AtomicReference<>();
    CountDownLatch underWay = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger sends = new java.util.concurrent.atomic.AtomicInteger();
    MemoryLink[] links = MemoryLink.pair();
    Told appTold = new Told();
    Session listening = Session.listening(new Link() {
      @Override
      public CompletableFuture<Void> send(ByteBuffer message) {
        sends.incrementAndGet();
        CompletableFuture<Void> hold = held.getAndSet(null);
        CompletableFuture<Void> sent = links[1].send(message);
        if (hold == null) {
          return sent;
        }
        underWay.countDown();
        return hold;
      }

      @Override
      public void close(String reason) {
        links[1].close(reason);
      }
    }, app, appTold, SessionTest.hello("investor-site", Kind.APP, 1), PATIENT, scheduler, RANDOM);
    links[0].deliverTo(listening);
    Told serverTold = new Told();
    links[1].deliverTo(Session.connecting(links[0], server, serverTold,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM));
    appTold.opened.get(10, TimeUnit.SECONDS);
    serverTold.opened.get(10, TimeUnit.SECONDS);

    CompletableFuture<Void> first = new CompletableFuture<>();
    held.set(first);
    Thread sending = Thread.ofPlatform().daemon().start(() -> listening.send(new Frame.Withdraw(UUID.randomUUID())));
    assertThat(underWay.await(10, TimeUnit.SECONDS)).isTrue();
    CompletableFuture<String> second = new CompletableFuture<>();
    Thread waiting = Thread.ofPlatform().daemon().start(() -> {
      try {
        listening.send(new Frame.Withdraw(UUID.randomUUID()));
        second.complete("sent");
      } catch (SessionClosed e) {
        second.complete(e.getMessage());
      }
    });
    awaitState(waiting, Thread.State.WAITING);
    int before = sends.get();
    Thread closing = Thread.ofPlatform().daemon().start(() -> listening.close("the app is stopping"));
    awaitState(closing, Thread.State.TIMED_WAITING);
    first.complete(null);

    assertThat(second.get(10, TimeUnit.SECONDS)).isEqualTo("the app is stopping");
    assertThat(serverTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the app is stopping");
    assertThat(sends.get() - before).as("messages after the close began: the goodbye").isEqualTo(1);
    sending.join(10_000);
  }

  /** A connection whose messages, from when the test says so, wait before they go: one for the test, or each a moment. */
  private static final class HeldLink implements Link {
    final MemoryLink to;
    final CountDownLatch holding = new CountDownLatch(1);
    volatile Duration hold = Duration.ZERO;
    /** Holds the next message until it is opened. */
    final java.util.concurrent.atomic.AtomicReference<CountDownLatch> next =
        new java.util.concurrent.atomic.AtomicReference<>();

    HeldLink(MemoryLink to) {
      this.to = to;
    }

    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      CountDownLatch until = next.getAndSet(null);
      if (until != null || !hold.isZero()) {
        holding.countDown();
        try {
          if (until != null) {
            assertThat(until.await(10, TimeUnit.SECONDS)).isTrue();
          } else {
            Thread.sleep(hold.toMillis());
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return to.send(message);
    }

    @Override
    public void close(String reason) {
      to.close(reason);
    }
  }

  /** The reading thread's own send is refused because this side is closing: the goodbye still goes, and is heard. */
  @Test
  void aSendRefusedOnTheReadingThreadLeavesTheGoodbyeToTheThreadThatCloses() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    CompletableFuture<Thread> reading = new CompletableFuture<>();
    Told appTold = new Told() {
      @Override
      public void frame(Session session, Frame frame) {
        reading.complete(Thread.currentThread());
        session.send(new Frame.Withdraw(UUID.randomUUID()));
      }
    };
    Told serverTold = new Told();
    MemoryLink[] links = MemoryLink.pair();
    HeldLink held = new HeldLink(links[1]);
    Session listening = Session.listening(held, app, appTold, SessionTest.hello("investor-site", Kind.APP, 1), PATIENT,
        scheduler, RANDOM);
    links[0].deliverTo(listening);
    Session connecting = Session.connecting(links[0], server, serverTold,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM);
    links[1].deliverTo(connecting);
    appTold.opened.get(10, TimeUnit.SECONDS);
    serverTold.opened.get(10, TimeUnit.SECONDS);

    // one send is under way; behind it wait, in this order, the reading thread's and the close
    CountDownLatch goOn = new CountDownLatch(1);
    held.next.set(goOn);
    held.hold = Duration.ofMillis(300);
    Thread first = Thread.ofPlatform().daemon().start(() -> listening.send(new Frame.Withdraw(UUID.randomUUID())));
    assertThat(held.holding.await(10, TimeUnit.SECONDS)).isTrue();
    connecting.send(new Frame.Withdraw(UUID.randomUUID()));
    awaitState(reading.get(10, TimeUnit.SECONDS), Thread.State.WAITING);
    Thread closing = Thread.ofPlatform().daemon().start(() -> listening.close("the app is stopping"));
    awaitState(closing, Thread.State.TIMED_WAITING);
    goOn.countDown();

    assertThat(serverTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the app is stopping");
    assertThat(connecting.otherSideSaidBye()).isTrue();
    assertThat(appTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the app is stopping");
    assertThat(appTold.heard).containsExactly("opened", "closed");
    first.join(10_000);
  }

  /** Closed on another thread after the other side's hello has come, and before this side has opened. */
  @Test
  void aSessionThatIsClosingDoesNotOpen() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    MemoryLink[] links = MemoryLink.pair();
    HeldLink held = new HeldLink(links[0]);
    CompletableFuture<Session> itself = new CompletableFuture<>();
    Pairing closingAsItPairs = new Pairing() {
      @Override
      public com.modcron.bridge.protocol.noise.X25519KeyPair ownKeys() {
        return server.ownKeys();
      }

      @Override
      public Verdict check(byte[] otherStaticKey) {
        return server.check(otherStaticKey);
      }

      @Override
      public String acceptToken(byte[] otherStaticKey, Hello otherHello) {
        return server.acceptToken(otherStaticKey, otherHello);
      }

      @Override
      public String refuseUnknown(byte[] otherStaticKey, Hello otherHello) {
        return server.refuseUnknown(otherStaticKey, otherHello);
      }

      @Override
      public void paired(byte[] otherStaticKey, Hello otherHello) {
        server.paired(otherStaticKey, otherHello);
        held.hold = Duration.ofMillis(300);
        Thread.ofPlatform().daemon().start(() -> itself.join().close("the server is stopping"));
        try {
          // the goodbye is on its way, and held: the session is closing and not closed
          assertThat(held.holding.await(10, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    };
    Told appTold = new Told();
    Told serverTold = new Told();
    links[0].deliverTo(Session.listening(links[1], app, appTold, SessionTest.hello("investor-site", Kind.APP, 1),
        PATIENT, scheduler, RANDOM));
    Session connecting = Session.connecting(held, closingAsItPairs, serverTold,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM);
    itself.complete(connecting);
    links[1].deliverTo(connecting);

    assertThat(serverTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the server is stopping");
    assertThat(appTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the server is stopping");
    assertThat(serverTold.heard).containsExactly("closed");
  }

  private static void awaitState(Thread thread, Thread.State state) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (thread.getState() != state && System.nanoTime() < end) {
      Thread.sleep(1);
    }
    assertThat(thread.getState()).isEqualTo(state);
  }

  /** The other side closes as soon as it has the goodbye, before this side has: this side's own reason is told. */
  @Test
  void theReasonOfTheSideThatClosesIsToldAlsoWhenTheOtherSideIsQuickerToClose() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    CompletableFuture<Session> appSession = new CompletableFuture<>();
    java.util.concurrent.atomic.AtomicBoolean closing = new java.util.concurrent.atomic.AtomicBoolean();
    MemoryLink[] links = MemoryLink.pair();
    Told appTold = new Told();
    Session listening = Session.listening(new Link() {
      @Override
      public CompletableFuture<Void> send(ByteBuffer message) {
        CompletableFuture<Void> sent = links[1].send(message);
        if (closing.get()) {
          appSession.join().linkClosed("closed by the other side");
        }
        return sent;
      }

      @Override
      public void close(String reason) {
        links[1].close(reason);
      }
    }, app, appTold, SessionTest.hello("investor-site", Kind.APP, 1), PATIENT, scheduler, RANDOM);
    appSession.complete(listening);
    links[0].deliverTo(listening);
    links[1].deliverTo(Session.connecting(links[0], server, new Told(),
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM));
    appTold.opened.get(10, TimeUnit.SECONDS);
    closing.set(true);
    listening.close("the app is stopping");
    assertThat(appTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the app is stopping");
    assertThat(appTold.heard).containsExactly("opened", "closed");
  }

  /** The session ends just as a send goes to the link, and the link leaves that send unanswered: it ends too. */
  @Test
  void aSendThatTheLinkLeavesUnansweredEndsWithTheSession() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    CompletableFuture<Session> appSession = new CompletableFuture<>();
    java.util.concurrent.atomic.AtomicBoolean ending = new java.util.concurrent.atomic.AtomicBoolean();
    MemoryLink[] links = MemoryLink.pair();
    Told appTold = new Told();
    Session listening = Session.listening(new Link() {
      @Override
      public CompletableFuture<Void> send(ByteBuffer message) {
        if (ending.get()) {
          appSession.join().linkClosed("gone");
          return new CompletableFuture<>();
        }
        return links[1].send(message);
      }

      @Override
      public void close(String reason) {
        links[1].close(reason);
      }
    }, app, appTold, SessionTest.hello("investor-site", Kind.APP, 1), PATIENT, scheduler, RANDOM);
    appSession.complete(listening);
    links[0].deliverTo(listening);
    links[1].deliverTo(Session.connecting(links[0], server, new Told(),
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM));
    appTold.opened.get(10, TimeUnit.SECONDS);
    ending.set(true);
    CompletableFuture<Void> sending = CompletableFuture.runAsync(
        () -> listening.send(new Frame.Withdraw(UUID.randomUUID())));
    assertThatThrownBy(() -> sending.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(SessionClosed.class)
        .hasRootCauseMessage("the connection closed: gone");
  }

  @Test
  void aLostConnectionIsNotTakenForAGoodbye() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    Told appTold = new Told();
    Told serverTold = new Told();
    Sides sides = open(app, appTold, Duration.ZERO, server, serverTold);
    appTold.opened.get(10, TimeUnit.SECONDS);
    serverTold.opened.get(10, TimeUnit.SECONDS);
    sides.links().get(1).close("cut");
    serverTold.closed.get(10, TimeUnit.SECONDS);
    assertThat(sides.server().otherSideSaidBye()).isFalse();
  }

  /** The same pairing, for sessions that carry bytes. */
  private static Pairing bytes(MemoryPairing pairing) {
    return new PurposeTest.Of(ByteStreamTest.BYTES, pairing);
  }

  /** Closed on another thread while the listener is still being told that the session opened. */
  @Test
  void aListenerHearsThatItClosedOnlyAfterItHasHeardThatItOpened() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    CountDownLatch closeReturned = new CountDownLatch(1);
    Told appTold = new Told() {
      @Override
      public void opened(Session session, Hello other) {
        Thread closing = Thread.ofPlatform().start(() -> {
          session.close("stopping");
          closeReturned.countDown();
        });
        try {
          closing.join(10_000);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        super.opened(session, other);
      }
    };
    Sides sides = open(bytes(app), appTold, Duration.ZERO, bytes(server), new Told());
    assertThat(appTold.closed.get(20, TimeUnit.SECONDS)).isEqualTo("stopping");
    assertThat(closeReturned.await(0, TimeUnit.SECONDS)).as("the close did not wait for the listener").isTrue();
    assertThat(appTold.heard).containsExactly("opened", "closed");
    assertThat(sides.app().isClosed()).isTrue();
  }

  /** A side of a bridge is told at once, also while it is still busy with the opening: it is made for that. */
  @Test
  void aBridgesListenerHearsOfTheClosingWhileItIsToldOfTheOpening() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    List<Boolean> closedMeanwhile = new CopyOnWriteArrayList<>();
    Told appTold = new Told() {
      @Override
      public void opened(Session session, Hello other) {
        super.opened(session, other);
        Thread.ofPlatform().start(() -> session.close("stopping"));
        try {
          closed.get(10, TimeUnit.SECONDS);
          closedMeanwhile.add(true);
        } catch (Exception e) {
          closedMeanwhile.add(false);
        }
      }
    };
    open(app, appTold, Duration.ZERO, server, new Told());
    assertThat(appTold.closed.get(20, TimeUnit.SECONDS)).isEqualTo("stopping");
    awaitSize(closedMeanwhile, 1);
    assertThat(closedMeanwhile).containsExactly(true);
    assertThat(appTold.heard).containsExactly("opened", "closed");
  }

  private static void awaitSize(List<?> list, int size) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (list.size() < size && System.nanoTime() < end) {
      Thread.sleep(5);
    }
    assertThat(list).hasSize(size);
  }

  /** As a side does that finds, when told of a new session, that it does not want it. */
  @Test
  void aListenerThatClosesWhileItIsToldOfTheOpeningHearsOfTheClosingAtOnceAndOneTime() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    List<Boolean> closedWithinTheCall = new CopyOnWriteArrayList<>();
    Told appTold = new Told() {
      @Override
      public void opened(Session session, Hello other) {
        super.opened(session, other);
        session.close("not wanted");
        closedWithinTheCall.add(closed.isDone());
      }
    };
    Told serverTold = new Told();
    open(bytes(app), appTold, Duration.ZERO, bytes(server), serverTold);
    assertThat(serverTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("not wanted");
    assertThat(appTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("not wanted");
    awaitSize(closedWithinTheCall, 1); // the listener is told of the closing before its own call is back
    assertThat(closedWithinTheCall).containsExactly(true);
    assertThat(appTold.heard).containsExactly("opened", "closed");
  }

  @Test
  void aWrongTokenIsARefusedKeyAndTheCodeStaysOpenForTheRightOne() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    PairingCode code = app.make(null);
    MemoryPairing stranger = new MemoryPairing("modcron-9");
    stranger.paste(new PairingCode(code.address(), "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", code.fingerprint(),
        code.name(), code.expires()));
    Told appTold = new Told();
    Told strangerTold = new Told();
    Sides refused = open(app, appTold, Duration.ZERO, stranger, strangerTold);
    assertThat(strangerTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo(PairingWords.notIssuedHere("investor-site"));
    appTold.closed.get(10, TimeUnit.SECONDS);
    assertThat(refused.app().refusedOtherKey()).isTrue();

    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(code);
    Told paired = new Told();
    Sides right = open(app, paired, Duration.ZERO, server, new Told());
    paired.opened.get(10, TimeUnit.SECONDS);
    assertThat(right.app().refusedOtherKey()).isFalse();
    right.app().close("done");
  }

  @Test
  void anAcceptorClosesASessionStillInItsHandshakeAndTakesNoMore() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    List<Told> told = new CopyOnWriteArrayList<>();
    Acceptor acceptor = new Acceptor(link -> {
      Told one = new Told();
      told.add(one);
      return Session.listening(link, app, one, SessionTest.hello("investor-site", Kind.APP, 1), PATIENT, scheduler,
          RANDOM);
    });
    MemoryLink[] first = MemoryLink.pair();
    first[0].deliverTo(acceptor.accept(first[1]));
    Told serverTold = new Told();
    first[1].deliverTo(Session.connecting(first[0], server, serverTold,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM));
    told.getFirst().opened.get(10, TimeUnit.SECONDS);
    serverTold.opened.get(10, TimeUnit.SECONDS);
    // the second says nothing: its handshake does not end
    List<String> silentClosed = new CopyOnWriteArrayList<>();
    Session silent = acceptor.accept(recording(silentClosed));
    assertThat(acceptor.size()).isEqualTo(2);

    acceptor.close("this side is stopping");

    assertThat(silent.isClosed()).isTrue();
    assertThat(silentClosed).containsExactly("this side is stopping");
    assertThat(told.get(1).heard).containsExactly("closed");
    assertThat(serverTold.closed.get(10, TimeUnit.SECONDS)).isEqualTo("this side is stopping");
    told.getFirst().closed.get(10, TimeUnit.SECONDS);
    assertThat(acceptor.size()).isZero();

    List<String> lateClosed = new CopyOnWriteArrayList<>();
    assertThat(acceptor.accept(recording(lateClosed))).isNull();
    assertThat(lateClosed).hasSize(1);
    assertThat(told).hasSize(2);
  }

  @Test
  void anAcceptorLetsGoOfASessionThatEnds() {
    MemoryPairing app = new MemoryPairing("investor-site");
    try (Acceptor acceptor = new Acceptor(link -> Session.listening(link, app, new Told(),
        SessionTest.hello("investor-site", Kind.APP, 1), PATIENT, scheduler, RANDOM))) {
      Session session = acceptor.accept(recording(new CopyOnWriteArrayList<>()));
      assertThat(acceptor.size()).isEqualTo(1);
      session.linkClosed("gone");
      assertThat(acceptor.size()).isZero();
    }
  }

  private static Link recording(List<String> closes) {
    return new Link() {
      @Override
      public CompletableFuture<Void> send(ByteBuffer message) {
        return CompletableFuture.completedFuture(null);
      }

      @Override
      public void close(String reason) {
        closes.add(reason);
      }
    };
  }
}
