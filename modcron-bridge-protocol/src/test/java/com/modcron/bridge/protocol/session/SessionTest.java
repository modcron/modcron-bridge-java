package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.Frame.Withdraw;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.pairing.PairingWords;
import java.net.URI;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class SessionTest {
  private static final SecureRandom RANDOM = new SecureRandom();
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final Timing timing = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));

  /**
   * The first handshake of a Java process loads the cryptography, which on a busy machine takes longer than the 800 ms
   * the tests give a handshake: it is done here once, with time enough, and not in whichever test runs first.
   */
  @BeforeAll
  static void loadTheCryptography() throws Exception {
    SessionTest warmUp = new SessionTest();
    try {
      MemoryPairing app = new MemoryPairing("investor-site");
      MemoryPairing server = new MemoryPairing("modcron-1");
      server.paste(app.make(null));
      Pair pair = warmUp.connect(server, hello("modcron-1", Kind.SERVER, 1), app,
          hello("investor-site", Kind.APP, 1), new Timing(Duration.ofSeconds(20), Duration.ofSeconds(60)));
      pair.listeningSide().opened.get(60, TimeUnit.SECONDS);
      pair.connectingSide().opened.get(60, TimeUnit.SECONDS);
      pair.connecting().close("done");
    } finally {
      warmUp.stop();
    }
  }

  @AfterEach
  void stop() {
    scheduler.shutdownNow();
  }

  static Hello hello(String name, Kind kind, int protocol) {
    return new Hello(protocol, kind, name + "-id", name, "test/1", 1L << 20, 1L << 16, null);
  }

  /** Records what a session tells its side. */
  static final class Recorder implements SessionListener {
    final CompletableFuture<Hello> opened = new CompletableFuture<>();
    final CompletableFuture<String> closed = new CompletableFuture<>();
    final List<Object> received = new CopyOnWriteArrayList<>();
    volatile RuntimeException failOnFrame;

    @Override
    public void opened(Session session, Hello other) {
      opened.complete(other);
    }

    @Override
    public void frame(Session session, Frame frame) {
      if (failOnFrame != null) {
        throw failOnFrame;
      }
      received.add(frame);
    }

    @Override
    public void chunk(Session session, Chunk chunk) {
      received.add(chunk);
    }

    @Override
    public void closed(Session session, String reason) {
      closed.complete(reason);
    }
  }

  record Pair(Session connecting, Recorder connectingSide, Session listening, Recorder listeningSide,
      List<MemoryLink> links) {}

  Pair connect(MemoryPairing connecting, Hello connectingHello, MemoryPairing listening, Hello listeningHello) {
    return connect(connecting, connectingHello, listening, listeningHello, timing);
  }

  private Pair connect(MemoryPairing connecting, Hello connectingHello, MemoryPairing listening, Hello listeningHello,
      Timing timing) {
    MemoryLink[] links = MemoryLink.pair();
    Recorder c = new Recorder();
    Recorder l = new Recorder();
    Session listeningSession = Session.listening(links[1], listening, l, listeningHello, timing, scheduler, RANDOM);
    links[0].deliverTo(listeningSession);
    // the connecting session sends its first message as it starts: the far end must be known first
    MemoryLink back = links[1];
    Session connectingSession = Session.connecting(links[0], connecting, new SessionListener() {
      @Override
      public void opened(Session session, Hello other) {
        c.opened(session, other);
      }

      @Override
      public void frame(Session session, Frame frame) {
        c.frame(session, frame);
      }

      @Override
      public void chunk(Session session, Chunk chunk) {
        c.chunk(session, chunk);
      }

      @Override
      public void closed(Session session, String reason) {
        c.closed(session, reason);
      }
    }, connectingHello, timing, scheduler, RANDOM);
    back.deliverTo(connectingSession);
    return new Pair(connectingSession, c, listeningSession, l, List.of(links));
  }

  @Test
  void aCodeMadeByTheListeningSidePairsAndLaterConnectionsUseThePinnedKeys() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(URI.create("ws://localhost/modcron-bridge")));

    Pair first = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    assertThat(first.connectingSide().opened.get(5, TimeUnit.SECONDS).name()).isEqualTo("investor-site");
    assertThat(first.listeningSide().opened.get(5, TimeUnit.SECONDS).name()).isEqualTo("modcron-1");
    assertThat(app.isPaired()).isTrue();
    assertThat(server.isPaired()).isTrue();

    UUID id = UUID.randomUUID();
    first.connecting().send(new Withdraw(id));
    first.connecting().send(new Chunk(id, 0, 0, ByteBuffer.wrap(new byte[] {7})));
    awaitSize(first.listeningSide().received, 2);
    assertThat(first.listeningSide().received.getFirst()).isEqualTo(new Withdraw(id));
    first.connecting().close("done");
    assertThat(first.listeningSide().closed.get(5, TimeUnit.SECONDS)).isEqualTo("done");

    Pair later = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    assertThat(later.connectingSide().opened.get(5, TimeUnit.SECONDS).name()).isEqualTo("investor-site");
    assertThat(later.listeningSide().opened.get(5, TimeUnit.SECONDS).token()).isNull();
  }

  /** A side that does not look at frames before they are read (the default) reads a JSON frame of about 200 KB. */
  @Test
  void aSideWithTheDefaultListenerReadsALargeJsonFrame() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(URI.create("ws://localhost/modcron-bridge")));
    Pair pair = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    pair.listeningSide().opened.get(5, TimeUnit.SECONDS);
    Frame.Msg big = new Frame.Msg(UUID.randomUUID(), "signup", false, null,
        tools.jackson.databind.node.JsonNodeFactory.instance.stringNode("x".repeat(200_000)), null, null, null, null,
        List.of());
    pair.connecting().send(big);
    awaitSize(pair.listeningSide().received, 1);
    assertThat(pair.listeningSide().received).containsExactly(big);
    assertThat(pair.listening().isClosed()).isFalse();
  }

  @Test
  void aFailureOnThisSideClosesTheSessionInWordsAtOnce() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(URI.create("ws://localhost/modcron-bridge")));
    Pair pair = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    pair.listeningSide().opened.get(5, TimeUnit.SECONDS);
    pair.listeningSide().failOnFrame = new IllegalStateException("the disk is full");
    pair.connecting().send(new Withdraw(UUID.randomUUID()));
    // well within the liveness timeout (800 ms here): closed by the failure, not by silence
    assertThat(pair.listeningSide().closed.get(500, TimeUnit.MILLISECONDS))
        .contains("this side failed").contains("the disk is full");
    assertThat(pair.connectingSide().closed.get(500, TimeUnit.MILLISECONDS)).contains("this side failed");
  }

  @Test
  void aCodeMadeByTheConnectingSidePairsToo() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    app.paste(server.make(null));
    Pair first = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    assertThat(first.connectingSide().opened.get(5, TimeUnit.SECONDS).token()).isNotNull();
    assertThat(first.listeningSide().opened.get(5, TimeUnit.SECONDS).token()).isNull();
    assertThat(app.isPaired()).isTrue();
    assertThat(server.isPaired()).isTrue();
  }

  @Test
  void aCodeIsUsedOnce() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    var code = app.make(null);
    server.paste(code);
    connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1))
        .listeningSide().opened.get(5, TimeUnit.SECONDS);
    MemoryPairing intruder = new MemoryPairing("intruder");
    intruder.paste(code);
    Pair again = connect(intruder, hello("intruder", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    assertThat(again.connectingSide().closed.get(5, TimeUnit.SECONDS))
        .isEqualTo(PairingWords.usedOrExpired("investor-site"));
    assertThat(app.isPaired()).isTrue();
  }

  @Test
  void aStrangersTokenIsNotSaidToBeUsed() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    var code = app.make(null);
    server.paste(code);
    connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1))
        .listeningSide().opened.get(5, TimeUnit.SECONDS);
    MemoryPairing stranger = new MemoryPairing("stranger");
    stranger.paste(new PairingCode(code.address(), "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", code.fingerprint(),
        code.name(), code.expires()));
    Pair pair = connect(stranger, hello("stranger", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    assertThat(pair.connectingSide().closed.get(5, TimeUnit.SECONDS))
        .isEqualTo(PairingWords.notIssuedHere("investor-site"));
    assertThat(app.isPaired()).isTrue();
    // refused after waiting for its hello: counted as a refused key, as one refused at once
    assertThat(pair.listening().refusedOtherKey()).isTrue();
  }

  @Test
  void aSpentCodeIsForgottenAfterADay() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    var code = app.make(null);
    server.paste(code);
    connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1))
        .listeningSide().opened.get(5, TimeUnit.SECONDS);
    app.now = app.now.plus(java.time.Duration.ofHours(25));
    MemoryPairing again = new MemoryPairing("modcron-2");
    again.paste(code);
    Pair pair = connect(again, hello("modcron-2", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    assertThat(pair.connectingSide().closed.get(5, TimeUnit.SECONDS))
        .isEqualTo(PairingWords.NOT_PAIRED);
  }

  @Test
  void anUnknownKeyThatSaysNothingIsRefusedAfterAShortWait() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1))
        .listeningSide().opened.get(5, TimeUnit.SECONDS);
    MemoryPairing silent = new MemoryPairing("silent");
    silent.make(null);
    Pair pair = connect(silent, hello("silent", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    assertThat(pair.connectingSide().closed.get(5, TimeUnit.SECONDS)).isEqualTo(PairingWords.NOT_PAIRED);
    assertThat(pair.listening().refusedOtherKey()).isTrue();
  }

  @Test
  void anExpiredCodeIsRefusedInWords() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    app.now = app.now.plusSeconds(601);
    Pair pair = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    assertThat(pair.connectingSide().closed.get(5, TimeUnit.SECONDS))
        .isEqualTo(PairingWords.usedOrExpired("investor-site"));
    assertThat(app.isPaired()).isFalse();
  }

  @Test
  void anUnpairedKeyIsRefusedInWords() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    Pair first = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    first.listeningSide().opened.get(5, TimeUnit.SECONDS);
    // it opens last: until then it still holds its pairing code, and would be told that the code was already used
    first.connectingSide().opened.get(5, TimeUnit.SECONDS);
    app.unpair();
    Pair pair = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    assertThat(pair.connectingSide().closed.get(5, TimeUnit.SECONDS))
        .isEqualTo(PairingWords.notPaired("modcron-1"));
    assertThat(pair.listeningSide().opened).isNotDone();
    assertThat(pair.listening().refusedOtherKey()).isTrue();
    assertThat(pair.connecting().refusedOtherKey()).isFalse();
    assertThat(pair.connecting().otherSideUnpaired()).isFalse();
  }

  /** The answer to the first handshake message may come before the link knows the connecting session. */
  @Test
  void anAnswerThatComesBeforeTheConnectingSessionIsKnownIsDelivered() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    MemoryLink[] links = MemoryLink.pair();
    CompletableFuture<Void> answered = new CompletableFuture<>();
    links[1].tap = message -> answered.complete(null);
    Recorder connectingSide = new Recorder();
    Recorder listeningSide = new Recorder();
    links[0].deliverTo(Session.listening(links[1], app, listeningSide, hello("investor-site", Kind.APP, 1), timing,
        scheduler, RANDOM));
    Session connecting = Session.connecting(links[0], server, connectingSide, hello("modcron-1", Kind.SERVER, 1),
        timing, scheduler, RANDOM);
    answered.get(5, TimeUnit.SECONDS);
    // time for a link that does not wait to drop the answer; well under the 800 ms the handshake may take
    Thread.sleep(100);
    links[1].deliverTo(connecting);
    assertThat(connectingSide.opened.get(5, TimeUnit.SECONDS).name()).isEqualTo("investor-site");
    assertThat(listeningSide.opened.get(5, TimeUnit.SECONDS).name()).isEqualTo("modcron-1");
  }

  @Test
  void aSideThatUnpairsOverAnOpenSessionSaysSoAndAPlainByeDoesNot() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    Pair first = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    first.listeningSide().opened.get(5, TimeUnit.SECONDS);
    first.connectingSide().opened.get(5, TimeUnit.SECONDS);
    first.connecting().closeUnpaired("unpaired by modcron-1");
    assertThat(first.listeningSide().closed.get(5, TimeUnit.SECONDS)).isEqualTo("unpaired by modcron-1");
    assertThat(first.listening().otherSideUnpaired()).isTrue();
    assertThat(first.listening().refusedOtherKey()).isFalse();
    assertThat(first.connecting().otherSideUnpaired()).isFalse();
    assertThat(first.connecting().saidUnpaired()).isTrue();

    Pair second = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    second.listeningSide().opened.get(5, TimeUnit.SECONDS);
    second.connectingSide().opened.get(5, TimeUnit.SECONDS);
    second.connecting().close("the server is stopping");
    assertThat(second.listeningSide().closed.get(5, TimeUnit.SECONDS)).isEqualTo("the server is stopping");
    assertThat(second.listening().otherSideUnpaired()).isFalse();
    assertThat(second.connecting().saidUnpaired()).isFalse();
  }

  /**
   * The other side has stopped reading and every buffer is full: the unpair is not held up for as long as a silent
   * link is kept (30 s here). The bye is left out, the log says so, and the other side learns it at its next connect.
   */
  @Test
  void anUnpairOnALinkThatTakesNothingEndsSoonAndSaysThatItWasNotTold() throws Exception {
    Timing patient = new Timing(Duration.ofSeconds(10), Duration.ofSeconds(30));
    for (boolean anotherThreadIsSending : new boolean[] {false, true}) {
      MemoryPairing app = new MemoryPairing("investor-site");
      MemoryPairing server = new MemoryPairing("modcron-1");
      server.paste(app.make(null));
      Pair pair = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1),
          patient);
      pair.listeningSide().opened.get(5, TimeUnit.SECONDS);
      pair.connectingSide().opened.get(5, TimeUnit.SECONDS);
      CompletableFuture<Void> sending = new CompletableFuture<>();
      pair.links().get(1).onStuckSend = () -> sending.complete(null);
      pair.links().get(1).stuck = true;
      if (anotherThreadIsSending) {
        var unused = Thread.ofVirtual().start(() -> {
          try {
            pair.listening().send(new Withdraw(UUID.randomUUID()));
          } catch (SessionClosed e) {
            // as it should: the link took nothing until the session closed
          }
        });
        sending.get(5, TimeUnit.SECONDS);
      }
      List<String> logged = new CopyOnWriteArrayList<>();
      Handler handler = new Handler() {
        @Override
        public void publish(LogRecord record) {
          logged.add(record.getLevel() + " " + record.getMessage());
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
      };
      Logger log = Logger.getLogger(Session.class.getName());
      log.addHandler(handler);
      long start = System.nanoTime();
      try {
        pair.listening().closeUnpaired("unpaired by investor-site");
      } finally {
        log.removeHandler(handler);
      }
      assertThat(Duration.ofNanos(System.nanoTime() - start)).as("the close, another thread sending: %s",
          anotherThreadIsSending).isLessThan(Duration.ofSeconds(8));
      assertThat(pair.listening().saidUnpaired()).isFalse();
      assertThat(pair.listeningSide().closed.get(5, TimeUnit.SECONDS)).isEqualTo("unpaired by investor-site");
      assertThat(logged).containsExactly("WARNING bridge: closed without telling the other side why, because the "
          + "connection accepted nothing more for 1 second: unpaired by investor-site (the other side learns that it "
          + "was unpaired when its next connection is refused)");
      pair.connectingSide().closed.get(5, TimeUnit.SECONDS);
      assertThat(pair.connecting().otherSideUnpaired()).isFalse();

      app.unpair();
      Pair next = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
      assertThat(next.connectingSide().closed.get(5, TimeUnit.SECONDS)).isEqualTo(PairingWords.notPaired("modcron-1"));
    }
  }

  @Test
  void aVersionMismatchIsRefusedInWordsBothWays() throws Exception {
    for (boolean newerConnects : new boolean[] {true, false}) {
      MemoryPairing app = new MemoryPairing("investor-site");
      MemoryPairing server = new MemoryPairing("modcron-1");
      server.paste(app.make(null));
      Pair pair = connect(server, hello("modcron-1", Kind.SERVER, newerConnects ? 2 : 1), app,
          hello("investor-site", Kind.APP, newerConnects ? 1 : 2));
      String expected = newerConnects
          ? "modcron-1 speaks bridge protocol 2; investor-site speaks 1: update investor-site"
          : "investor-site speaks bridge protocol 2; modcron-1 speaks 1: update modcron-1";
      Recorder older = newerConnects ? pair.listeningSide() : pair.connectingSide();
      Recorder newer = newerConnects ? pair.connectingSide() : pair.listeningSide();
      assertThat(newer.closed.get(5, TimeUnit.SECONDS)).isEqualTo(expected);
      assertThat(older.closed.get(5, TimeUnit.SECONDS)).isEqualTo(expected);
      assertThat(older.opened).isNotDone();
    }
  }

  @Test
  void pingsKeepAQuietSessionAliveAndSilenceEndsIt() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    Pair pair = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    pair.listeningSide().opened.get(5, TimeUnit.SECONDS);
    Thread.sleep(2_000);
    assertThat(pair.connecting().isOpen()).isTrue();
    assertThat(pair.listening().isOpen()).isTrue();
    pair.links().get(0).muted = true;
    pair.links().get(1).muted = true;
    assertThat(pair.connectingSide().closed.get(5, TimeUnit.SECONDS))
        .contains("the other side is gone: nothing heard for 800 ms");
    assertThat(pair.listeningSide().closed.get(5, TimeUnit.SECONDS))
        .contains("the other side is gone: nothing heard for 800 ms");
  }

  @Test
  void aSilentOtherSideIsNoticedInTimeWhileThePingToItWaits() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    Pair pair = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1),
        new Timing(Duration.ofSeconds(2), Duration.ofSeconds(4)));
    pair.listeningSide().opened.get(5, TimeUnit.SECONDS);
    pair.connectingSide().opened.get(5, TimeUnit.SECONDS);
    // the other machine is gone, and the connection takes nothing more: the ping after 2 s of quiet waits 4 s
    pair.links().get(0).gone = true;
    pair.links().get(1).stuck = true;
    assertThat(pair.listeningSide().closed.get(15, TimeUnit.SECONDS))
        .isEqualTo("the other side is gone: nothing heard for 4 s");
  }

  @Test
  void aPingIsAnsweredWithoutHoldingUpTheReader() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(null));
    Pair pair = connect(server, hello("modcron-1", Kind.SERVER, 1), app, hello("investor-site", Kind.APP, 1));
    pair.listeningSide().opened.get(5, TimeUnit.SECONDS);
    pair.connectingSide().opened.get(5, TimeUnit.SECONDS);
    // the listening side can no longer write: its pong waits; its reading must not
    pair.links().get(1).stuck = true;
    UUID id = UUID.randomUUID();
    pair.connecting().send(new Frame.Ping(java.time.Instant.now()));
    pair.connecting().send(new Withdraw(id));
    awaitSize(pair.listeningSide().received, 1, 300);
    assertThat(pair.listeningSide().received).contains(new Withdraw(id));
  }

  private static void awaitSize(List<?> list, int size) throws InterruptedException {
    awaitSize(list, size, 5_000);
  }

  private static void awaitSize(List<?> list, int size, long millis) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    while (list.size() < size && System.nanoTime() < end) {
      Thread.sleep(10);
    }
    assertThat(list).hasSizeGreaterThanOrEqualTo(size);
  }
}
