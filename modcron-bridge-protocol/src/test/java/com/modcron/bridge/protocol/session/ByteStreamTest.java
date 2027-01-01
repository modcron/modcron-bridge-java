package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.Purpose;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** A session whose purpose carries bytes: one stream each way, held back by its reader and not ended by it. */
class ByteStreamTest {
  static final Purpose BYTES = new Purpose("tsb1:", "test-bytes", Purpose.Carries.BYTES,
      Purpose.CodeTime.MAKER,
      new Purpose.Words("test code", "Test Bytes code", "joined", "join again", "test protocol"));
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final Timing PATIENT = new Timing(Duration.ofSeconds(10), Duration.ofSeconds(30));
  /** Silence ends a session after 1.5 s; a reader is held for {@link #HELD}. */
  private static final Timing SHORT = new Timing(Duration.ofMillis(300), Duration.ofMillis(1_500));
  private static final Duration HELD = Duration.ofSeconds(4);
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);

  @AfterEach
  void stop() {
    scheduler.shutdownNow();
  }

  /** Two sides that hold each other's keys. */
  record Keys(X25519KeyPair ownKeys, X25519KeyPair other, Purpose purpose) implements Pairing {
    @Override
    public Verdict check(byte[] otherStaticKey) {
      return MessageDigest.isEqual(other.publicKey(), otherStaticKey) ? new Verdict.Pinned()
          : new Verdict.Refuse("not this key");
    }

    @Override
    public String acceptToken(byte[] otherStaticKey, Hello otherHello) {
      throw new AssertionError("no codes here");
    }

    @Override
    public String refuseUnknown(byte[] otherStaticKey, Hello otherHello) {
      throw new AssertionError("no codes here");
    }

    @Override
    public void paired(byte[] otherStaticKey, Hello otherHello) {
      throw new AssertionError("no codes here");
    }
  }

  /** Keeps the bytes that come, and can be held while it takes some. */
  private static class Taker implements SessionListener {
    final CompletableFuture<Void> opened = new CompletableFuture<>();
    final CompletableFuture<Void> ended = new CompletableFuture<>();
    final CompletableFuture<String> closed = new CompletableFuture<>();
    final CountDownLatch holding = new CountDownLatch(1);
    final CountDownLatch letGo = new CountDownLatch(1);
    final ByteArrayOutputStream taken = new ByteArrayOutputStream();
    volatile boolean hold;

    @Override
    public void opened(Session session, Hello other) {
      opened.complete(null);
    }

    @Override
    public void bytes(Session session, ByteBuffer data) {
      if (hold) {
        hold = false;
        holding.countDown();
        try {
          assertThat(letGo.await(30, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      byte[] some = new byte[data.remaining()];
      data.get(some);
      synchronized (taken) {
        taken.write(some, 0, some.length);
      }
    }

    @Override
    public void end(Session session) {
      ended.complete(null);
    }

    @Override
    public void frame(Session session, Frame frame) {
      throw new AssertionError("no messages in a stream of bytes");
    }

    @Override
    public void chunk(Session session, Chunk chunk) {
      throw new AssertionError("no chunks in a stream of bytes");
    }

    @Override
    public void closed(Session session, String reason) {
      closed.complete(reason);
    }

    byte[] all() {
      synchronized (taken) {
        return taken.toByteArray();
      }
    }
  }

  private record Pipe(Session a, Taker atA, Session b, Taker atB, MemoryLink fromA, MemoryLink fromB) {}

  private Pipe open(Purpose purpose, Timing timing) throws Exception {
    X25519KeyPair keysA = X25519KeyPair.generate(RANDOM);
    X25519KeyPair keysB = X25519KeyPair.generate(RANDOM);
    MemoryLink[] links = MemoryLink.pair();
    links[0].room = 4;
    links[1].room = 4;
    Taker atA = new Taker();
    Taker atB = new Taker();
    Session b = Session.listening(links[1], new Keys(keysB, keysA, purpose), atB,
        SessionTest.hello("modcron-2", Kind.SERVER, 1), timing, scheduler, RANDOM);
    links[0].deliverTo(b);
    Session a = Session.connecting(links[0], new Keys(keysA, keysB, purpose), atA,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), timing, scheduler, RANDOM);
    links[1].deliverTo(a);
    atA.opened.get(20, TimeUnit.SECONDS);
    atB.opened.get(20, TimeUnit.SECONDS);
    return new Pipe(a, atA, b, atB, links[0], links[1]);
  }

  private static byte[] some(int length, int seed) {
    byte[] bytes = new byte[length];
    new Random(seed).nextBytes(bytes);
    return bytes;
  }

  private static String sha256(byte[] bytes) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
  }

  /** Sends all of it in pieces of uneven lengths, then the end. */
  private static CompletableFuture<Void> sending(Session session, byte[] all, int seed) {
    CompletableFuture<Void> done = new CompletableFuture<>();
    Thread.ofPlatform().daemon().start(() -> {
      try {
        Random lengths = new Random(seed);
        int at = 0;
        while (at < all.length) {
          int length = Math.min(all.length - at, 1 + lengths.nextInt(200_000));
          session.sendBytes(ByteBuffer.wrap(all, at, length));
          at += length;
        }
        session.sendEnd();
        done.complete(null);
      } catch (RuntimeException | Error e) {
        done.completeExceptionally(e);
      }
    });
    return done;
  }

  @Test
  void bytesArriveInOrderBothWaysAndEachDirectionEndsByItself() throws Exception {
    Pipe pipe = open(BYTES, PATIENT);
    byte[] there = some(5_000_000, 1);
    byte[] back = some(3_000_000, 2);
    CompletableFuture<Void> sent = sending(pipe.a(), there, 3);
    sent.get(60, TimeUnit.SECONDS);
    pipe.atB().ended.get(60, TimeUnit.SECONDS);
    assertThat(sha256(pipe.atB().all())).isEqualTo(sha256(there));
    // the one direction has ended; the other has not begun
    assertThat(pipe.a().isOpen()).isTrue();
    assertThatThrownBy(() -> pipe.a().sendBytes(ByteBuffer.wrap(new byte[1]))).isInstanceOf(IllegalStateException.class)
        .hasMessage("this side has sent its last bytes");
    sending(pipe.b(), back, 4).get(60, TimeUnit.SECONDS);
    pipe.atA().ended.get(60, TimeUnit.SECONDS);
    assertThat(sha256(pipe.atA().all())).isEqualTo(sha256(back));

    pipe.b().close("all sent");
    assertThat(pipe.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo("all sent");
    assertThat(pipe.a().otherSideSaidBye()).isTrue();
  }

  /** The side that unpairs takes no more bytes, and still gets the answer behind those that are on their way. */
  @Test
  void anUnpairingIsAnsweredBehindTheBytesThatStillCome() throws Exception {
    Pipe pipe = open(BYTES, PATIENT);
    pipe.fromB().stall(Duration.ofMillis(300));
    pipe.b().sendBytes(ByteBuffer.wrap(some(1_000, 17)));
    var unused = sending(pipe.b(), some(2_000_000, 15), 16);
    pipe.a().closeUnpaired("unpaired");
    assertThat(pipe.a().unpairingAnswered().get(10, TimeUnit.SECONDS)).isTrue();
    assertThat(pipe.atB().closed.get(10, TimeUnit.SECONDS)).isEqualTo("unpaired");
    assertThat(pipe.b().unpairedByPinnedKey()).isTrue();
    assertThat(pipe.atA().all()).as("they are nothing to this side's host any more").isEmpty();
  }

  /** Whose reader is held. */
  enum Held { CONNECTING, LISTENING, BOTH }

  /**
   * A reader held for longer than the silence limit: the session stays on both sides, every byte arrives once and in
   * order, the held side is heard by its pings meanwhile, and a side that goes silent afterwards is still noticed.
   */
  @ParameterizedTest
  @EnumSource(Held.class)
  void aReaderHeldForLongerThanTheSilenceLimitDoesNotEndTheStream(Held held) throws Exception {
    Pipe pipe = open(BYTES, SHORT);
    boolean heldA = held != Held.LISTENING;
    boolean heldB = held != Held.CONNECTING;
    pipe.atA().hold = heldA;
    pipe.atB().hold = heldB;
    byte[] toA = some(2_000_000, 5);
    byte[] toB = some(2_000_000, 6);
    // a side whose reader is free gets nothing but the other's pings
    CompletableFuture<Void> sentToA = heldA ? sending(pipe.b(), toA, 7) : null;
    CompletableFuture<Void> sentToB = heldB ? sending(pipe.a(), toB, 8) : null;
    AtomicInteger pings = new AtomicInteger();
    List<Taker> holding = new ArrayList<>();
    if (heldA) {
      holding.add(pipe.atA());
    }
    if (heldB) {
      holding.add(pipe.atB());
    }
    for (Taker taker : holding) {
      assertThat(taker.holding.await(10, TimeUnit.SECONDS)).isTrue();
    }
    if (held != Held.BOTH) {
      // a ping is the only short message that a side sends which has no bytes to send
      (heldA ? pipe.fromA() : pipe.fromB()).tap = message -> pings.incrementAndGet();
    }
    Thread.sleep(HELD.toMillis());
    assertThat(pipe.a().isOpen()).as("the connecting side, after the hold").isTrue();
    assertThat(pipe.b().isOpen()).as("the listening side, after the hold").isTrue();
    if (held != Held.BOTH) {
      assertThat(pings.get()).as("pings of the held side").isGreaterThanOrEqualTo(3);
      assertThat(heldA ? sentToA : sentToB).as("the sender waits").isNotDone();
    }
    holding.forEach(taker -> taker.letGo.countDown());

    if (heldA) {
      sentToA.get(30, TimeUnit.SECONDS);
      pipe.atA().ended.get(30, TimeUnit.SECONDS);
      assertThat(sha256(pipe.atA().all())).isEqualTo(sha256(toA));
    }
    if (heldB) {
      sentToB.get(30, TimeUnit.SECONDS);
      pipe.atB().ended.get(30, TimeUnit.SECONDS);
      assertThat(sha256(pipe.atB().all())).isEqualTo(sha256(toB));
    }
    // quiet for longer than the silence limit: pings keep it, both ways
    Thread.sleep(SHORT.goneAfter().multipliedBy(2).toMillis());
    assertThat(pipe.a().isOpen()).isTrue();
    assertThat(pipe.b().isOpen()).isTrue();
    // and a side that is gone is noticed
    pipe.fromB().gone = true;
    assertThat(pipe.atA().closed.get(20, TimeUnit.SECONDS)).startsWith("the other side is gone: nothing came for");
    assertThat(pipe.a().otherSideSaidBye()).isFalse();
  }

  /**
   * What the connection lost while the reader was held is sent again only after a wait that has grown with the hold. So
   * the silence after it is waited out for as long, also when what had already come is read first.
   */
  @Test
  void aSilenceAfterAHoldIsWaitedOutForAsLongAsTheHoldWas() throws Exception {
    Pipe pipe = open(BYTES, SHORT);
    pipe.atA().hold = true;
    CompletableFuture<Void> sent = sending(pipe.b(), some(2_000_000, 13), 14);
    assertThat(pipe.atA().holding.await(10, TimeUnit.SECONDS)).isTrue();
    long heldSince = System.nanoTime();
    Thread.sleep(HELD.toMillis());
    long heldFor = System.nanoTime() - heldSince;
    pipe.atA().letGo.countDown();
    long letGo = System.nanoTime();
    sent.get(30, TimeUnit.SECONDS);
    pipe.atA().ended.get(30, TimeUnit.SECONDS);
    pipe.fromB().gone = true;
    assertThat(pipe.atA().closed.get(30, TimeUnit.SECONDS)).startsWith("the other side is gone: nothing came for");
    assertThat(Duration.ofNanos(System.nanoTime() - letGo)).as("the hold, and the silence limit after it")
        .isGreaterThanOrEqualTo(Duration.ofNanos(heldFor).plus(SHORT.goneAfter()));
  }

  @Test
  void aHoldBuysItsLengthAndNoMoreThanTheKernelsLongestWait() {
    long second = TimeUnit.SECONDS.toNanos(1);
    assertThat(Session.patientUntil(5 * second, 5 * second, 45 * second)).as("no hold").isEqualTo((5 + 45) * second);
    assertThat(Session.patientUntil(5 * second, 6 * second, 45 * second)).isEqualTo((6 + 1 + 45) * second);
    assertThat(Session.patientUntil(5 * second, 605 * second, 45 * second)).isEqualTo((605 + 120 + 45) * second);
  }

  @Test
  void aSendThatWaitsEndsWhenTheOtherSideGoesSilent() throws Exception {
    Pipe pipe = open(BYTES, SHORT);
    pipe.atB().hold = true;
    CompletableFuture<Void> sent = sending(pipe.a(), some(2_000_000, 9), 10);
    assertThat(pipe.atB().holding.await(10, TimeUnit.SECONDS)).isTrue();
    pipe.fromB().gone = true;
    assertThat(pipe.atA().closed.get(20, TimeUnit.SECONDS)).startsWith("the other side is gone: nothing came for");
    assertThatThrownBy(() -> sent.get(20, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
        .hasCauseInstanceOf(SessionClosed.class);
    pipe.atB().letGo.countDown();
  }

  @Test
  void aCloseEndsASendThatWaitsAndIsToldWhileTheReaderIsHeld() throws Exception {
    Pipe pipe = open(BYTES, PATIENT);
    pipe.atB().hold = true;
    CompletableFuture<Void> sent = sending(pipe.a(), some(2_000_000, 11), 12);
    assertThat(pipe.atB().holding.await(10, TimeUnit.SECONDS)).isTrue();
    // the held side closes: its listener hears it on another thread, and can then free its reader
    pipe.b().close("enough");
    assertThat(pipe.atB().closed.get(10, TimeUnit.SECONDS)).isEqualTo("enough");
    assertThat(pipe.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo("enough");
    assertThatThrownBy(() -> sent.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(SessionClosed.class);
    pipe.atB().letGo.countDown();
  }

  /**
   * The other side is gone and the connection takes nothing more, while this side's reader is held: a close still
   * returns, and the listener hears it while its reader is held, so that a host can free that reader.
   */
  @Test
  void aCloseReturnsAndIsToldWhileTheReaderIsHeldAndTheConnectionTakesNothing() throws Exception {
    Pipe pipe = open(BYTES, PATIENT);
    pipe.atB().hold = true;
    var unused = sending(pipe.a(), some(2_000_000, 13), 14);
    assertThat(pipe.atB().holding.await(10, TimeUnit.SECONDS)).isTrue();
    pipe.fromA().gone = true;
    CompletableFuture<Void> stuck = new CompletableFuture<>();
    pipe.fromB().onStuckSend = () -> stuck.complete(null);
    pipe.fromB().stuck = true;
    CompletableFuture<Void> waiting = sending(pipe.b(), some(100_000, 15), 16);
    stuck.get(10, TimeUnit.SECONDS);
    CompletableFuture.runAsync(() -> pipe.b().close("the link is gone")).get(10, TimeUnit.SECONDS);
    assertThat(pipe.atB().closed.get(10, TimeUnit.SECONDS)).isEqualTo("the link is gone");
    assertThatThrownBy(() -> waiting.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(SessionClosed.class);
    assertThat(pipe.atB().letGo.getCount()).as("the reader is held all this time").isEqualTo(1);
    assertThat(pipe.atB().all()).isEmpty();
    pipe.atB().letGo.countDown();
  }

  @Test
  void aSessionOfBytesRefusesMessagesOnBothEnds() throws Exception {
    Pipe pipe = open(BYTES, PATIENT);
    assertThatThrownBy(() -> pipe.a().send(new Frame.Withdraw(UUID.randomUUID())))
        .isInstanceOf(IllegalStateException.class).hasMessage("this session carries bytes, not messages");
    assertThatThrownBy(() -> pipe.a().send(new Chunk(UUID.randomUUID(), 0, 0, ByteBuffer.allocate(1))))
        .isInstanceOf(IllegalStateException.class);
    assertThat(pipe.a().isOpen()).isTrue();
    BeforeReadTest.sendPlaintext(pipe.a(), FrameCodec.JSON,
        ("{\"t\":\"withdraw\",\"id\":\"" + UUID.randomUUID() + "\"}").getBytes(StandardCharsets.UTF_8));
    assertThat(pipe.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo(
        "protocol broken: a message in a session that carries bytes");
  }

  @Test
  void aSessionOfBytesRefusesAPartOfALongerMessageAndBytesAfterTheirEnd() throws Exception {
    Pipe parts = open(BYTES, PATIENT);
    BeforeReadTest.sendPlaintext(parts.a(), FrameCodec.JSON_PART, new byte[] {'{'});
    assertThat(parts.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo(
        "protocol broken: unknown frame kind 0x6a in a session that carries bytes");
    Pipe late = open(BYTES, PATIENT);
    late.a().sendEnd();
    BeforeReadTest.sendPlaintext(late.a(), FrameCodec.BYTES, new byte[] {1});
    assertThat(late.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo("protocol broken: bytes after their end");
    assertThat(late.atB().all()).isEmpty();
  }

  @Test
  void aSessionOfMessagesRefusesBytesAsEveryReleasedVersionDoes() throws Exception {
    Pipe pipe = open(Purpose.MESSAGES, PATIENT);
    assertThatThrownBy(() -> pipe.a().sendBytes(ByteBuffer.allocate(1))).isInstanceOf(IllegalStateException.class)
        .hasMessage("this session carries messages, not bytes");
    assertThatThrownBy(() -> pipe.a().sendEnd()).isInstanceOf(IllegalStateException.class);
    BeforeReadTest.sendPlaintext(pipe.a(), FrameCodec.BYTES, new byte[] {1});
    assertThat(pipe.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo("protocol broken: unknown frame kind 0x53");
  }
}
