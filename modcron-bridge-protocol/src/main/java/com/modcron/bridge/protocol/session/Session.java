package com.modcron.bridge.protocol.session;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Bye;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Ping;
import com.modcron.bridge.protocol.Frame.Pong;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.ProtocolViolation;
import com.modcron.bridge.protocol.noise.NoiseHandshake;
import com.modcron.bridge.protocol.noise.NoiseTransport;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.protocol.pairing.Purpose;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * One connection of a bridge, from this side: the Noise handshake, the pairing checks, the {@code hello}s and the
 * version check, then frames both ways, with liveness. Delivery (acknowledgements, resending, the window) is the
 * side's business, above this. A session whose {@link Purpose} carries bytes has no messages: it is one stream of
 * plain bytes each way ({@link #sendBytes(ByteBuffer)}, {@link #sendEnd()}).
 *
 * <p>{@link #received(ByteBuffer)} and {@link #linkClosed(String)} are called by whatever hosts the WebSocket, one at a
 * time; {@link #send(Frame)} and {@link #send(Chunk)} may be called by any thread.
 */
public final class Session {
  /** The protocol version this code speaks. Versions count per {@link Purpose}; each is at 1. */
  public static final int PROTOCOL_VERSION = 1;

  /**
   * The Noise prologue of a bridge ({@link Purpose#MESSAGES}); a session uses that of its pairing's purpose. It carries
   * no version, so that a mismatch can be refused in words.
   */
  public static final byte[] PROLOGUE = Purpose.MESSAGES.prologueBytes();

  private static final Logger LOG = Logger.getLogger(Session.class.getName());
  /**
   * How long a closing side waits for its other sends to finish, and then as long again for its {@code bye} to go: a
   * link that takes nothing must not hold up the close. The log line in {@link #close(String, boolean)} says this
   * time in words: change both.
   */
  private static final Duration BYE_LIMIT = Duration.ofSeconds(1);

  /** How long a side that said it has unpaired keeps the connection for the other side's answer. */
  private static final Duration ANSWER_LIMIT = Duration.ofSeconds(2);

  private enum State { HANDSHAKE, HELLO, OPEN, CLOSED }

  private final boolean connecting;
  private final Link link;
  /** How long an unknown key may take to say its {@code hello}: a stranger costs no more than a refused knock. */
  private static final Duration ASK_LIMIT = Duration.ofSeconds(5);
  /**
   * The longest time a kernel waits before it sends again what the other side has not taken (Linux, unless it is set
   * otherwise). A reader that is held fills the connection, and its kernel may drop what still comes. The sender's
   * kernel sends that again after waits that double, so the last of them is about as long as the hold was. Meanwhile
   * nothing else arrives, not even a ping.
   */
  private static final Duration LONGEST_RESEND_WAIT = Duration.ofMinutes(2);

  private final Pairing pairing;
  private final Purpose purpose;
  private final boolean carriesBytes;
  private final SessionListener listener;
  private final Hello ownHello;
  private final Timing timing;
  private final Executor executor;
  private final NoiseHandshake handshake;
  private final FrameCodec.Reader reader;
  private final ReentrantLock sendLock = new ReentrantLock();
  private final Object stateLock = new Object();
  private final ScheduledExecutorService scheduler;
  private final ScheduledFuture<?> liveness;

  private volatile State state = State.HANDSHAKE;
  private volatile long lastSentNanos;
  private volatile long lastReceivedNanos;
  private final long startedNanos;
  private NoiseTransport transport;
  private byte[] otherStaticKey;
  private Pairing.Verdict verdict;
  private volatile Hello otherHello;
  private String byeReason;
  private volatile boolean otherSideUnpaired;
  private volatile boolean saidUnpaired;
  private volatile boolean refusedOtherKey;
  private volatile boolean otherSideSaidBye;
  private volatile boolean unpairedByPinnedKey;
  private final CompletableFuture<Boolean> unpairingAnswered = new CompletableFuture<>();
  private volatile String closeReason;
  private volatile long askedNanos;
  /** Whether the listener has bytes in hand: nothing is read meanwhile, so silence says nothing of the other side. */
  private volatile boolean readerHeld;
  /**
   * Before this moment the other side is not taken as gone, however long nothing has come from it: see
   * {@link #patientUntil}.
   */
  private volatile long patientUntilNanos;
  /** Whether the other side has sent its last bytes (the reading thread's own). */
  private boolean otherSideEnded;
  /** Whether this side has (under {@code sendLock}). */
  private boolean ended;
  /** Whether the end of this session, found by the liveness check, is on its way. */
  private final AtomicBoolean ending = new AtomicBoolean();
  private final AtomicBoolean pongWaiting = new AtomicBoolean();
  private volatile boolean hasOpened;
  /** Set once this side has begun to close, with why: from then on nothing new is sent but the {@code bye}. */
  private volatile String closing;
  /**
   * In a session that carries bytes, the thread that tells the listener that the session opened, while it does (under
   * {@code stateLock}). One that carries messages tells its closing at once, also meanwhile: its sides are made for
   * that.
   */
  private Thread tellingOpened;
  /** Whether the session closed while the listener was told that it opened (under {@code stateLock}). */
  private boolean closedMeanwhile;
  /** Told when the session is over, after the listener (under {@code stateLock}). */
  private Runnable whenOver;
  private boolean over;

  private Session(boolean connecting, Link link, Pairing pairing, SessionListener listener, Hello ownHello,
      Timing timing, ScheduledExecutorService scheduler, SecureRandom random, Executor executor) {
    this.executor = executor;
    this.connecting = connecting;
    this.link = link;
    this.pairing = pairing;
    this.purpose = pairing.purpose();
    this.carriesBytes = purpose.carries() == Purpose.Carries.BYTES;
    this.listener = listener;
    this.ownHello = ownHello;
    this.timing = timing;
    this.scheduler = scheduler;
    this.handshake = connecting
        ? NoiseHandshake.initiator(purpose.prologueBytes(), pairing.ownKeys(), random)
        : NoiseHandshake.responder(purpose.prologueBytes(), pairing.ownKeys(), random);
    this.reader = new FrameCodec.Reader(FrameCodec.MAX_JSON_BYTES);
    this.startedNanos = System.nanoTime();
    this.lastSentNanos = startedNanos;
    this.lastReceivedNanos = startedNanos;
    this.patientUntilNanos = startedNanos;
    long tick = Math.max(20, timing.pingAfter().toMillis() / 3);
    this.liveness = scheduler.scheduleWithFixedDelay(this::checkLiveness, tick, tick, TimeUnit.MILLISECONDS);
  }

  /**
   * Starts a session as the connecting side, on a link just opened: sends the first handshake message.
   *
   * @param link the new connection
   * @param pairing this side's pairing with the side it connects to
   * @param listener told what happens
   * @param ownHello this side's {@code hello}, without a token (the session adds it when pasting)
   * @param timing liveness times
   * @param scheduler runs liveness checks
   * @param random for the ephemeral key
   * @return the session
   */
  public static Session connecting(Link link, Pairing pairing, SessionListener listener, Hello ownHello,
      Timing timing, ScheduledExecutorService scheduler, SecureRandom random) {
    return connecting(link, pairing, listener, ownHello, timing, scheduler, random, Apart.EACH_ITS_THREAD);
  }

  /**
   * As {@link #connecting(Link, Pairing, SessionListener, Hello, Timing, ScheduledExecutorService, SecureRandom)}, on
   * the host's threads only: the scheduler, on which nothing waits, the executor, and those that call the session.
   *
   * @param link the new connection
   * @param pairing this side's pairing with the side it connects to
   * @param listener told what happens
   * @param ownHello this side's {@code hello}, without a token
   * @param timing liveness times
   * @param scheduler looks whether it is time for a ping, or the other side is silent
   * @param random for the ephemeral key
   * @param executor runs what may wait for the connection: pings, pongs, the bye, and the end of a session whose other
   *     side is silent. A task must not wait there for another, so not a bounded pool; ordinary threads, not virtual
   *     ones
   * @return the session
   */
  public static Session connecting(Link link, Pairing pairing, SessionListener listener, Hello ownHello,
      Timing timing, ScheduledExecutorService scheduler, SecureRandom random, Executor executor) {
    Session session = new Session(true, link, pairing, listener, ownHello, timing, scheduler, random, executor);
    session.sendRaw(session.handshake.writeMessage(new byte[0]));
    return session;
  }

  /**
   * Starts a session as the listening side, on a link just accepted: waits for the first handshake message.
   *
   * @param link the new connection
   * @param pairing this side's pairing
   * @param listener told what happens
   * @param ownHello this side's {@code hello}, without a token
   * @param timing liveness times
   * @param scheduler runs liveness checks
   * @param random for the ephemeral key
   * @return the session
   */
  public static Session listening(Link link, Pairing pairing, SessionListener listener, Hello ownHello,
      Timing timing, ScheduledExecutorService scheduler, SecureRandom random) {
    return listening(link, pairing, listener, ownHello, timing, scheduler, random, Apart.EACH_ITS_THREAD);
  }

  /**
   * As {@link #listening(Link, Pairing, SessionListener, Hello, Timing, ScheduledExecutorService, SecureRandom)}, on
   * the host's threads only: the scheduler, on which nothing waits, the executor, and those that call the session.
   *
   * @param link the new connection
   * @param pairing this side's pairing
   * @param listener told what happens
   * @param ownHello this side's {@code hello}, without a token
   * @param timing liveness times
   * @param scheduler looks whether it is time for a ping, or the other side is silent
   * @param random for the ephemeral key
   * @param executor runs what may wait for the connection: pings, pongs, the bye, and the end of a session whose other
   *     side is silent. A task must not wait there for another, so not a bounded pool; ordinary threads, not virtual
   *     ones
   * @return the session
   */
  public static Session listening(Link link, Pairing pairing, SessionListener listener, Hello ownHello,
      Timing timing, ScheduledExecutorService scheduler, SecureRandom random, Executor executor) {
    return new Session(false, link, pairing, listener, ownHello, timing, scheduler, random, executor);
  }

  /** {@return whether both hellos have passed and the session is not closed} */
  public boolean isOpen() {
    return state == State.OPEN;
  }

  /** {@return whether the session is over} */
  public boolean isClosed() {
    return state == State.CLOSED;
  }

  /** {@return whether the session was open at some time} */
  boolean hasOpened() {
    return hasOpened;
  }

  /**
   * {@return how long ago the other side was last heard: any message of it, a ping too} Before the first one, since the
   * session started; after the session is over it goes on counting. By a clock that does not jump when the time of day
   * is set. While the listener has bytes in hand nothing is read, so it grows although the other side may be there.
   */
  public Duration heardAgo() {
    return Duration.ofNanos(Math.max(0, System.nanoTime() - lastReceivedNanos));
  }

  /** {@return the other side's hello, or null before it arrived} */
  public Hello otherHello() {
    return otherHello;
  }

  /** {@return the other side's static public key, or null before the handshake is complete} */
  public byte[] otherStaticKey() {
    return otherStaticKey == null ? null : otherStaticKey.clone();
  }

  /** {@return the window for what this side sends: the smaller of the two hellos' windowBytes} */
  public long windowBytes() {
    Hello other = otherHello;
    return other == null ? ownHello.windowBytes() : Math.min(ownHello.windowBytes(), other.windowBytes());
  }

  /**
   * {@return the length of the JSON of the frame being handed on now, as it came} For the listener, during its
   * {@code frame} call.
   */
  public int lastFrameJsonBytes() {
    return reader.lastJsonBytes();
  }

  /** {@return why the session closed, or null while it is not closed} */
  public String closeReason() {
    return closeReason;
  }

  /**
   * {@return whether the other side said, over this open session, that it has unpaired} Only a {@code bye} with
   * {@code unpaired} that came after both {@code hello}s counts: before that the other side's key is not yet known to
   * be the pinned one. Set before the listener hears that the session closed.
   */
  public boolean otherSideUnpaired() {
    return otherSideUnpaired;
  }

  /**
   * {@return whether the side whose key is pinned here said that the pairing is over} Over an open session, as
   * {@link #otherSideUnpaired()}, or in answer to this side's connection, before the {@code hello}s: it ended the
   * pairing while this side was away ({@link PairingKeys#endHere(String)}), and {@link #closeReason()} has its words.
   * False for every other refusal, also by the pinned key: another version, or a side that is stopping. What to do with
   * it is the host's to decide; a bridge does not say it before the {@code hello}s. Set before the listener hears that
   * the session closed.
   */
  public boolean unpairedByPinnedKey() {
    return unpairedByPinnedKey;
  }

  /**
   * {@return whether this side said, over this open session, that it has unpaired} True once its {@code bye} with
   * {@code unpaired} went out, set before the listener hears that the session closed, on whichever thread it hears
   * it: the side forgets its keys then, after the other side was told. False again when the {@code bye} could not be
   * sent. It says that the {@code bye} went out, not that the other side read it: one sent into a connection that is
   * just being lost may never be heard; {@link #unpairingAnswered()} says whether it was. True also when a pairing
   * ended here earlier was said to the other side as its connection was refused
   * ({@link PairingKeys#endHere(String)}).
   */
  public boolean saidUnpaired() {
    return saidUnpaired;
  }

  /**
   * {@return completes with whether the other side has answered that it knows of the unpairing} True only when its
   * answer came. False when the session is over without one: this side did not say it, the connection was lost, 2
   * seconds have passed, or the other side is of a version before 0.5.0, which does not answer. Then the other side may
   * not know it, and a host that keeps what it has to say goes on keeping it. Complete before the listener hears that
   * the session closed.
   */
  public CompletableFuture<Boolean> unpairingAnswered() {
    return unpairingAnswered.copy();
  }

  /**
   * {@return whether this side refused the other side's key after the handshake} (not pinned, and no pairing code
   * that takes it): at once, while waiting for its {@code hello}, whichever side closes first, or because the token in
   * its {@code hello} was not that of the open code. Set before the
   * listener hears that the session closed.
   */
  public boolean refusedOtherKey() {
    return refusedOtherKey;
  }

  /**
   * {@return whether the other side ended the session itself, with a {@code bye}} False when the connection was lost or
   * this side closed. Set before the listener hears that the session closed.
   */
  public boolean otherSideSaidBye() {
    return otherSideSaidBye;
  }

  /**
   * Sends a frame. Its parts go out together; frames from several threads do not mix.
   *
   * @param frame the frame
   * @return the bytes of its JSON
   * @throws SessionClosed if the session is closed or closing (or closes while sending)
   */
  public int send(Frame frame) {
    if (carriesBytes && !isControl(frame)) {
      throw new IllegalStateException("this session carries bytes, not messages");
    }
    FrameCodec.Encoded encoded = FrameCodec.encode(frame);
    sendLock.lock();
    try {
      requireNotClosing();
      for (byte[] part : encoded.parts()) {
        sendEncrypted(part);
      }
    } finally {
      sendLock.unlock();
    }
    return encoded.jsonBytes();
  }

  /**
   * Sends an attachment chunk.
   *
   * @param chunk the chunk
   * @throws SessionClosed if the session is closed or closing (or closes while sending)
   */
  public void send(Chunk chunk) {
    if (carriesBytes) {
      throw new IllegalStateException("this session carries bytes, not messages");
    }
    byte[] plaintext = FrameCodec.encode(chunk);
    sendLock.lock();
    try {
      requireNotClosing();
      sendEncrypted(plaintext);
    } finally {
      sendLock.unlock();
    }
  }

  /**
   * Sends bytes, in a session whose purpose carries bytes; returns when the link has taken them all. While the other
   * side takes nothing this waits, for as long as the other side is heard; a {@link #close(String)} ends the wait. One
   * thread at a time: the bytes of two would mix.
   *
   * @param data the bytes; read to its limit
   * @throws SessionClosed if the session is closed or closing (or closes while sending)
   */
  public void sendBytes(ByteBuffer data) {
    requireCarriesBytes();
    while (data.hasRemaining()) {
      byte[] piece = new byte[1 + Math.min(FrameCodec.MAX_BYTES_DATA_BYTES, data.remaining())];
      piece[0] = FrameCodec.BYTES;
      data.get(piece, 1, piece.length - 1);
      sendPiece(piece);
    }
  }

  /**
   * Says that this side has sent its last bytes, in a session whose purpose carries bytes. The other side may go on
   * sending; the session stays open until one of them closes it.
   *
   * @throws SessionClosed if the session is closed or closing (or closes while sending)
   */
  public void sendEnd() {
    requireCarriesBytes();
    sendPiece(new byte[] {FrameCodec.END});
  }

  private void requireCarriesBytes() {
    if (!carriesBytes) {
      throw new IllegalStateException("this session carries messages, not bytes");
    }
  }

  private void sendPiece(byte[] piece) {
    sendLock.lock();
    try {
      requireNotClosing();
      if (state == State.HANDSHAKE || state == State.HELLO) {
        throw new IllegalStateException("the session is not open yet");
      }
      if (ended) {
        throw new IllegalStateException("this side has sent its last bytes");
      }
      ended = piece[0] == FrameCodec.END;
      sendEncrypted(piece);
    } finally {
      sendLock.unlock();
    }
  }

  private static boolean isControl(Frame frame) {
    return frame instanceof Hello || frame instanceof Bye || frame instanceof Ping || frame instanceof Pong;
  }

  /**
   * Closes on purpose: sends {@code bye} with the reason (when the transport is up) and closes the link. From here on
   * no other send begins, so the {@code bye} waits only for the frame or chunk under way. When the connection accepts
   * nothing more, the {@code bye} is left out after at most 2 seconds, and the log says so. When another thread is
   * already ending the session (the other side closed first), this returns at once, and can return before the listener
   * has heard that the session closed.
   *
   * @param reason why, in words
   */
  public void close(String reason) {
    close(reason, false);
  }

  /**
   * Closes on purpose because this side has unpaired: sends {@code bye} with {@code unpaired} and the reason, so that
   * the other side unpairs too, and closes the link. Said only over an open session; otherwise as
   * {@link #close(String)}. When the {@code bye} is left out, {@link #saidUnpaired()} is false, and the other side
   * learns that it was unpaired only when its next connection is refused. This does not wait for the other side's
   * answer: the session closes, and the listener hears it, when the answer comes, or after 2 seconds without one
   * ({@link #unpairingAnswered()}). Until then nothing can be sent, and what else arrives is dropped.
   * {@link #close(String)} closes it at once.
   *
   * @param reason why, in words (a side that does not know {@code unpaired} shows only these)
   */
  public void closeUnpaired(String reason) {
    close(reason, state == State.OPEN);
  }

  private void close(String reason, boolean unpaired) {
    if (state == State.CLOSED) {
      return;
    }
    if (!awaitsAnswer()) {
      closing = reason == null ? "this side is closing" : reason;
    }
    if (transport != null) {
      try {
        if (sayBye(new Bye(reason, unpaired), false)) {
          if (unpaired) {
            closeUnlessAnswered();
            return;
          }
        } else if (state != State.CLOSED) {
          saidUnpaired = false;
          LOG.log(unpaired ? Level.WARNING : Level.INFO, "bridge: closed without telling the other side why, "
              + "because the connection accepted nothing more for 1 second: " + reason
              + (unpaired ? " (the other side learns that it was unpaired when its next connection is refused)" : ""));
        }
      } catch (SessionClosed e) {
        // already going: nothing more to say
        saidUnpaired = false;
      } catch (InterruptedException e) {
        saidUnpaired = false;
        Thread.currentThread().interrupt();
      }
    }
    finish(saidUnpaired ? closing : reason);
  }

  /** Closes the session once the answer's time is over; the answer, or the end of the connection, closes it before. */
  private void closeUnlessAnswered() {
    try {
      // not endApart, which leaves it out while another end is under way: that one may never get to it
      var unused = scheduler.schedule(() -> Apart.startOrRun(executor, () -> finish(closing)),
          ANSWER_LIMIT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      finish(closing); // the host is stopping: nothing would close the session later
    }
  }

  /**
   * Tells the side that has unpaired that this one knows it, if the connection still takes it. On the reading thread,
   * for no longer than a goodbye may take: the other side is waiting for nothing else.
   */
  private void answerUnpairing(String reason) {
    closing = reason;
    try {
      sayBye(new Bye(reason, true), true);
    } catch (SessionClosed e) {
      // it went without waiting for it, as sides before 0.5.0 do
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** {@return whether the bye went out in time} */
  private boolean sayBye(Bye bye, boolean answers) throws InterruptedException {
    if (!sendLock.tryLock(BYE_LIMIT.toMillis(), TimeUnit.MILLISECONDS)) {
      return false;
    }
    try {
      // set before the bye goes: the other side may close as soon as it has it, and the listener, told of that close
      // on another thread, must already know
      if (!answers) {
        if (saidUnpaired) {
          return true; // a close while the answer is awaited: the other side has its goodbye, and why
        }
        saidUnpaired = bye.unpaired();
      }
      long until = System.nanoTime() + BYE_LIMIT.toNanos();
      for (byte[] part : FrameCodec.encode(bye).parts()) {
        if (state == State.CLOSED) {
          throw new SessionClosed(closeReason);
        }
        // apart: a link may hold the thread that sends for as long as the other side takes nothing
        byte[] message = transport.encrypt(part);
        CompletableFuture<Void> sent = new CompletableFuture<>();
        Apart.startOrRun(executor, () -> sendInto(sent, message));
        sent.get(until - System.nanoTime(), TimeUnit.NANOSECONDS);
      }
      return true;
    } catch (ExecutionException e) {
      if (answers) {
        return false;
      }
      finish("the connection failed: " + e.getCause().getMessage());
      throw new SessionClosed(closeReason);
    } catch (TimeoutException e) {
      if (!answers) {
        saidUnpaired = false; // before another thread's close can take it for said
      }
      return false;
    } finally {
      sendLock.unlock();
    }
  }

  private void sendInto(CompletableFuture<Void> sent, byte[] message) {
    try {
      var unused = link.send(ByteBuffer.wrap(message)).whenComplete((done, failure) -> {
        if (failure == null) {
          sent.complete(null);
        } else {
          sent.completeExceptionally(failure);
        }
      });
    } catch (RuntimeException | Error e) {
      sent.completeExceptionally(e);
    }
  }

  /**
   * One binary WebSocket message arrived.
   *
   * @param message the whole message
   */
  public void received(ByteBuffer message) {
    if (state == State.CLOSED) {
      return;
    }
    lastReceivedNanos = System.nanoTime();
    byte[] bytes = new byte[message.remaining()];
    message.get(bytes);
    try {
      if (state == State.HANDSHAKE) {
        handshakeMessage(bytes);
      } else {
        byte[] plaintext = transport.decrypt(bytes);
        if (carriesBytes) {
          readOfBytes(plaintext);
          return;
        }
        Object read = reader.readUnparsed(plaintext);
        if (read instanceof byte[] json) {
          read = awaitsAnswer() ? FrameCodec.parse(json) : readOrRefuse(json);
        }
        if (read instanceof Frame frame) {
          frame(frame);
        } else if (read instanceof Chunk chunk && !awaitsAnswer()) {
          if (state != State.OPEN) {
            throw new ProtocolViolation("a chunk before the hellos");
          }
          listener.chunk(this, chunk);
        }
      }
    } catch (ProtocolViolation e) {
      // the first message that is checked: it fails when the other side speaks for another purpose
      close("protocol broken: " + e.getMessage() + (connecting && state == State.HANDSHAKE
          ? ". Check the address: what listens there may be for something else" : ""));
    } catch (SessionClosed e) {
      // a send refused because this side is closing on another thread: that thread says the bye and ends the session
      if (closing == null) {
        finish(e.getMessage());
      }
    } catch (RuntimeException e) {
      // a bad key from the other side, a pairing file that cannot be saved, a listener that failed: never leave the
      // session open and silent until the liveness timeout
      close("this side failed: " + e);
    }
  }

  /** One transport message of a session that carries bytes: bytes, their end, or one of the session's own frames. */
  private void readOfBytes(byte[] plaintext) {
    byte kind = plaintext.length == 0 ? 0 : plaintext[0];
    if (awaitsAnswer() && kind != FrameCodec.JSON) {
      return;
    }
    switch (kind) {
      case FrameCodec.BYTES -> {
        requireOpen();
        if (otherSideEnded) {
          throw new ProtocolViolation("bytes after their end");
        }
        if (plaintext.length == 1) {
          throw new ProtocolViolation("bytes without any");
        }
        hand(() -> listener.bytes(this, ByteBuffer.wrap(plaintext, 1, plaintext.length - 1).slice()));
      }
      case FrameCodec.END -> {
        requireOpen();
        if (otherSideEnded || plaintext.length != 1) {
          throw new ProtocolViolation("an end of bytes that is not one");
        }
        otherSideEnded = true;
        hand(() -> listener.end(this));
      }
      case FrameCodec.JSON -> {
        // within one transport message: whoever has not said hello yet cannot make this side hold more
        Frame frame = FrameCodec.parse(Arrays.copyOfRange(plaintext, 1, plaintext.length));
        if (!isControl(frame)) {
          throw new ProtocolViolation("a message in a session that carries bytes");
        }
        frame(frame);
      }
      default -> throw new ProtocolViolation("unknown frame kind 0x" + Integer.toHexString(kind & 0xff)
          + " in a session that carries bytes");
    }
  }

  /** Hands bytes on; the time the listener takes is not silence of the other side, whose own count starts after it. */
  private void hand(Runnable toListener) {
    long from = System.nanoTime();
    readerHeld = true;
    try {
      toListener.run();
    } finally {
      long to = System.nanoTime();
      long until = patientUntil(from, to, timing.goneAfter().toNanos());
      // after a long hold come short ones, with what had already arrived: they take nothing from it
      if (until - patientUntilNanos > 0) {
        patientUntilNanos = until;
      }
      lastReceivedNanos = to;
      readerHeld = false;
    }
  }

  /** {@return until when a silence is waited out after the listener had bytes in hand for this time} */
  static long patientUntil(long fromNanos, long toNanos, long goneAfterNanos) {
    return toNanos + Math.min(toNanos - fromNanos, LONGEST_RESEND_WAIT.toNanos()) + goneAfterNanos;
  }

  /** {@return the frame, or null when its side refused it before it was read} */
  private Frame readOrRefuse(byte[] json) {
    SessionListener.Refusal refusal = listener.beforeRead(this, json);
    if (refusal == null) {
      // the very bytes the listener saw
      return FrameCodec.parse(json);
    }
    FrameCodec.Peek peek = FrameCodec.peek(json);
    if (peek.isMessage() && peek.id() != null) {
      requireOpen();
      listener.refused(this, peek.id(), refusal);
    } else {
      close("a frame refused before it was read: " + refusal.words());
    }
    return null;
  }

  /**
   * The WebSocket closed.
   *
   * @param reason why, as the WebSocket library says, or null
   */
  public void linkClosed(String reason) {
    String own = closing;
    // this side is closing on another thread, and the other side was quicker: what is told is why this side closed
    finish(byeReason != null ? byeReason : own != null ? own
        : reason == null || reason.isBlank() ? "the connection closed" : "the connection closed: " + reason);
  }

  private void handshakeMessage(byte[] bytes) {
    handshake.readMessage(bytes);
    if (!connecting && !handshake.isComplete()) {
      sendRaw(handshake.writeMessage(new byte[0]));
    } else if (connecting) {
      sendRaw(handshake.writeMessage(new byte[0]));
    }
    if (handshake.isComplete()) {
      transport = handshake.split();
      otherStaticKey = handshake.otherStaticKey();
      state = State.HELLO;
      verdict = pairing.check(otherStaticKey);
      switch (verdict) {
        case Pairing.Verdict.Refuse refuse -> {
          String ended = pairing.endedWords(otherStaticKey);
          if (ended == null) {
            refusedOtherKey = true;
            close(refuse.words());
          } else {
            close(ended, true);
          }
        }
        case Pairing.Verdict.Paste paste -> send(withToken(paste.token()));
        case Pairing.Verdict.Pinned pinned -> send(ownHello);
        case Pairing.Verdict.Make make -> {
          // the paster speaks first
        }
        case Pairing.Verdict.Ask ask -> {
          // a key this side does not hold: refused once its hello came (or did not), whoever closes first
          refusedOtherKey = true;
          askedNanos = System.nanoTime();
        }
      }
    }
  }

  /** Whether this side has said that it has unpaired, and waits only for the answer. */
  private boolean awaitsAnswer() {
    return saidUnpaired && closing != null;
  }

  private void frame(Frame frame) {
    if (awaitsAnswer()) {
      if (frame instanceof Bye bye) {
        // a side that is only stopping says bye as well: it does not know
        unpairingAnswered.complete(bye.unpaired());
        finish(closing);
      }
      return;
    }
    switch (frame) {
      case Bye bye -> {
        byeReason = bye.reason() == null || bye.reason().isBlank() ? "the other side closed" : bye.reason();
        // only over an open session is the sender known to hold the pinned key: anyone else could unpair this side
        otherSideUnpaired = bye.unpaired() && state == State.OPEN;
        // the handshake has proved the key: said before the hellos too, it is the pinned side that says it
        unpairedByPinnedKey = bye.unpaired() && (state == State.OPEN || verdict instanceof Pairing.Verdict.Pinned);
        otherSideSaidBye = true;
        if (unpairedByPinnedKey) {
          answerUnpairing(byeReason);
        }
        finish(byeReason);
      }
      case Hello hello -> hello(hello);
      case Ping ping -> {
        requireOpen();
        // never written on the reading thread: a reader waiting to write cannot read, and with both sides backed up
        // the two readers would wait on each other until the liveness timeout
        answerPing();
      }
      case Pong pong -> requireOpen();
      default -> {
        requireOpen();
        listener.frame(this, frame);
      }
    }
  }

  private void hello(Hello hello) {
    if (state != State.HELLO) {
      throw new ProtocolViolation("a second hello");
    }
    otherHello = hello;
    if (hello.protocol() != PROTOCOL_VERSION) {
      close(versionWords(hello));
      return;
    }
    switch (verdict) {
      case Pairing.Verdict.Ask ask -> {
        close(pairing.refuseUnknown(otherStaticKey, hello));
        return;
      }
      case Pairing.Verdict.Make make -> {
        String words = pairing.acceptToken(otherStaticKey, hello);
        if (words != null) {
          refusedOtherKey = true;
          close(words);
          return;
        }
        send(ownHello);
      }
      case Pairing.Verdict.Paste paste -> pairing.paired(otherStaticKey, hello);
      default -> {
        // a later connection: nothing to pin
      }
    }
    synchronized (stateLock) {
      if (state != State.HELLO || closing != null) {
        // closed, or closing on another thread: it never opens
        return;
      }
      state = State.OPEN;
      hasOpened = true;
      tellingOpened = carriesBytes ? Thread.currentThread() : null;
    }
    try {
      listener.opened(this, hello);
    } finally {
      boolean tellClosed;
      synchronized (stateLock) {
        tellingOpened = null;
        tellClosed = closedMeanwhile;
      }
      if (tellClosed) {
        tellClosed();
      }
    }
  }

  /** The same words whichever side writes them: the newer side first. */
  private String versionWords(Hello other) {
    boolean otherNewer = other.protocol() > PROTOCOL_VERSION;
    String newer = otherNewer ? other.name() : ownHello.name();
    String older = otherNewer ? ownHello.name() : other.name();
    int newerVersion = Math.max(other.protocol(), PROTOCOL_VERSION);
    int olderVersion = Math.min(other.protocol(), PROTOCOL_VERSION);
    String speaks = " speaks " + purpose.words().protocol() + " ";
    return newer + speaks + newerVersion + "; " + older + " speaks " + olderVersion + ": update " + older;
  }

  private Hello withToken(String token) {
    return new Hello(ownHello.protocol(), ownHello.kind(), ownHello.id(), ownHello.name(), ownHello.software(),
        ownHello.maxMessageBytes(), ownHello.windowBytes(), token);
  }

  /** Called with {@code sendLock} held: a send that waited for it while this side began to close does not begin. */
  private void requireNotClosing() {
    String why = closing;
    if (why != null) {
      throw new SessionClosed(closeReason == null ? why : closeReason);
    }
  }

  private void requireOpen() {
    if (state != State.OPEN) {
      throw new ProtocolViolation("a frame before the hellos");
    }
  }

  private void sendEncrypted(byte[] plaintext) {
    if (state == State.CLOSED) {
      throw new SessionClosed(closeReason);
    }
    sendRaw(transport.encrypt(plaintext));
  }

  private void sendRaw(byte[] message) {
    sendLock.lock();
    try {
      if (state == State.CLOSED) {
        throw new SessionClosed(closeReason);
      }
      CompletableFuture<Void> sent = link.send(ByteBuffer.wrap(message));
      awaitTaken(sent);
      lastSentNanos = System.nanoTime();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      finish("interrupted while sending");
      throw new SessionClosed(closeReason);
    } catch (ExecutionException e) {
      finish("the connection failed: " + e.getCause().getMessage());
      throw new SessionClosed(closeReason);
    } catch (TimeoutException e) {
      finish("the other side took nothing for " + seconds(timing.goneAfter()));
      throw new SessionClosed(closeReason);
    } finally {
      sendLock.unlock();
    }
  }

  /**
   * Waits until the link has taken a message. Bytes wait as long as it takes, as the liveness check ends the session
   * when the other side is no longer heard; anything else no longer than a silent link is kept. The end of the session ends
   * the wait, also when the link leaves what it was sending as it is.
   */
  private void awaitTaken(CompletableFuture<Void> sent)
      throws InterruptedException, ExecutionException, TimeoutException {
    long gone = timing.goneAfter().toNanos();
    long start = System.nanoTime();
    while (true) {
      long left = carriesBytes && hasOpened ? gone : gone - (System.nanoTime() - start);
      try {
        sent.get(Math.min(TimeUnit.SECONDS.toNanos(1), left), TimeUnit.NANOSECONDS);
        return;
      } catch (TimeoutException e) {
        if (state == State.CLOSED) {
          throw new SessionClosed(closeReason);
        }
        if (left <= TimeUnit.SECONDS.toNanos(1) && !(carriesBytes && hasOpened)) {
          throw e;
        }
      }
    }
  }

  /** Whatever is thrown, the next check comes: the scheduler would drop the task, and a silent side go unnoticed. */
  private void checkLiveness() {
    try {
      checkSilence();
    } catch (RuntimeException | Error e) {
      LOG.log(Level.WARNING, "bridge: a check for a silent other side failed; the next one goes on", e);
    }
  }

  private void checkSilence() {
    if (state == State.CLOSED) {
      return;
    }
    long now = System.nanoTime();
    long gone = timing.goneAfter().toNanos();
    if (askedNanos != 0 && state == State.HELLO && now - askedNanos > Math.min(gone / 2, ASK_LIMIT.toNanos())) {
      endApart(() -> close(PairingWords.notPaired(purpose, null)));
    } else if (state != State.OPEN && now - startedNanos > gone) {
      endApart(() -> finish("the handshake did not finish within " + seconds(timing.goneAfter())));
    } else if (!readerHeld && now - lastReceivedNanos > gone && now - patientUntilNanos > 0) {
      endApart(() -> finish("the other side is gone: nothing came for " + seconds(timing.goneAfter())));
    } else if (state == State.OPEN && now - lastSentNanos > timing.pingAfter().toNanos() && !sendLock.isLocked()) {
      // never written on this thread: on a link that takes nothing the ping waits, and this check must go on meanwhile
      // to notice the silence
      apart(this::ping);
    }
  }

  /**
   * Runs a task on the host's executor, or on a thread of its own.
   *
   * @param task the task
   * @return whether it was started
   */
  boolean apart(Runnable task) {
    return Apart.start(executor, task);
  }

  /** The scheduler's thread serves other sessions too: closing a link, and what a listener then does, may take time. */
  private void endApart(Runnable end) {
    if (ending.compareAndSet(false, true)) {
      Apart.startOrRun(executor, () -> {
        try {
          end.run();
        } finally {
          ending.set(false);
        }
      });
    }
  }

  /** One at a time: while a pong waits behind a send that is held back, the pings that come meanwhile get that one. */
  private void answerPing() {
    if (!pongWaiting.compareAndSet(false, true)) {
      return;
    }
    boolean started = apart(() -> {
      try {
        send(new Pong(Instant.now()));
      } catch (SessionClosed e) {
        // nothing to answer on
      } finally {
        pongWaiting.set(false);
      }
    });
    if (!started) {
      pongWaiting.set(false);
    }
  }

  private void ping() {
    if (sendLock.tryLock()) {
      try {
        send(new Ping(Instant.now()));
      } catch (SessionClosed e) {
        // finished already
      } finally {
        sendLock.unlock();
      }
    }
  }

  private static String seconds(java.time.Duration duration) {
    return duration.toMillis() % 1000 == 0 ? duration.toSeconds() + " s" : duration.toMillis() + " ms";
  }

  private void finish(String reason) {
    synchronized (stateLock) {
      if (state == State.CLOSED) {
        return;
      }
      state = State.CLOSED;
      closeReason = reason;
    }
    liveness.cancel(false);
    unpairingAnswered.complete(false);
    try {
      link.close(reason);
    } finally {
      boolean later;
      synchronized (stateLock) {
        // another thread is telling the listener that the session opened: it tells the closing next, in that order
        later = tellingOpened != null && tellingOpened != Thread.currentThread();
        closedMeanwhile = later;
      }
      if (!later) {
        tellClosed();
      }
    }
  }

  private void tellClosed() {
    try {
      listener.closed(this, closeReason);
    } finally {
      Runnable told;
      synchronized (stateLock) {
        over = true;
        told = whenOver;
      }
      if (told != null) {
        told.run();
      }
    }
  }

  /**
   * For what holds sessions: runs once the listener has heard that the session closed, or now if it has.
   *
   * @param told what to run
   */
  void whenOver(Runnable told) {
    synchronized (stateLock) {
      if (!over) {
        whenOver = told;
        return;
      }
    }
    told.run();
  }

  @Override
  public String toString() {
    Hello other = otherHello;
    return "Session[" + (connecting ? "connecting" : "listening") + ", " + state
        + (other == null ? "" : ", other side " + other.name()) + "]";
  }
}
