package com.modcron.bridge;

import com.modcron.bridge.internal.Declarations;
import com.modcron.bridge.internal.Delivery;
import com.modcron.bridge.internal.Intake;
import com.modcron.bridge.internal.Outbox;
import com.modcron.bridge.internal.PairingFile;
import com.modcron.bridge.internal.SeenIds;
import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Hop;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.Sizes;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.session.Acceptor;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.protocol.session.SessionClosed;
import com.modcron.bridge.protocol.session.SessionListener;
import com.modcron.bridge.protocol.session.Timing;
import java.net.URI;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * An app's side of a bridge to Modcron. The app listens; Modcron connects. Events go through an outbox on disk and are
 * delivered once, in order per name, even across a day offline; handlers take what Modcron sends; calls ask Modcron
 * and wait for its answer.
 *
 * <pre>{@code
 * Bridge bridge = Bridge.builder().name("investor-site").dataDir(Path.of("data/bridge"))
 *     .events(Signup.class).handlers(new Invites()).build();
 * bridge.send(new Signup(email, name, now));
 * Quote q = bridge.call("quote", request, Duration.ofSeconds(10), Quote.class);
 * }</pre>
 *
 * <p>The app's WebSocket endpoint hands each new connection to {@link #accept(Link)}. All methods are safe to call from
 * several threads.
 */
public final class Bridge implements AutoCloseable {
  /** The default largest message this side takes: 64 MiB. */
  public static final long DEFAULT_MAX_MESSAGE_BYTES = 64L << 20;
  /** The default window: 4 MiB. */
  public static final long DEFAULT_WINDOW_BYTES = 4L << 20;
  /** The default most events waiting in the outbox. */
  public static final int DEFAULT_OUTBOX_MESSAGES = 10_000;
  /** The default most bytes waiting in the outbox: 100 MiB. */
  public static final long DEFAULT_OUTBOX_BYTES = 100L << 20;

  /**
   * Why the bridge is down while the other side's key is refused: the other side may have unpaired while this app was
   * away. A refused key never unpairs this side, or anyone who can reach it could.
   */
  static final String NOT_RECOGNISED =
      "the other side does not recognise this pairing; if it was unpaired there, make a new pairing code";

  private static final Logger LOG = Logger.getLogger(Bridge.class.getName());
  private static final long OUTBOX_SEGMENT_BYTES = 16L << 20;

  private final String name;
  private final Clock clock;
  private final SecureRandom random;
  private final Timing timing;
  private final JsonMapper mapper = FrameCodec.mapper();
  private final Declarations declarations;
  private final PairingFile pairing;
  private final Outbox outbox;
  private final SeenIds seen;
  private final Delivery delivery;
  private final Intake intake;
  private final ScheduledExecutorService scheduler;
  private final ExecutorService handlerThreads;
  private final Hello hello;
  private final List<BridgeListener> listeners = new CopyOnWriteArrayList<>();
  private final AtomicLong sent = new AtomicLong();
  private final AtomicLong failed = new AtomicLong();
  private final AtomicLong received = new AtomicLong();
  private final AtomicLong repeats = new AtomicLong();
  private static final String STOPPING = "the app is stopping";
  private static final String NOT_CONNECTED_YET = "not connected yet";
  private static final String REPLACED = "replaced by a newer connection";
  private static final String PAIRING_ENDED = "the pairing this connection was made with has ended here";
  /** For a connection closed at once: nobody is told of it. */
  private static final SessionListener NOBODY = new SessionListener() {
    @Override
    public void opened(Session session, Hello other) {}

    @Override
    public void frame(Session session, Frame frame) {}

    @Override
    public void chunk(Session session, Chunk chunk) {}

    @Override
    public void closed(Session session, String reason) {}
  };
  private final Object stateLock = new Object();
  private Session current;
  private final Acceptor acceptor;
  /** The connection {@link #unpair} is closing: its keys go as it closes, also when its bye could not be said. */
  private volatile Session unpairing;
  /** Set by {@link #close}: a connection that opens after it is closed at once (under {@code stateLock}). */
  private boolean closed;
  /**
   * Held while listeners are told up or down, so that what they hear keeps the order it happened in (taken before
   * {@code stateLock}, never inside it).
   */
  private final Object tellLock = new Object();
  /**
   * The connection listeners were last told is up, or null once they were told down (written under {@code tellLock} and
   * {@code stateLock}, read under either).
   */
  private Session toldUp;
  /** How many listeners, from the first, have been told {@code toldUp} is up (under {@code tellLock}). */
  private int toldUpTo;
  private Instant since;
  private String reason;

  private Bridge(Builder builder) {
    this.name = Objects.requireNonNull(builder.name, "a bridge needs a name");
    Path dataDir = Objects.requireNonNull(builder.dataDir, "a bridge needs a data folder");
    this.clock = builder.clock;
    this.random = builder.random;
    this.timing = builder.timing;
    this.declarations = new Declarations();
    for (Class<?> type : builder.events) {
      declarations.addEvent(type);
    }
    for (Object target : builder.handlers) {
      if (declarations.addHandlers(target) == 0) {
        throw new IllegalArgumentException(target.getClass().getName() + " has no @BridgeHandler methods");
      }
    }
    this.scheduler = Executors.newScheduledThreadPool(2, Thread.ofPlatform().daemon().name("modcron-bridge-", 0)
        .factory());
    this.handlerThreads = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("modcron-bridge-handler-", 0)
        .factory());
    this.pairing = PairingFile.open(dataDir.resolve("pairing.json"), name, clock, random);
    this.outbox = Outbox.open(dataDir.resolve("outbox"), builder.outboxMessages, builder.outboxBytes,
        OUTBOX_SEGMENT_BYTES);
    this.seen = SeenIds.open(dataDir.resolve("seen"), clock.instant());
    this.hello = new Hello(com.modcron.bridge.protocol.session.Session.PROTOCOL_VERSION, Kind.APP,
        pairing.sideId(), name, "modcron-bridge-java/" + version(), builder.maxMessageBytes, builder.windowBytes,
        null);
    this.delivery = new Delivery(outbox, clock, scheduler, new Delivery.Callbacks() {
      @Override
      public void taken(UUID id) {
        sent.incrementAndGet();
      }

      @Override
      public void failed(UUID id, String to, String words) {
        failed.incrementAndGet();
        for (BridgeListener listener : listeners) {
          listener.givenUp(id, to, words);
        }
      }
    }, builder.firstBusyWait);
    this.intake = new Intake(seen, declarations, outbox, dataDir.resolve("incoming"), clock, mapper, handlerThreads,
        builder.maxMessageBytes, new Intake.Callbacks() {
          @Override
          public void received(UUID id) {
            received.incrementAndGet();
          }

          @Override
          public void repeat(UUID id) {
            repeats.incrementAndGet();
          }

          @Override
          public boolean answer(Frame.Answer answer, List<Path> files) {
            return delivery.answer(answer, files);
          }

          @Override
          public void answerQueued(Outbox.Entry entry) {
            delivery.add(entry);
          }
        });
    this.acceptor = new Acceptor(link -> Session.listening(link, pairing, sessionListener, hello, timing, scheduler,
        random));
    this.since = clock.instant();
    this.reason = pairing.isPaired() ? NOT_CONNECTED_YET : "not paired";
    var unused = scheduler.scheduleWithFixedDelay(() -> seen.expire(clock.instant()), 10, 10, TimeUnit.MINUTES);
  }

  /** {@return a builder} */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Sends an event: it goes into the outbox, on disk before this returns, and is delivered once, in order with the
   * other events of its name, whenever Modcron is connected and takes the name.
   *
   * @param event a record annotated {@link BridgeEvent}
   * @param attachments files to send with it, copied into the outbox before this returns: changing or deleting them
   *     afterwards does not stop the send
   * @return the event's message id
   * @throws BridgeOutboxFull if the outbox holds its most messages or bytes
   */
  public UUID send(Object event, Attachment... attachments) {
    Declarations.Event declared = eventOf(event);
    UUID id = UUID.randomUUID();
    Frame.Msg msg = new Frame.Msg(id, declared.name(), false, null, mapper.valueToTree(event), null, null,
        UUID.randomUUID().toString(), List.of(hop("event " + declared.name())), null);
    FrameCodec.requireJsonWithinLimit(msg, "the event");
    List<Outbox.AttachmentSource> sources = new ArrayList<>();
    for (Attachment attachment : attachments) {
      checkSize(attachment);
      sources.add(new Outbox.AttachmentSource(attachment.name(), attachment.contentType(), attachment.file()));
    }
    Outbox.Entry entry;
    try {
      entry = outbox.append(msg, sources, clock.instant());
    } catch (Outbox.Full e) {
      BridgeStatus status = status();
      throw new BridgeOutboxFull(e.getMessage() + (status.isUp() ? ""
          : "; " + otherSideName() + " away since " + status.since()));
    }
    delivery.add(entry);
    return id;
  }

  /**
   * Calls a name on the other side and waits for its answer. Attachments on the answer are not kept (a warning says
   * so); use {@link #callForAnswer} when the answer may carry files. Ordering is as for {@link #callForAnswer}.
   *
   * @param <T> the answer's type
   * @param to the name (a Bridge In with a reply connector, on the Modcron side)
   * @param request the request, written as JSON
   * @param timeout how long to wait; a call not acknowledged by then is withdrawn and never handed on
   * @param answerType the answer's type, read from JSON ({@code Void.class} for none)
   * @param attachments files to send with the call. A file is opened when the call is sent; deleting it afterwards does
   *     not stop the send. It must not be changed while it is sent, which may go on after the call has timed out
   * @return the answer
   * @throws BridgeOffline if the other side is not connected
   * @throws BridgeRefused if nothing takes the name, or the other side refused or failed, in its words
   * @throws BridgeTimedOut if no answer came in time
   */
  public <T> T call(String to, Object request, Duration timeout, Class<T> answerType, Attachment... attachments) {
    ReceivedAnswer<T> answer = callForAnswer(to, request, timeout, answerType, attachments);
    if (!answer.attachments().isEmpty()) {
      LOG.log(Level.WARNING, "bridge: the answer to ''{0}'' carried {1} attachments, not kept: use callForAnswer",
          new Object[] {to, answer.attachments().size()});
      for (ReceivedAttachment attachment : answer.attachments()) {
        try {
          java.nio.file.Files.deleteIfExists(attachment.file());
        } catch (java.io.IOException e) {
          LOG.log(Level.FINE, "deleting an answer's attachment", e);
        }
      }
    }
    return answer.value();
  }

  /**
   * Calls a name on the other side and waits for its answer, with the answer's attachments.
   *
   * <p>A call is not part of the order of events: to the same name, events still waiting in the outbox go first,
   * even ones sent after the call started (the call waits behind them, within its timeout).
   *
   * @param <T> the answer's type
   * @param to the name (a Bridge In with a reply connector, on the Modcron side)
   * @param request the request, written as JSON
   * @param timeout how long to wait; a call not acknowledged by then is withdrawn and never handed on
   * @param answerType the answer's type, read from JSON ({@code Void.class} for none)
   * @param attachments files to send with the call. A file is opened when the call is sent; deleting it afterwards does
   *     not stop the send. It must not be changed while it is sent, which may go on after the call has timed out
   * @return the answer's value and attachments (the attachments' files are the caller's to move or delete)
   * @throws BridgeOffline if the other side is not connected
   * @throws BridgeRefused if nothing takes the name, or the other side refused or failed, in its words
   * @throws BridgeTimedOut if no answer came in time
   */
  public <T> ReceivedAnswer<T> callForAnswer(String to, Object request, Duration timeout, Class<T> answerType,
      Attachment... attachments) {
    for (Attachment attachment : attachments) {
      checkSize(attachment);
    }
    Session session;
    synchronized (stateLock) {
      session = current;
    }
    if (session == null || !session.isOpen()) {
      String unpaired = unpairedWords();
      if (unpaired != null) {
        throw new BridgeOffline(unpaired + ": cannot call '" + to + "'");
      }
      throw new BridgeOffline(otherSideName() + " is offline" + (reason == null ? "" : " (" + reason + ")")
          + ": cannot call '" + to + "'");
    }
    Frame.Offers offers = delivery.lastOffers();
    if (offers != null && !offers.takes(to)) {
      throw new BridgeRefused(otherSideName() + " has nothing that takes '" + to + "'");
    }
    List<Frame.AttachmentInfo> infos = new ArrayList<>();
    List<Path> files = new ArrayList<>();
    for (Attachment attachment : attachments) {
      infos.add(describe(attachment));
      files.add(attachment.file());
    }
    Frame.Msg msg = new Frame.Msg(UUID.randomUUID(), to, true, timeout.toMillis(), mapper.valueToTree(request),
        null, null, UUID.randomUUID().toString(), List.of(hop("call " + to)), infos);
    FrameCodec.requireJsonWithinLimit(msg, "the call");
    Delivery.Answered answered;
    try {
      answered = delivery.call(msg, files, timeout).get(timeout.toMillis() + 10_000, TimeUnit.MILLISECONDS);
    } catch (ExecutionException e) {
      if (e.getCause() instanceof BridgeException bridgeException) {
        throw bridgeException;
      }
      throw new IllegalStateException(e.getCause());
    } catch (TimeoutException e) {
      throw new BridgeTimedOut("no answer within " + Delivery.timeLimit(timeout), false);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new BridgeTimedOut("interrupted while waiting for the answer", false);
    }
    Frame.Answer answer = answered.answer();
    List<ReceivedAttachment> received = new ArrayList<>();
    for (int i = 0; i < answer.attachments().size(); i++) {
      Frame.AttachmentInfo info = answer.attachments().get(i);
      received.add(new ReceivedAttachment(info.name(), info.contentType(), info.size(), info.sha256(),
          answered.files().get(i)));
    }
    if (answer.error() != null) {
      throw new BridgeRefused(answer.error());
    }
    if (answerType == Void.class || answerType == void.class) {
      return new ReceivedAnswer<>(null, received);
    }
    try {
      // Not treeToValue: its signature changed in Jackson 3.1 (and the old one is deprecated), so code compiled
      // against 3.1 fails on 3.0. readValue(JsonNode) is the same in both.
      return new ReceivedAnswer<>(mapper.readerFor(answerType).readValue(answer.payload()), received);
    } catch (JacksonException e) {
      throw new BridgeRefused("the answer does not fit " + answerType.getSimpleName() + ": "
          + e.getOriginalMessage());
    }
  }

  /**
   * Refuses, in words, an attachment the protocol cannot carry (4 GiB or more), before any of it is read; the size is
   * checked again where it is measured, for a file that grows meanwhile.
   */
  private static void checkSize(Attachment attachment) {
    long size;
    try {
      size = java.nio.file.Files.size(attachment.file());
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException("cannot read the attachment " + attachment.name(), e);
    }
    if (size > Frame.AttachmentInfo.MAX_SIZE) {
      throw new IllegalArgumentException("the attachment " + attachment.name() + " is " + Sizes.exact(size)
          + "; an attachment is at most 4 GB less one byte (" + Sizes.exact(Frame.AttachmentInfo.MAX_SIZE) + ")");
    }
  }

  private static Frame.AttachmentInfo describe(Attachment attachment) {
    try (java.io.InputStream in = java.nio.file.Files.newInputStream(attachment.file())) {
      java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
      byte[] buffer = new byte[64 * 1024];
      long size = 0;
      int n;
      while ((n = in.read(buffer)) > 0) {
        digest.update(buffer, 0, n);
        size += n;
      }
      if (size > Frame.AttachmentInfo.MAX_SIZE) {
        // grown past the limit since it was checked: refused here, where its size is measured
        throw new IllegalArgumentException("the attachment " + attachment.name() + " is " + Sizes.exact(size)
            + "; an attachment is at most 4 GB less one byte (" + Sizes.exact(Frame.AttachmentInfo.MAX_SIZE) + ")");
      }
      return new Frame.AttachmentInfo(attachment.name(), attachment.contentType(), size,
          java.util.HexFormat.of().formatHex(digest.digest()));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException("cannot read the attachment " + attachment.name(), e);
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * {@return how the bridge is now} While a newer connection replaces one that is still open, this says {@code DOWN} for
   * as long as listeners are being told that the older one is down.
   */
  public BridgeStatus status() {
    synchronized (stateLock) {
      BridgeStatus.State state;
      if (pairing.isPaired()) {
        // not before the listeners are told: whoever reads UP here may count on a down to come. While a newer
        // connection replaces the one they were told of, it stays UP until they are told that one is down
        state = current != null && current.isOpen() && toldUp != null ? BridgeStatus.State.UP
            : BridgeStatus.State.DOWN;
      } else {
        state = pairing.isPairing() ? BridgeStatus.State.PAIRING : BridgeStatus.State.UNPAIRED;
      }
      BridgeStatus.OtherSide other = null;
      if (current != null && current.otherHello() != null) {
        Hello h = current.otherHello();
        other = new BridgeStatus.OtherSide(h.kind() == null ? null : h.kind().wire(), h.name(), h.id());
      } else if (pairing.otherName() != null) {
        other = new BridgeStatus.OtherSide(null, pairing.otherName(), null);
      }
      Frame.Offers offers = delivery.lastOffers();
      BridgeStatus.Counts counts = new BridgeStatus.Counts(outbox.waitingMessages(), sent.get(), failed.get(),
          received.get(), repeats.get());
      PairingFile.Unpaired unpaired = state == BridgeStatus.State.UNPAIRED ? pairing.unpaired() : null;
      if (unpaired != null) {
        return new BridgeStatus(state, other, unpaired.at(), unpairedWords(unpaired.by(), counts.waiting()), counts,
            offers == null ? List.of() : offers.takes());
      }
      return new BridgeStatus(state, other, since, state == BridgeStatus.State.UP ? null : reason, counts,
          offers == null ? List.of() : offers.takes());
    }
  }

  /** {@return the words for an unpaired app (by itself or by the other side), or null when it was not unpaired} */
  private String unpairedWords() {
    BridgeStatus status = status();
    return status.state() == BridgeStatus.State.UNPAIRED && pairing.unpaired() != null ? status.reason() : null;
  }

  /**
   * The words for an unpaired app, with what waits in its outbox for the next pairing.
   *
   * @param by the other side's name when it unpaired this app, or null when the app unpaired itself
   * @param waiting events waiting
   * @return the words
   */
  static String unpairedWords(String by, long waiting) {
    String words = (by == null ? "Unpaired here" : "'" + by + "' unpaired this app")
        + ": make a new pairing code to pair again";
    if (waiting == 1) {
      return words + "; 1 event waits to be sent after you pair again";
    }
    return waiting > 1 ? words + "; " + waiting + " events wait to be sent after you pair again" : words;
  }

  /**
   * Makes a pairing code for Modcron to paste (this side is the maker). Ends the current pairing, if any.
   *
   * @param address the WebSocket address where Modcron reaches this app, e.g. {@code wss://example.com/modcron-bridge}
   * @return the code; show {@link PairingCode#text()} to the person pairing
   */
  public PairingCode newPairingCode(URI address) {
    PairingCode code = pairing.make(address);
    dropSession("a new pairing code was made here");
    return code;
  }

  /**
   * Takes a pairing code made in Modcron (this side is the paster). Ends the current pairing, if any. Taking the same
   * code again does nothing, so a code kept in a setting pairs once.
   *
   * @param code the code as pasted
   * @throws IllegalArgumentException with words, if it is not a code, is damaged or has expired
   */
  public void pairWith(String code) {
    if (pairing.paste(PairingCode.parse(code))) {
      dropSession("a pairing code was pasted here");
    }
  }

  /**
   * Forgets the other side. When it is connected it is told first ({@code bye} with {@code unpaired}), so that it
   * unpairs too; then the keys go. A connection after this is refused ("not paired"). Events keep waiting in the
   * outbox for the next pairing.
   */
  public void unpair() {
    Session session;
    synchronized (stateLock) {
      session = current;
    }
    if (session != null) {
      // the keys go as the session closes (see closed), before anyone hears it is down
      unpairing = session;
      sayUnpaired(session);
    }
    if (session == null || !session.saidUnpaired()) {
      pairing.unpair();
    } else {
      // said, and the session may have closed on another thread before the flag was there: the keys go here then,
      // only while they are still this session's, so a pairing made since is never touched
      pairing.unpairIfStillPinned(session.otherStaticKey());
    }
    // a connection that opened since the look above: one that opens only after this look finds its key gone itself
    // (see opened), so one of the two always tells the other side
    Session openedSince;
    synchronized (stateLock) {
      openedSince = current;
    }
    if (openedSince != null && !pairing.isPinned(openedSince.otherStaticKey())) {
      sayUnpaired(openedSince);
    }
  }

  /** Says it and closes at once: a bridge has no use for the answer, and the other side learns it later in any case. */
  private void sayUnpaired(Session session) {
    String words = unpairedHereWords();
    session.closeUnpaired(words);
    session.close(words);
  }

  private String unpairedHereWords() {
    return "unpaired by " + name + ": make a new pairing code to pair again";
  }

  /**
   * Takes a new WebSocket connection from Modcron. The endpoint passes each binary message that arrives on it to the
   * returned session's {@link Session#received}, and its closing to {@link Session#linkClosed}.
   *
   * @param link the connection
   * @return the session to feed
   */
  public Session accept(Link link) {
    synchronized (stateLock) {
      // under the lock, close() cannot stop the scheduler that the session's liveness checks need meanwhile
      if (!closed) {
        return acceptor.accept(link);
      }
    }
    // the web server still takes connections while the app stops: close each at once, as a stopping app would, on a
    // scheduler of its own (the bridge's has stopped) that ends with it, and tell nobody
    ScheduledThreadPoolExecutor once = new ScheduledThreadPoolExecutor(0);
    try {
      Session session = Session.listening(link, pairing, NOBODY, hello, timing, once, random);
      session.close(STOPPING);
      return session;
    } finally {
      once.shutdownNow();
    }
  }

  /**
   * Adds handlers after the start, and tells Modcron what this side now takes.
   *
   * @param targets objects with {@link BridgeHandler} methods
   */
  public void addHandlers(Object... targets) {
    for (Object target : targets) {
      if (declarations.addHandlers(target) == 0) {
        throw new IllegalArgumentException(target.getClass().getName() + " has no @BridgeHandler methods");
      }
    }
    sendOffers();
  }

  /**
   * Adds event types after the start, and tells Modcron what this side now sends.
   *
   * @param types records annotated {@link BridgeEvent}
   */
  public void addEvents(Class<?>... types) {
    for (Class<?> type : types) {
      declarations.addEvent(type);
    }
    sendOffers();
  }

  /**
   * Adds a listener.
   *
   * @param listener told when Modcron comes and goes, and when a message is given up
   */
  public void addListener(BridgeListener listener) {
    listeners.add(listener);
  }

  /** {@return this side's name} */
  public String name() {
    return name;
  }

  /** {@return the most bytes that have been unacknowledged in flight at once, since the start} */
  public long highestInFlightBytes() {
    return delivery.highestInFlightBytes();
  }

  /** Closes the connection and the files. Events still waiting stay in the outbox for the next start. */
  @Override
  public void close() {
    synchronized (stateLock) {
      closed = true;
    }
    dropSession(STOPPING);
    // those whose handshake is still under way too
    acceptor.close(STOPPING);
    delivery.close();
    intake.close();
    handlerThreads.shutdown();
    try {
      if (!handlerThreads.awaitTermination(10, TimeUnit.SECONDS)) {
        LOG.warning("bridge: handlers still running at close");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    scheduler.shutdownNow();
    outbox.close();
    seen.close();
  }

  private void dropSession(String why) {
    Session session;
    synchronized (stateLock) {
      session = current;
    }
    if (session != null) {
      session.close(why);
    }
  }

  private Declarations.Event eventOf(Object event) {
    Objects.requireNonNull(event, "event");
    Frame.Offers before = declarations.offers();
    Declarations.Event declared = declarations.event(event.getClass());
    if (declarations.offers().sends().size() != before.sends().size()) {
      sendOffers();
    }
    return declared;
  }

  private void sendOffers() {
    Session session;
    synchronized (stateLock) {
      session = current;
    }
    if (session != null && session.isOpen()) {
      try {
        session.send(declarations.offers());
      } catch (SessionClosed e) {
        // sent again on the next connection
      }
    }
  }

  private Hop hop(String node) {
    return new Hop(pairing.sideId(), name, Kind.APP, node, clock.instant());
  }

  private String otherSideName() {
    String other = pairing.otherName();
    return other == null ? "Modcron" : other;
  }

  private static String version() {
    String version = Bridge.class.getPackage().getImplementationVersion();
    return version == null ? "dev" : version;
  }

  /** Tells the listeners that heard the last up, under {@code tellLock}, once {@code toldUp} is null. */
  private void tellDown() {
    BridgeStatus status = status();
    int left = toldUpTo;
    for (BridgeListener listener : listeners) {
      if (left-- == 0) {
        break;
      }
      listener.down(status);
    }
  }

  private final SessionListener sessionListener = new SessionListener() {
    @Override
    public void opened(Session session, Hello other) {
      Session previous;
      boolean afterClose;
      boolean pairingEnded;
      boolean endedAlready;
      synchronized (stateLock) {
        afterClose = closed;
        // its key was checked at the handshake: the app may have unpaired, or made or pasted a code, since
        pairingEnded = !pairing.isPinned(session.otherStaticKey());
        previous = current;
        // ended just as it opened: its closing may have been told already, and it must not take the place of another
        endedAlready = session.isClosed();
        if (!afterClose && !pairingEnded && !endedAlready) {
          current = session;
          if (toldUp == null) {
            // still down as the status says it, until the listeners are told
            since = clock.instant();
            reason = NOT_CONNECTED_YET;
          }
        }
      }
      if (afterClose) {
        // its handshake finished after close(): it never becomes this bridge's connection, and nobody hears "up"
        session.close(STOPPING);
        return;
      }
      if (pairingEnded) {
        // never this bridge's connection, and nobody hears "up"
        if (pairing.unpaired() != null) {
          sayUnpaired(session);
        } else {
          session.close(PAIRING_ENDED);
        }
        return;
      }
      if (endedAlready) {
        return;
      }
      if (previous != null && previous != session) {
        previous.close(REPLACED);
      }
      delivery.attach(session);
      try {
        session.send(declarations.offers());
      } catch (SessionClosed e) {
        return;
      }
      synchronized (tellLock) {
        boolean replaces;
        synchronized (stateLock) {
          // closed or replaced meanwhile: whoever did that tells the down of what listeners heard of
          if (closed || current != session) {
            return;
          }
          replaces = toldUp != null;
          if (replaces) {
            toldUp = null;
            since = clock.instant();
            reason = REPLACED;
          }
        }
        if (replaces) {
          // each up has its down, also when the bridge was never without a connection
          tellDown();
        }
        synchronized (stateLock) {
          // looked at again, as a listener may have closed the bridge in its down. Closed or replaced meanwhile: its
          // down may have been said already, and must not be followed by up
          if (closed || current != session) {
            return;
          }
          toldUp = session;
          since = clock.instant();
          reason = null;
        }
        toldUpTo = 0;
        BridgeStatus status = status();
        for (BridgeListener listener : listeners) {
          // a listener may close the bridge in its up: the rest never hear up; down went only to those that did
          if (toldUp != session) {
            break;
          }
          toldUpTo++;
          listener.up(status);
        }
      }
    }

    @Override
    public void frame(Session session, Frame frame) {
      switch (frame) {
        case Frame.Ack ack -> delivery.ack(session, ack);
        case Frame.Offers offers -> delivery.offers(offers);
        case Frame.Msg msg -> intake.frame(session, msg);
        case Frame.Answer answer -> intake.frame(session, answer);
        case Frame.Withdraw withdraw -> intake.frame(session, withdraw);
        default -> LOG.log(Level.FINE, "bridge: ignored {0}", frame);
      }
    }

    @Override
    public void refused(Session session, UUID id, SessionListener.Refusal refusal) {
      intake.refused(session, id, refusal.result(), refusal.words());
    }

    @Override
    public void chunk(Session session, Chunk chunk) {
      intake.chunk(session, chunk);
    }

    @Override
    public void closed(Session session, String closeReason) {
      intake.closed(session);
      // said over the open session of the pinned key: unpair too, keeping the outbox for the next pairing
      if (session.otherSideUnpaired()) {
        pairing.unpairIfPinned(session.otherStaticKey());
      }
      if (session.saidUnpaired() || session == unpairing) {
        // only while they are still this session's: unpair() may have dropped them already, and a new pairing been made
        pairing.unpairIfStillPinned(session.otherStaticKey());
      }
      // a refused key while paired: perhaps unpaired over there while this app was away, but never taken as that
      String why = session.refusedOtherKey() && pairing.isPaired() ? NOT_RECOGNISED : closeReason;
      boolean wasCurrent;
      synchronized (stateLock) {
        wasCurrent = current == session;
        if (wasCurrent) {
          current = null;
          since = clock.instant();
          reason = why;
        } else if (current == null) {
          reason = why;
        }
      }
      if (wasCurrent) {
        delivery.detach(session);
      }
      synchronized (tellLock) {
        boolean down;
        synchronized (stateLock) {
          // only when listeners heard up, and only after they heard it: when what they heard of ended, also if the next
          // connection is here already; or when no connection is left, as the last one may have replaced what they
          // heard of and ended before they were told of it
          down = toldUp != null && (current == null || (wasCurrent && toldUp == session));
          if (down) {
            toldUp = null;
          }
        }
        if (down) {
          tellDown();
        }
      }
    }
  };

  /** Builds a {@link Bridge}. */
  public static final class Builder {
    private String name;
    private Path dataDir;
    private Clock clock = Clock.systemUTC();
    private SecureRandom random = new SecureRandom();
    private Timing timing = Timing.PROTOCOL;
    private long maxMessageBytes = DEFAULT_MAX_MESSAGE_BYTES;
    private long windowBytes = DEFAULT_WINDOW_BYTES;
    private int outboxMessages = DEFAULT_OUTBOX_MESSAGES;
    private long outboxBytes = DEFAULT_OUTBOX_BYTES;
    private Duration firstBusyWait = Duration.ofSeconds(1);
    private final List<Class<?>> events = new ArrayList<>();
    private final List<Object> handlers = new ArrayList<>();

    private Builder() {}

    /**
     * Sets the app's name, as Modcron shows it.
     *
     * @param name the name
     * @return this builder
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * Sets the folder for the outbox, the ids seen and the keys.
     *
     * @param dataDir the folder
     * @return this builder
     */
    public Builder dataDir(Path dataDir) {
      this.dataDir = dataDir;
      return this;
    }

    /**
     * Declares event types (records annotated {@link BridgeEvent}); others are added when first sent.
     *
     * @param types the records
     * @return this builder
     */
    public Builder events(Class<?>... types) {
      events.addAll(List.of(types));
      return this;
    }

    /**
     * Adds objects with {@link BridgeHandler} methods.
     *
     * @param targets the objects
     * @return this builder
     */
    public Builder handlers(Object... targets) {
      handlers.addAll(List.of(targets));
      return this;
    }

    /**
     * Sets the outbox's bounds (default 10,000 messages or 100 MiB).
     *
     * @param messages most events waiting
     * @param bytes most bytes waiting
     * @return this builder
     */
    public Builder outboxLimits(int messages, long bytes) {
      this.outboxMessages = messages;
      this.outboxBytes = bytes;
      return this;
    }

    /**
     * Sets the largest message this side takes (default 64 MiB).
     *
     * @param bytes the size
     * @return this builder
     */
    public Builder maxMessageBytes(long bytes) {
      this.maxMessageBytes = bytes;
      return this;
    }

    /**
     * Sets the window this side asks for (default 4 MiB).
     *
     * @param bytes the size
     * @return this builder
     */
    public Builder windowBytes(long bytes) {
      this.windowBytes = bytes;
      return this;
    }

    /**
     * Sets the clock (for tests that speed time up).
     *
     * @param clock the clock
     * @return this builder
     */
    public Builder clock(Clock clock) {
      this.clock = clock;
      return this;
    }

    /**
     * Sets the random source for keys and tokens.
     *
     * @param random the source
     * @return this builder
     */
    public Builder random(SecureRandom random) {
      this.random = random;
      return this;
    }

    /**
     * Sets the liveness times (default the protocol's 15 s and 45 s).
     *
     * @param timing the times
     * @return this builder
     */
    public Builder timing(Timing timing) {
      this.timing = timing;
      return this;
    }

    /**
     * Sets the first wait after the other side answers {@code busy} (default the protocol's 1 s).
     *
     * @param wait the wait
     * @return this builder
     */
    public Builder firstBusyWait(Duration wait) {
      this.firstBusyWait = wait;
      return this;
    }

    /** {@return the bridge, its outbox and ids seen read back from the data folder} */
    public Bridge build() {
      return new Bridge(this);
    }
  }
}
