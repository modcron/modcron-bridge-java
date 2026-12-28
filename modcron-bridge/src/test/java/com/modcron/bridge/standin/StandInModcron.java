package com.modcron.bridge.standin;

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
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.protocol.session.SessionClosed;
import com.modcron.bridge.protocol.session.SessionListener;
import com.modcron.bridge.protocol.session.Timing;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import tools.jackson.databind.JsonNode;

/**
 * A stand-in for a Modcron server, for tests: the connecting side. It pairs with a code, takes the app's events and
 * calls with its "flows" (an object with {@code @BridgeHandler} methods, standing for Bridge In nodes), sends to the
 * app's handlers and calls them (Bridge Out and Bridge Call), and keeps its queue and the ids it took on disk, so it
 * can be stopped and started again from its files.
 */
public final class StandInModcron implements AutoCloseable {
  private final String name;
  private final Wire wire;
  private final Clock clock;
  private final Timing timing;
  private final SecureRandom random = new SecureRandom();
  private final Declarations flows = new Declarations();
  private final PairingFile pairing;
  private final Outbox outbox;
  private final SeenIds seen;
  private final Delivery delivery;
  private final Intake intake;
  private final ScheduledExecutorService scheduler;
  private final ExecutorService flowThreads;
  private volatile Hello hello;
  private final List<String> closeReasons = new CopyOnWriteArrayList<>();
  private final AtomicLong taken = new AtomicLong();
  private volatile String answerBusyTo;
  private volatile java.util.function.Function<byte[], SessionListener.Refusal> beforeRead = json -> null;
  private final AtomicLong busyAnswered = new AtomicLong();
  private final java.util.Map<UUID, Integer> chunks = new java.util.concurrent.ConcurrentHashMap<>();
  private volatile String takenAtOnce;
  private volatile String takenWhenWithdrawn;
  private final Set<UUID> toTakeWhenWithdrawn = ConcurrentHashMap.newKeySet();
  private volatile Session current;
  private final List<Frame.Ack> acksSeen = new java.util.concurrent.CopyOnWriteArrayList<>();
  private volatile CompletableFuture<Hello> up = new CompletableFuture<>();

  /** How a stand-in is made. */
  public record Settings(String name, Path dataDir, Clock clock, Timing timing, long windowBytes,
      long maxMessageBytes, Duration firstBusyWait, int protocolVersion) {
    /** {@return settings with the protocol's defaults} */
    public static Settings of(String name, Path dataDir) {
      return new Settings(name, dataDir, Clock.systemUTC(), Timing.PROTOCOL, 4L << 20, 64L << 20,
          Duration.ofMillis(100), Session.PROTOCOL_VERSION);
    }

    /** {@return these settings with another window} */
    public Settings window(long bytes) {
      return new Settings(name, dataDir, clock, timing, bytes, maxMessageBytes, firstBusyWait, protocolVersion);
    }

    /** {@return these settings with another largest message} */
    public Settings maxMessage(long bytes) {
      return new Settings(name, dataDir, clock, timing, windowBytes, bytes, firstBusyWait, protocolVersion);
    }

    /** {@return these settings with another clock} */
    public Settings clock(Clock newClock) {
      return new Settings(name, dataDir, newClock, timing, windowBytes, maxMessageBytes, firstBusyWait,
          protocolVersion);
    }

    /** {@return these settings with other liveness times} */
    public Settings timing(Timing newTiming) {
      return new Settings(name, dataDir, clock, newTiming, windowBytes, maxMessageBytes, firstBusyWait,
          protocolVersion);
    }

    /** {@return these settings speaking another protocol version} */
    public Settings protocol(int version) {
      return new Settings(name, dataDir, clock, timing, windowBytes, maxMessageBytes, firstBusyWait, version);
    }
  }

  /**
   * Starts a stand-in from its files (or fresh).
   *
   * @param settings how
   * @param wire how it reaches the app
   * @param flowHandlers objects with {@code @BridgeHandler} methods: what it takes
   */
  public StandInModcron(Settings settings, Wire wire, Object... flowHandlers) {
    this.name = settings.name();
    this.wire = wire;
    this.clock = settings.clock();
    this.timing = settings.timing();
    for (Object handlers : flowHandlers) {
      flows.addHandlers(handlers);
    }
    Path dir = settings.dataDir();
    this.scheduler = Executors.newScheduledThreadPool(2);
    this.flowThreads = Executors.newVirtualThreadPerTaskExecutor();
    this.pairing = PairingFile.open(dir.resolve("pairing.json"), name, clock, random);
    this.outbox = Outbox.open(dir.resolve("queue"), Integer.MAX_VALUE, Long.MAX_VALUE, 16L << 20);
    this.seen = SeenIds.open(dir.resolve("seen"), clock.instant());
    this.hello = new Hello(settings.protocolVersion(), Kind.SERVER, pairing.sideId(), name, "stand-in/1",
        settings.maxMessageBytes(), settings.windowBytes(), null);
    this.delivery = new Delivery(outbox, clock, scheduler, new Delivery.Callbacks() {
      @Override
      public void taken(UUID id) {
        taken.incrementAndGet();
      }

      @Override
      public void failed(UUID id, String to, String words) {
        closeReasons.add("failed " + id + ": " + words);
      }
    }, settings.firstBusyWait());
    this.intake = new Intake(seen, flows, outbox, dir.resolve("incoming"), clock, FrameCodec.mapper(), flowThreads,
        settings.maxMessageBytes(), new Intake.Callbacks() {
          @Override
          public void received(UUID id) {
            // counted by the flows themselves
          }

          @Override
          public void repeat(UUID id) {
            // nothing to count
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
  }

  /**
   * Pastes a code the app made.
   *
   * @param code the code text
   */
  public void paste(String code) {
    pairing.paste(PairingCode.parse(code));
  }

  /** {@return a code for the app to paste (this side connects, so the code has no address)} */
  public PairingCode makeCode() {
    return pairing.make(null);
  }

  /** {@return whether the stand-in holds a pinned key} */
  public boolean isPaired() {
    return pairing.isPaired();
  }

  /** Forgets the app's key without saying so, as when it unpairs while the app is away. */
  public void unpair() {
    pairing.unpair();
  }

  /**
   * Unpairs as Modcron's Unpair does while connected: says so over the open session ({@code bye} with
   * {@code unpaired}), then forgets the app's key. It keeps dialling with its new key, as an older Modcron would.
   */
  public void unpairAndSaySo() {
    Session session = current;
    if (session != null) {
      session.closeUnpaired("unpaired by " + name + ": make a new pairing code to pair again");
    }
    if (session == null || !session.saidUnpaired()) {
      pairing.unpair();
    } else {
      pairing.unpairIfStillPinned(session.otherStaticKey());
    }
  }

  /** For a test, before {@link #start}: says no name in its {@code hello}, as the protocol allows. */
  public void sayNoName() {
    Hello named = hello;
    hello = new Hello(named.protocol(), named.kind(), named.id(), null, named.software(), named.maxMessageBytes(),
        named.windowBytes(), named.token());
  }

  /** Connects, and again whenever the connection is lost. */
  public void start() {
    wire.start(link -> Session.connecting(link, pairing, listener, hello, timing, scheduler, random));
  }

  /**
   * Waits until connected.
   *
   * @param timeout how long at most
   * @return the app's hello
   * @throws Exception if not connected in time
   */
  public Hello awaitUp(Duration timeout) throws Exception {
    return up.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
  }

  /** {@return whether connected now} */
  public boolean isUp() {
    Session session = current;
    return session != null && session.isOpen();
  }

  /** {@return the reasons sessions closed, in order} */
  public List<String> closeReasons() {
    return closeReasons;
  }

  /** {@return how many of its messages the app acknowledged as taken} */
  public long takenByApp() {
    return taken.get();
  }

  /** {@return how many messages wait in its queue} */
  public int waiting() {
    return outbox.waiting().size();
  }

  /** {@return the most bytes it had in flight at once} */
  public long highestInFlightBytes() {
    return delivery.highestInFlightBytes();
  }

  /**
   * A Bridge Out: sends to a name the app takes.
   *
   * @param to the name
   * @param payload the payload
   * @return the message id
   */
  public UUID send(String to, Object payload) {
    return send(to, payload, null);
  }

  /**
   * A Bridge Out with a priority (any number: the app is to refuse one off the scale).
   *
   * @param to the name
   * @param payload the payload
   * @param priority the priority, or null for none
   * @return its message id
   */
  public UUID send(String to, Object payload, Integer priority) {
    UUID id = UUID.randomUUID();
    Frame.Msg msg = new Frame.Msg(id, to, false, null, FrameCodec.mapper().valueToTree(payload), null, priority,
        UUID.randomUUID().toString(), List.of(hop("bridge-out")), null);
    try {
      delivery.add(outbox.append(msg, List.of(), clock.instant()));
    } catch (Outbox.Full e) {
      throw new IllegalStateException(e);
    }
    return id;
  }

  /**
   * A Bridge Call: calls a name the app takes.
   *
   * @param to the name
   * @param payload the payload
   * @param timeout the time limit
   * @return completes with the answer (or exceptionally: timed out, refused)
   */
  public CompletableFuture<Frame.Answer> call(String to, Object payload, Duration timeout) {
    return callWithFiles(to, payload, timeout, List.of(), List.of()).thenApply(Delivery.Answered::answer);
  }

  /**
   * A Bridge Call with attachments, answered with the answer's attachment files.
   *
   * @param to the name
   * @param payload the payload
   * @param timeout the time limit
   * @param infos the attachments' descriptions (size and sha256 worked out by the test)
   * @param files their files
   * @return completes with the answer and its files
   */
  public CompletableFuture<Delivery.Answered> callWithFiles(String to, Object payload, Duration timeout,
      List<Frame.AttachmentInfo> infos, List<Path> files) {
    Frame.Msg msg = new Frame.Msg(UUID.randomUUID(), to, true, timeout.toMillis(),
        FrameCodec.mapper().valueToTree(payload), null, null, UUID.randomUUID().toString(), List.of(hop("bridge-call")),
        infos);
    return delivery.call(msg, files, timeout);
  }

  /**
   * Reads an answer's payload.
   *
   * @param answer the answer
   * @return its payload
   */
  public static JsonNode payload(Frame.Answer answer) {
    return answer.payload();
  }

  /**
   * Sends a bare withdraw for an id, as Modcron does when a call's time runs out.
   *
   * @param id the call's id
   */
  public void withdraw(UUID id) {
    Session session = current;
    if (session == null) {
      throw new IllegalStateException("not connected");
    }
    session.send(new Frame.Withdraw(id));
  }

  /**
   * For a test: judges every JSON frame from the app before it is read, as a Modcron that counts what it is sent.
   *
   * @param judge gives null to read it, or a refusal
   */
  public void refuseBeforeReading(java.util.function.Function<byte[], SessionListener.Refusal> judge) {
    beforeRead = judge;
  }

  /**
   * For a test: answers {@code busy} to every message from the app to this name, without attachments, as a Modcron
   * whose Bridge In for it cannot take more; null takes them again.
   *
   * @param to the name, or null
   */
  public void answerBusyTo(String to) {
    answerBusyTo = to;
  }

  /** {@return how many times it answered {@code busy} because of {@link #answerBusyTo}} */
  public long busyAnswered() {
    return busyAnswered.get();
  }

  /**
   * For a test: says {@code taken} at once to every message from the app to this name, without attachments, and never
   * hands it on, so a call to it is never answered.
   *
   * @param to the name
   */
  public void sayTakenAndNeverAnswer(String to) {
    takenAtOnce = to;
  }

  /**
   * For a test: says nothing to a message from the app to this name, without attachments, until the app withdraws it,
   * then says {@code taken}, as a Modcron that took it just before the withdrawal reached it. It is never handed on.
   *
   * @param to the name
   */
  public void sayTakenWhenWithdrawn(String to) {
    takenWhenWithdrawn = to;
  }

  /** {@return every acknowledgement the app has sent, in order} */
  public List<Frame.Ack> acksSeen() {
    return acksSeen;
  }

  /**
   * {@return how many attachment chunks of a message have come, taken or dropped}
   *
   * @param id the message id
   */
  public int chunksOf(UUID id) {
    return chunks.getOrDefault(id, 0);
  }

  /** Drops the connection as a network failure would. */
  public void cut() {
    wire.cut();
  }

  @Override
  public void close() {
    wire.close();
    Session session = current;
    if (session != null) {
      session.close("the stand-in is stopping");
    }
    delivery.close();
    intake.close();
    flowThreads.shutdown();
    try {
      flowThreads.awaitTermination(10, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    scheduler.shutdownNow();
    outbox.close();
    seen.close();
  }

  private Hop hop(String node) {
    return new Hop(pairing.sideId(), name, Kind.SERVER, node, clock.instant());
  }

  private final SessionListener listener = new SessionListener() {
    @Override
    public void opened(Session session, Hello other) {
      current = session;
      wire.opened();
      delivery.attach(session);
      try {
        session.send(flows.offers());
      } catch (SessionClosed e) {
        return;
      }
      up.complete(other);
    }

    @Override
    public void frame(Session session, Frame frame) {
      switch (frame) {
        case Frame.Ack ack -> {
          acksSeen.add(ack);
          delivery.ack(session, ack);
        }
        case Frame.Offers offers -> delivery.offers(offers);
        case Frame.Msg msg when msg.to().equals(answerBusyTo) && msg.attachments().isEmpty() -> {
          try {
            session.send(new Frame.Ack(msg.id(), Frame.Result.BUSY, "busy: '" + msg.to() + "' takes no more now"));
            busyAnswered.incrementAndGet();
          } catch (SessionClosed e) {
            // the app sends it again on the next connection
          }
        }
        case Frame.Msg msg when msg.to().equals(takenAtOnce) && msg.attachments().isEmpty() ->
            sayTaken(session, msg.id());
        case Frame.Msg msg when msg.to().equals(takenWhenWithdrawn) && msg.attachments().isEmpty() ->
            toTakeWhenWithdrawn.add(msg.id());
        case Frame.Withdraw withdraw when toTakeWhenWithdrawn.remove(withdraw.id()) ->
            sayTaken(session, withdraw.id());
        default -> intake.frame(session, frame);
      }
    }

    private void sayTaken(Session session, UUID id) {
      try {
        session.send(new Frame.Ack(id, Frame.Result.TAKEN, null));
      } catch (SessionClosed e) {
        // the app sends it again on the next connection
      }
    }

    @Override
    public SessionListener.Refusal beforeRead(Session session, byte[] json) {
      return beforeRead.apply(json);
    }

    @Override
    public void refused(Session session, UUID id, SessionListener.Refusal refusal) {
      intake.refused(session, id, refusal.result(), refusal.words());
    }

    @Override
    public void chunk(Session session, Chunk chunk) {
      chunks.merge(chunk.messageId(), 1, Integer::sum);
      intake.chunk(session, chunk);
    }

    @Override
    public void closed(Session session, String reason) {
      if (session.otherSideUnpaired()) {
        pairing.unpairIfPinned(session.otherStaticKey());
      }
      if (session.saidUnpaired()) {
        pairing.unpairIfStillPinned(session.otherStaticKey());
      }
      closeReasons.add(reason);
      intake.closed(session);
      if (current == session) {
        current = null;
        up = new CompletableFuture<>();
      }
      delivery.detach(session);
    }
  };
}
