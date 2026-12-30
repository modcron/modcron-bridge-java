package com.modcron.bridge.internal;

import com.modcron.bridge.BridgeContext;
import com.modcron.bridge.ReceivedAttachment;
import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Ack;
import com.modcron.bridge.protocol.Frame.AttachmentInfo;
import com.modcron.bridge.protocol.Frame.Hop;
import com.modcron.bridge.protocol.Frame.Result;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.ProtocolViolation;
import com.modcron.bridge.protocol.Sizes;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.protocol.session.SessionClosed;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The receiving half of a side: messages to the app's names are handed to their handlers one at a time per name, in
 * order; each is remembered (and on disk) before it is acknowledged, so a repeat is never handed on again. A call's
 * answer goes into the outbox before the call is acknowledged.
 */
public final class Intake implements AutoCloseable {
  /** What the intake tells its side. */
  public interface Callbacks {
    /**
     * A message was handed to its handler.
     *
     * @param id its id
     */
    void received(UUID id);

    /**
     * A message came again and was not handed on again.
     *
     * @param id its id
     */
    void repeat(UUID id);

    /**
     * An answer to one of this side's calls arrived.
     *
     * @param answer the answer
     * @param files the files of its attachments, checked
     * @return whether a caller took it (if not, the intake deletes the files)
     */
    boolean answer(Frame.Answer answer, List<Path> files);

    /**
     * A call's answer was put in the outbox.
     *
     * @param entry its outbox entry
     */
    void answerQueued(Outbox.Entry entry);
  }

  private static final Logger LOG = Logger.getLogger(Intake.class.getName());
  private static final int MOST_WAITING_PER_NAME = 10_000;

  private final SeenIds seen;
  private final Declarations declarations;
  private final Outbox outbox;
  private final Path incoming;
  private final Clock clock;
  private final JsonMapper mapper;
  private final ExecutorService workers;
  private final Callbacks callbacks;
  private final long maxMessageBytes;
  private final Map<String, Worker> byName = new HashMap<>();
  private final Map<Session, Inflow> inflows = new ConcurrentHashMap<>();
  /** The most acknowledgements that may wait on one session before it is closed as unable to keep up. */
  static final int MOST_ACKS_WAITING = 10_000;
  /** Each session's acknowledgements, sent in the order they were made by a thread of the session's own. */
  private final Map<Session, AckSender> ackSenders = new ConcurrentHashMap<>();
  /** The ids whose handler is running now. */
  private final Set<UUID> inHand = ConcurrentHashMap.newKeySet();

  /** What arrives on one session: attachments being received, names held, calls withdrawn. */
  private static final class Inflow {
    final Map<UUID, Assembly> assemblies = new HashMap<>();
    final Set<UUID> skipping = ConcurrentHashMap.newKeySet();
    final Map<String, UUID> heldAt = new ConcurrentHashMap<>();
    final Set<UUID> withdrawn = ConcurrentHashMap.newKeySet();
  }

  private static final class Assembly {
    final UUID id;
    final Frame frame;
    final List<AttachmentInfo> infos;
    final long arrivalNanos;
    final List<Path> files = new ArrayList<>();
    int index;
    long offset;
    FileChannel out;
    MessageDigest digest;

    Assembly(UUID id, Frame frame, List<AttachmentInfo> infos, long arrivalNanos) {
      this.id = id;
      this.frame = frame;
      this.infos = infos;
      this.arrivalNanos = arrivalNanos;
    }
  }

  private record Work(Session session, Frame.Msg msg, long arrivalNanos, List<Path> files) {}

  private final class Worker implements Runnable {
    final ArrayDeque<Work> queue = new ArrayDeque<>();
    boolean running;

    @Override
    public void run() {
      while (true) {
        Work work;
        synchronized (Intake.this) {
          work = queue.poll();
          if (work == null) {
            running = false;
            return;
          }
        }
        try {
          handle(work);
        } catch (RuntimeException e) {
          LOG.log(Level.WARNING, "bridge: handling " + work.msg().id() + " failed", e);
        } finally {
          deleteFiles(work.files());
        }
      }
    }
  }

  /**
   * Starts the intake.
   *
   * @param seen the ids seen
   * @param declarations the handlers
   * @param outbox where answers go
   * @param incoming a folder for attachments being received
   * @param clock the time
   * @param mapper reads payloads and writes answers
   * @param workers runs the handlers
   * @param maxMessageBytes the largest message this side takes
   * @param callbacks told what happens
   */
  public Intake(SeenIds seen, Declarations declarations, Outbox outbox, Path incoming, Clock clock,
      JsonMapper mapper, ExecutorService workers, long maxMessageBytes, Callbacks callbacks) {
    this.seen = seen;
    this.declarations = declarations;
    this.outbox = outbox;
    this.incoming = incoming;
    this.clock = clock;
    this.mapper = mapper;
    this.workers = workers;
    this.maxMessageBytes = maxMessageBytes;
    this.callbacks = callbacks;
    try {
      Files.createDirectories(incoming);
      try (Stream<Path> old = Files.list(incoming)) {
        for (Path file : old.toList()) {
          Files.deleteIfExists(file);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot use " + incoming, e);
    }
  }

  /**
   * A frame arrived that is the intake's business: {@code msg}, {@code answer} or {@code withdraw}.
   *
   * @param session the session it came on
   * @param frame the frame
   */
  public void frame(Session session, Frame frame) {
    Inflow inflow = inflows.computeIfAbsent(session, s -> new Inflow());
    switch (frame) {
      case Frame.Msg msg -> arrived(session, inflow, msg, msg.attachments(), msg.id());
      case Frame.Answer answer -> arrived(session, inflow, answer, answer.attachments(), answer.id());
      case Frame.Withdraw withdraw -> withdraw(session, inflow, withdraw.id());
      default -> throw new IllegalArgumentException("not the intake's frame: " + frame);
    }
  }

  /**
   * A message or answer was refused before it was read: as one that is too large, its attachment chunks are dropped
   * as they come, and the other side is told in words.
   *
   * @param session the session it came on
   * @param id its id
   * @param result what the other side is told
   * @param words why
   */
  public void refused(Session session, UUID id, Result result, String words) {
    Inflow inflow = inflows.computeIfAbsent(session, s -> new Inflow());
    inflow.skipping.add(id);
    send(session, null, new Ack(id, result, words));
  }

  /**
   * An attachment chunk arrived.
   *
   * @param session the session it came on
   * @param chunk the chunk
   */
  public void chunk(Session session, Chunk chunk) {
    Inflow inflow = inflows.computeIfAbsent(session, s -> new Inflow());
    if (inflow.skipping.contains(chunk.messageId())) {
      return;
    }
    Assembly assembly = inflow.assemblies.get(chunk.messageId());
    if (assembly == null || chunk.attachment() != assembly.index || chunk.offset() != assembly.offset) {
      throw new ProtocolViolation("a chunk out of order for " + chunk.messageId());
    }
    try {
      if (assembly.out == null) {
        Path file = incoming.resolve(chunk.messageId() + "-" + assembly.index);
        assembly.files.add(file);
        assembly.out = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING);
        assembly.digest = MessageDigest.getInstance("SHA-256");
      }
      ByteBuffer data = chunk.data();
      assembly.digest.update(data.duplicate());
      while (data.hasRemaining()) {
        assembly.offset += assembly.out.write(data);
      }
      AttachmentInfo info = assembly.infos.get(assembly.index);
      if (assembly.offset > info.size()) {
        throw new ProtocolViolation("an attachment longer than its size");
      }
      if (assembly.offset == info.size()) {
        boolean matches = HexFormat.of().formatHex(assembly.digest.digest()).equals(info.sha256());
        assembly.out.close();
        assembly.out = null;
        if (!matches) {
          inflow.assemblies.remove(chunk.messageId());
          // the rest of its chunks (later attachments) are still coming: let them pass
          inflow.skipping.add(chunk.messageId());
          deleteFiles(assembly.files);
          send(session, null, new Ack(chunk.messageId(), Result.REFUSED,
              "the attachment " + info.name() + " does not match its sha256"));
          return;
        }
        assembly.index++;
        assembly.offset = 0;
        skipEmpty(assembly);
        if (assembly.index == assembly.infos.size()) {
          inflow.assemblies.remove(chunk.messageId());
          complete(session, inflow, assembly.frame, assembly.arrivalNanos, assembly.files);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot write an incoming attachment", e);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * A session closed: what it brought and was not handed on yet is dropped, untaken.
   *
   * @param session the session
   */
  public void closed(Session session) {
    AckSender sender = ackSenders.remove(session);
    if (sender != null) {
      sender.stop();
    }
    Inflow inflow = inflows.remove(session);
    if (inflow != null) {
      for (Assembly assembly : inflow.assemblies.values()) {
        try {
          if (assembly.out != null) {
            assembly.out.close();
          }
        } catch (IOException e) {
          LOG.log(Level.FINE, "closing an incoming attachment", e);
        }
        deleteFiles(assembly.files);
      }
    }
  }

  private void arrived(Session session, Inflow inflow, Frame frame, List<AttachmentInfo> infos, UUID id) {
    // sent again (refused busy before it was read): every chunk of the earlier send came before this frame
    inflow.skipping.remove(id);
    long arrival = System.nanoTime();
    for (AttachmentInfo info : infos) {
      if (info.size() < 0 || info.size() > AttachmentInfo.MAX_SIZE) {
        inflow.skipping.add(id);
        send(session, null, new Ack(id, Result.REFUSED, "the attachment " + info.name() + " is "
            + Sizes.exact(info.size()) + "; an attachment is at most 4 GB less one byte ("
            + Sizes.exact(AttachmentInfo.MAX_SIZE) + ")"));
        return;
      }
    }
    if (frame instanceof Frame.Msg msg && !Frame.validPriority(msg.priority())) {
      // refused alone: the messages behind it go on
      inflow.skipping.add(id);
      send(session, null, new Ack(id, Result.REFUSED, "priority " + msg.priority() + " is outside 0–9"));
      return;
    }
    // measured from what the reader took, not by writing the frame again
    long json = session.lastFrameJsonBytes() > 0 ? session.lastFrameJsonBytes() : FrameCodec.encode(frame).jsonBytes();
    long size = json + infos.stream().mapToLong(AttachmentInfo::size).sum();
    if (size > maxMessageBytes) {
      inflow.skipping.add(id);
      send(session, null, new Ack(id, Result.TOO_LARGE, "too large: " + Sizes.exact(size) + " ("
          + Sizes.inWords(size) + "); this side takes at most " + Sizes.limit(maxMessageBytes)));
      return;
    }
    if (infos.isEmpty()) {
      complete(session, inflow, frame, arrival, List.of());
      return;
    }
    Assembly assembly = new Assembly(id, frame, infos, arrival);
    skipEmpty(assembly);
    if (assembly.index == infos.size()) {
      List<Path> files = new ArrayList<>();
      for (int i = 0; i < infos.size(); i++) {
        files.add(emptyFile(id, i));
      }
      complete(session, inflow, frame, arrival, files);
    } else {
      inflow.assemblies.put(id, assembly);
    }
  }

  private void skipEmpty(Assembly assembly) {
    while (assembly.index < assembly.infos.size() && assembly.infos.get(assembly.index).size() == 0) {
      assembly.files.add(emptyFile(assembly.id, assembly.index));
      assembly.index++;
    }
  }

  private Path emptyFile(UUID id, int index) {
    Path file = incoming.resolve(id + "-" + index);
    try {
      Files.write(file, new byte[0]);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return file;
  }

  private void complete(Session session, Inflow inflow, Frame frame, long arrival, List<Path> files) {
    if (frame instanceof Frame.Answer answer) {
      if (!callbacks.answer(answer, files)) {
        deleteFiles(files);
      }
      send(session, null, new Ack(answer.id(), Result.TAKEN, null));
      return;
    }
    Frame.Msg msg = (Frame.Msg) frame;
    SeenIds.Seen before = seen.get(msg.id());
    if (before != null) {
      deleteFiles(files);
      repeat(session, msg.id(), before);
      return;
    }
    UUID heldAt = inflow.heldAt.get(msg.to());
    if (heldAt != null) {
      if (!heldAt.equals(msg.id())) {
        deleteFiles(files);
        send(session, null, new Ack(msg.id(), Result.BUSY, "held: an earlier message to '" + msg.to()
            + "' waits"));
        return;
      }
      inflow.heldAt.remove(msg.to());
    }
    if (declarations.handler(msg.to()) == null) {
      deleteFiles(files);
      inflow.heldAt.put(msg.to(), msg.id());
      send(session, null, new Ack(msg.id(), Result.UNKNOWN_NAME, "nothing here takes '" + msg.to() + "'"));
      return;
    }
    synchronized (this) {
      Worker worker = byName.computeIfAbsent(msg.to(), n -> new Worker());
      if (worker.queue.size() >= MOST_WAITING_PER_NAME) {
        deleteFiles(files);
        inflow.heldAt.put(msg.to(), msg.id());
        send(session, null, new Ack(msg.id(), Result.BUSY, "busy: " + MOST_WAITING_PER_NAME + " messages to '"
            + msg.to() + "' wait"));
        return;
      }
      worker.queue.add(new Work(session, msg, arrival, files));
      if (!worker.running) {
        worker.running = true;
        workers.execute(worker);
      }
    }
  }

  private void withdraw(Session session, Inflow inflow, UUID id) {
    SeenIds.Seen before = seen.get(id);
    if (before != null) {
      send(session, null, new Ack(id, Result.TAKEN, null));
      return;
    }
    inflow.withdrawn.add(id);
    synchronized (this) {
      for (Worker worker : byName.values()) {
        Work waiting = worker.queue.stream().filter(w -> w.session() == session && w.msg().id().equals(id)).findFirst()
            .orElse(null);
        if (waiting != null) {
          worker.queue.remove(waiting);
          // no worker will have it, so nobody else deletes them
          deleteFiles(waiting.files());
          send(session, null, new Ack(id, Result.EXPIRED, "withdrawn by the caller"));
          return;
        }
      }
    }
    if (inHand.contains(id)) {
      // being handled right now: its acknowledgement (taken) follows when the handler returns
      return;
    }
    Assembly assembly = inflow.assemblies.get(id);
    if (assembly != null) {
      return;
    }
    // neither queued, nor being handled, nor seen: nothing here will ever hand it on (should a worker be just about to
    // take it, it finds it in withdrawn and says expired too)
    send(session, null, new Ack(id, Result.EXPIRED, "withdrawn by the caller; it never reached a handler here"));
  }

  private void handle(Work work) {
    // in hand from before the withdrawn check, so a withdraw never misses it between the two
    inHand.add(work.msg().id());
    try {
      handleInHand(work);
    } finally {
      inHand.remove(work.msg().id());
    }
  }

  private void handleInHand(Work work) {
    Session session = work.session();
    Frame.Msg msg = work.msg();
    if (session.isClosed()) {
      return;
    }
    SeenIds.Seen before = seen.get(msg.id());
    if (before != null) {
      repeat(session, msg.id(), before);
      return;
    }
    Inflow inflow = inflows.get(session);
    Instant deadline = null;
    if (msg.call()) {
      long timeoutMs = msg.timeoutMs() == null ? 0 : msg.timeoutMs();
      long deadlineNanos = work.arrivalNanos() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
      if (inflow != null && inflow.withdrawn.remove(msg.id())) {
        send(session, null, new Ack(msg.id(), Result.EXPIRED, "withdrawn by the caller"));
        return;
      }
      long left = deadlineNanos - System.nanoTime();
      if (left <= 0) {
        send(session, null, new Ack(msg.id(), Result.EXPIRED, "its time ran out before its turn came"));
        return;
      }
      deadline = clock.instant().plusNanos(left);
    }
    Declarations.Handler handler = declarations.handler(msg.to());
    Context context = new Context(msg, deadline, attachments(msg, work.files()));
    callbacks.received(msg.id());
    Declarations.Invoked result;
    try {
      result = handler.invoke(mapper, msg.payload(), context);
    } catch (Declarations.HandlerFailed e) {
      refuse(session, msg.id(), e.getMessage());
      return;
    } catch (RuntimeException e) {
      // the handler ran, but what it returned cannot be written (a getter that throws, say)
      refuse(session, msg.id(), "the handler ran, but its answer cannot be written: " + e.getMessage());
      return;
    }
    Outbox.Entry entry = null;
    SeenIds.Mark mark;
    Frame.Answer answer = null;
    if (msg.call()) {
      answer = new Frame.Answer(UUID.randomUUID(), msg.id(), result.payload(), null, null, null);
      try {
        FrameCodec.requireJsonWithinLimit(answer, "its answer");
      } catch (IllegalArgumentException e) {
        refuse(session, msg.id(), "the handler ran, but its answer is too large: " + e.getMessage());
        return;
      }
    }
    try {
      if (answer != null) {
        entry = appendAnswer(answer, result.attachments());
      }
      mark = seen.record(msg.id(), clock.instant(), "taken", null);
    } catch (RuntimeException e) {
      if (entry != null) {
        // the answer was stored but the mark was not: it goes nowhere, so it must not be sent after a restart
        try {
          outbox.markDone(entry.id(), "given up");
        } catch (RuntimeException alsoFailed) {
          LOG.log(Level.WARNING, "bridge: cannot drop the answer to " + msg.id(), alsoFailed);
        }
      }
      // the handler ran, but its answer or its mark cannot be stored (a full disk, say): say so, so the caller hears
      // it now and nothing sends the message again to run the handler twice
      refuse(session, msg.id(), "the handler ran, but " + (entry == null && msg.call() ? "its answer" : "its mark")
          + " cannot be stored: " + e.getMessage());
      return;
    }
    if (entry != null) {
      callbacks.answerQueued(entry);
    }
    send(session, mark, new Ack(msg.id(), Result.TAKEN, null));
  }

  /** Acknowledges a message refused, recording that when it can (a full disk may not let it). */
  private void refuse(Session session, UUID id, String words) {
    SeenIds.Mark mark = null;
    try {
      mark = seen.record(id, clock.instant(), "refused", words);
    } catch (RuntimeException e) {
      LOG.log(Level.WARNING, "bridge: cannot record " + id + " as refused", e);
    }
    send(session, mark, new Ack(id, Result.REFUSED, words));
  }

  private Outbox.Entry appendAnswer(Frame.Answer answer, List<com.modcron.bridge.Attachment> attachments) {
    List<Outbox.AttachmentSource> sources = new ArrayList<>();
    for (com.modcron.bridge.Attachment attachment : attachments) {
      sources.add(new Outbox.AttachmentSource(attachment.name(), attachment.contentType(), attachment.file()));
    }
    try {
      return outbox.append(answer, sources, clock.instant());
    } catch (Outbox.Full e) {
      throw new IllegalStateException("answers are never refused by the outbox", e);
    }
  }

  private void repeat(Session session, UUID id, SeenIds.Seen before) {
    callbacks.repeat(id);
    if ("refused".equals(before.result())) {
      send(session, null, new Ack(id, Result.REFUSED, before.words()));
    } else {
      send(session, null, new Ack(id, Result.REPEAT, null));
    }
  }

  private static List<ReceivedAttachment> attachments(Frame.Msg msg, List<Path> files) {
    List<ReceivedAttachment> list = new ArrayList<>();
    for (int i = 0; i < msg.attachments().size(); i++) {
      AttachmentInfo info = msg.attachments().get(i);
      list.add(new ReceivedAttachment(info.name(), info.contentType(), info.size(), info.sha256(), files.get(i)));
    }
    return List.copyOf(list);
  }

  /**
   * Sends an acknowledgement once its mark (if any) is on disk. The handler's worker waits for that before it hands on
   * the next message to its name, so a hard stop can catch at most the message in hand per name with its handler run
   * and its mark not yet on disk (that one is sent again, with the same message id). Workers of several names share a
   * force. That force is what limits how fast one name takes messages: see {@code docs/notes/take-rate.md}.
   *
   * <p>The acknowledgement itself goes out on a thread of its session's own, never on the caller's: much of it is
   * sent while a message is being read, and a reader that waits to write cannot read. With both sides' connections
   * backed up, two readers each waiting on the other would hold the link until the liveness timeout. Each session's
   * acknowledgements leave in the order they were made (a {@code busy} for one message before the {@code taken} for
   * the next), at most {@link #MOST_ACKS_WAITING} wait, and a session that cannot take them is closed in words.
   */
  private void send(Session session, SeenIds.Mark mark, Ack ack) {
    if (mark != null) {
      mark.force();
    }
    if (session.isClosed()) {
      return;
    }
    AckSender sender = ackSenders.computeIfAbsent(session, AckSender::new);
    if (!sender.queue.offer(ack)) {
      // never wait here: the caller may be the reader
      session.close("this side cannot keep up: " + MOST_ACKS_WAITING + " acknowledgements wait to be sent");
    }
  }

  /** One session's acknowledgements: a bounded first-in first-out queue and the thread that sends it. */
  private static final class AckSender {
    final Session session;
    private volatile boolean stopped;
    final java.util.concurrent.BlockingQueue<Ack> queue =
        new java.util.concurrent.ArrayBlockingQueue<>(MOST_ACKS_WAITING);

    AckSender(Session session) {
      this.session = session;
      Thread.ofVirtual().name("modcron-bridge-acks").start(this::run);
    }

    void stop() {
      stopped = true;
      queue.clear();
    }

    private void run() {
      while (true) {
        Ack ack;
        try {
          ack = queue.poll(1, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          return;
        }
        if (stopped || session.isClosed()) {
          // also when made just as its session closed: it never waits on a closed session
          return;
        }
        if (ack == null) {
          continue;
        }
        try {
          session.send(ack);
        } catch (SessionClosed e) {
          // the other side sends it again; it is answered from the ids seen
          return;
        }
      }
    }
  }

  private static void deleteFiles(List<Path> files) {
    for (Path file : files) {
      try {
        Files.deleteIfExists(file);
      } catch (IOException e) {
        LOG.log(Level.FINE, "deleting " + file, e);
      }
    }
  }

  /**
   * Stops taking messages. The acknowledgement threads end (they are not interrupted: an interrupt during a send ends
   * the session).
   */
  @Override
  public void close() {
    inflows.clear();
    for (AckSender sender : ackSenders.values()) {
      sender.stop();
    }
    ackSenders.clear();
  }

  private static final class Context implements BridgeContext {
    private final Frame.Msg msg;
    private final Instant deadline;
    private final List<ReceivedAttachment> attachments;

    Context(Frame.Msg msg, Instant deadline, List<ReceivedAttachment> attachments) {
      this.msg = msg;
      this.deadline = deadline;
      this.attachments = attachments;
    }

    @Override
    public UUID messageId() {
      return msg.id();
    }

    @Override
    public String name() {
      return msg.to();
    }

    @Override
    public boolean isCall() {
      return msg.call();
    }

    @Override
    public Optional<Instant> deadline() {
      return Optional.ofNullable(deadline);
    }

    @Override
    public String traceId() {
      return msg.traceId();
    }

    @Override
    public Map<String, String> tags() {
      return msg.tags();
    }

    @Override
    public int priority() {
      return msg.priority();
    }

    @Override
    public List<Hop> history() {
      return msg.history();
    }

    @Override
    public List<ReceivedAttachment> attachments() {
      return attachments;
    }
  }
}
