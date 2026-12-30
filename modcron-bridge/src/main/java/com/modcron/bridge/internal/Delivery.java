package com.modcron.bridge.internal;

import com.modcron.bridge.BridgeRefused;
import com.modcron.bridge.BridgeTimedOut;
import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Ack;
import com.modcron.bridge.protocol.Frame.AttachmentInfo;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.Sizes;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.protocol.session.SessionClosed;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The sending half of a side: what waits (the outbox's events and answers, and calls in memory) goes out in order per
 * name, within the window, to names the other side offers; it is kept until acknowledged and sent again on the next
 * connection. One thread sends; acknowledgements come in on the session's thread.
 */
public final class Delivery implements AutoCloseable {
  /** What the delivery tells its side. */
  public interface Callbacks {
    /**
     * The other side took a message.
     *
     * @param id its id
     */
    void taken(UUID id);

    /**
     * A message left without being taken.
     *
     * @param id its id
     * @param name the name it was for ("" for an answer)
     * @param words why
     */
    void failed(UUID id, String name, String words);
  }

  /** How long a caller waits for the word on its withdrawal before saying so. */
  static final Duration WITHDRAW_GRACE = Duration.ofSeconds(2);
  /** The lane name of answers: never held by offers. */
  static final String ANSWERS = "";

  private static final Logger LOG = Logger.getLogger(Delivery.class.getName());
  private static final long CALL_SEQ_BASE = Long.MAX_VALUE / 2;
  private static final long ITEM_OVERHEAD_BYTES = 512;
  private static final Duration MAX_BUSY_WAIT = Duration.ofSeconds(30);
  private static final Duration GIVE_UP_AFTER = Duration.ofHours(24);

  private final Outbox outbox;
  private final Clock clock;
  private final ScheduledExecutorService scheduler;
  private final Callbacks callbacks;
  private final Duration firstBusyWait;
  private final Map<String, Lane> lanes = new LinkedHashMap<>();
  private final Map<UUID, Item> items = new HashMap<>();
  private final Map<UUID, Call> calls = new HashMap<>();
  private final Thread sender;
  private long callSeq = CALL_SEQ_BASE;
  private int nextLane;
  private Session session;
  private Frame.Offers offers;
  private Frame.Offers lastOffers;
  private long window;
  private long otherMaxMessageBytes = Long.MAX_VALUE;
  private long inFlightBytes;
  private long highestInFlightBytes;
  private Instant lastSweep = Instant.MIN;
  private boolean closed;

  private static final class Lane {
    final String name;
    final TreeMap<Long, Item> waiting = new TreeMap<>();
    final TreeMap<Long, Item> inFlight = new TreeMap<>();
    long holdUntilNanos;
    Duration busyWait;
    boolean unknownName;

    Lane(String name, Duration firstBusyWait) {
      this.name = name;
      this.busyWait = firstBusyWait;
    }
  }

  private static final class Item {
    final UUID id;
    final long seq;
    final String lane;
    final long bytes;
    final Call call;
    boolean inFlight;
    /** How many times the other side answered it {@code busy}. */
    int busyAnswers;
    /** The name of the side that last answered it {@code busy}. */
    String busyFrom;
    /**
     * Acknowledged refused or too large, perhaps while its attachments are still being sent: the other side drops the
     * chunks still to come, so they are left out.
     */
    volatile boolean refused;

    Item(UUID id, long seq, String lane, long bytes, Call call) {
      this.id = id;
      this.seq = seq;
      this.lane = lane;
      this.bytes = bytes;
      this.call = call;
    }
  }

  /**
   * An answer to a call, with the files of its attachments (in the order of its list), checked against their sha256.
   *
   * @param answer the answer
   * @param files its attachments' files: the caller's to move or delete
   */
  public record Answered(Frame.Answer answer, List<Path> files) {
    /**
     * Copies the list.
     *
     * @param answer the answer
     * @param files its attachments' files
     */
    public Answered {
      files = List.copyOf(files);
    }
  }

  /** A call waiting for its acknowledgement and answer. */
  static final class Call {
    final Frame.Msg msg;
    final List<Path> files;
    final long deadlineNanos;
    final Duration timeout;
    final CompletableFuture<Answered> answer = new CompletableFuture<>();
    String otherName;
    boolean taken;
    boolean withdrawing;
    ScheduledFuture<?> timer;

    Call(Frame.Msg msg, List<Path> files, Duration timeout) {
      this.msg = msg;
      this.files = List.copyOf(files);
      this.timeout = timeout;
      this.deadlineNanos = System.nanoTime() + timeout.toNanos();
    }
  }

  /**
   * Starts delivering what the outbox holds.
   *
   * @param outbox the outbox, read back
   * @param clock for the 24 hours before giving up
   * @param scheduler for call deadlines
   * @param callbacks told what happens
   * @param firstBusyWait the first wait after {@code busy} (protocol: 1 s; shorter in tests)
   */
  public Delivery(Outbox outbox, Clock clock, ScheduledExecutorService scheduler, Callbacks callbacks,
      Duration firstBusyWait) {
    this.outbox = outbox;
    this.clock = clock;
    this.scheduler = scheduler;
    this.callbacks = callbacks;
    this.firstBusyWait = firstBusyWait;
    for (Outbox.Entry entry : outbox.waiting()) {
      addItem(entry);
    }
    this.sender = Thread.ofVirtual().name("modcron-bridge-sender").start(this::sendLoop);
  }

  /**
   * Adds an entry just put in the outbox.
   *
   * @param entry the entry
   */
  public synchronized void add(Outbox.Entry entry) {
    addItem(entry);
    notifyAll();
  }

  private void addItem(Outbox.Entry entry) {
    String laneName = entry.isAnswer() ? ANSWERS : entry.to();
    Item item = new Item(entry.id(), entry.seq(), laneName, entry.bytes() + ITEM_OVERHEAD_BYTES, null);
    items.put(item.id, item);
    lane(laneName).waiting.put(item.seq, item);
  }

  /**
   * Starts a call: it is sent as soon as the window allows, and withdrawn if its time runs out first.
   *
   * @param msg the call, its attachment list filled in
   * @param files the files of its attachments, in the order of its list; opened when the call is sent, read while it is
   * @param timeout how long the caller waits
   * @return completes with the answer, or with {@link BridgeTimedOut} or {@link BridgeRefused}
   */
  public synchronized CompletableFuture<Answered> call(Frame.Msg msg, List<Path> files, Duration timeout) {
    Call call = new Call(msg, files, timeout);
    call.otherName = otherName();
    long bytes = FrameCodec.encode(msg).jsonBytes() + ITEM_OVERHEAD_BYTES
        + msg.attachments().stream().mapToLong(AttachmentInfo::size).sum();
    if (bytes > otherMaxMessageBytes) {
      call.answer.completeExceptionally(new BridgeRefused("too large: " + Sizes.exact(bytes) + " ("
          + Sizes.inWords(bytes) + "); " + call.otherName + " takes at most " + Sizes.limit(otherMaxMessageBytes)));
      return call.answer;
    }
    Item item = new Item(msg.id(), callSeq++, msg.to(), bytes, call);
    items.put(item.id, item);
    calls.put(item.id, call);
    lane(msg.to()).waiting.put(item.seq, item);
    call.timer = scheduler.schedule(() -> deadline(item.id), timeout.toNanos(), TimeUnit.NANOSECONDS);
    notifyAll();
    return call.answer;
  }

  /**
   * A session opened: send on it.
   *
   * @param newSession the session
   */
  public synchronized void attach(Session newSession) {
    if (session != null && session != newSession) {
      // a newer connection replaces one that died half-open: what was in flight on the old one goes back to the
      // front of its lane, before anything newer, and acknowledgements still arriving on it are ignored
      requeueInFlight();
    }
    session = newSession;
    offers = null;
    window = newSession.windowBytes();
    otherMaxMessageBytes = newSession.otherHello().maxMessageBytes();
    inFlightBytes = 0;
    // busy is said on a connection: a new one starts every name afresh, owing nothing to waits earned on the old one
    long now = System.nanoTime();
    for (Lane lane : lanes.values()) {
      lane.holdUntilNanos = now;
      lane.busyWait = firstBusyWait;
    }
    notifyAll();
  }

  /**
   * The session closed: what was in flight waits again, in order.
   *
   * @param oldSession the session that closed
   */
  public synchronized void detach(Session oldSession) {
    if (session != oldSession) {
      return;
    }
    session = null;
    offers = null;
    requeueInFlight();
    notifyAll();
  }

  /** What was in flight waits again, in order (a withdrawing call ends, as nothing more can be heard of it). */
  private void requeueInFlight() {
    inFlightBytes = 0;
    for (Lane lane : lanes.values()) {
      for (Item item : new ArrayList<>(lane.inFlight.values())) {
        lane.inFlight.remove(item.seq);
        item.inFlight = false;
        if (item.call != null && item.call.withdrawing) {
          items.remove(item.id);
          finishWithdrawal(item.call, "no word from " + item.call.otherName + " before the connection closed");
        } else {
          lane.waiting.put(item.seq, item);
        }
      }
    }
  }

  /**
   * The other side said what it takes.
   *
   * @param newOffers its offers
   */
  public synchronized void offers(Frame.Offers newOffers) {
    offers = newOffers;
    lastOffers = newOffers;
    for (Lane lane : lanes.values()) {
      if (newOffers.takes(lane.name)) {
        lane.unknownName = false;
      }
    }
    notifyAll();
  }

  /** {@return what the other side last said it takes, or null if it never said} */
  public synchronized Frame.Offers lastOffers() {
    return lastOffers;
  }

  public synchronized long highestInFlightBytes() {
    return highestInFlightBytes;
  }

  public synchronized long inFlightBytes() {
    return inFlightBytes;
  }

  /**
   * An acknowledgement arrived.
   *
   * @param from the session it came on
   * @param ack the acknowledgement
   */
  public void ack(Session from, Ack ack) {
    Runnable after = null;
    synchronized (this) {
      if (from != session) {
        return;
      }
      Item item = items.get(ack.id());
      if (item == null || !item.inFlight) {
        return;
      }
      Lane lane = lanes.get(item.lane);
      lane.inFlight.remove(item.seq);
      item.inFlight = false;
      inFlightBytes -= item.bytes;
      switch (ack.result()) {
        case TAKEN, REPEAT -> {
          lane.busyWait = firstBusyWait;
          items.remove(item.id);
          after = taken(item);
        }
        case BUSY, UNKNOWN_NAME -> {
          if (item.call != null && item.call.withdrawing) {
            items.remove(item.id);
            finishWithdrawal(item.call, "not taken (" + ack.result().wire() + ")");
          } else {
            if (ack.result() == Frame.Result.BUSY) {
              item.busyAnswers++;
              item.busyFrom = nameOf(from.otherHello());
            }
            holdBack(lane, item, ack.result() == Frame.Result.UNKNOWN_NAME);
          }
        }
        default -> {
          // not for expired: a withdraw can overtake its call, and the other side then waits for all of its chunks
          item.refused = ack.result() != Frame.Result.EXPIRED;
          items.remove(item.id);
          after = failed(item, ack);
        }
      }
      notifyAll();
    }
    if (after != null) {
      after.run();
    }
  }

  /**
   * An answer to a call arrived (the caller acknowledges it on its own).
   *
   * @param answer the answer
   * @param files the files of its attachments
   * @return whether a caller took it (if not, the files are the intake's to delete)
   */
  public boolean answer(Frame.Answer answer, List<Path> files) {
    Call call;
    synchronized (this) {
      call = calls.remove(answer.callId());
    }
    if (call == null) {
      return false;
    }
    call.timer.cancel(false);
    return call.answer.complete(new Answered(answer, files));
  }

  /** {@return the other side's name, as far as known} */
  private String otherName() {
    Session current = session;
    return current == null ? nameOf(null) : nameOf(current.otherHello());
  }

  /** {@return the name in a hello, or "the other side" when there is no hello or it has no name} */
  private static String nameOf(Frame.Hello hello) {
    return hello == null || hello.name() == null || hello.name().isBlank() ? "the other side" : hello.name();
  }

  private Runnable taken(Item item) {
    if (item.call == null) {
      outbox.markDone(item.id, "taken");
      return () -> callbacks.taken(item.id);
    }
    Call call = item.call;
    if (call.withdrawing) {
      calls.remove(item.id);
      call.answer.completeExceptionally(new BridgeTimedOut("taken by " + call.otherName + ", but no answer within "
          + timeLimit(call.timeout), true));
      return null;
    }
    call.taken = true;
    return () -> callbacks.taken(item.id);
  }

  private Runnable failed(Item item, Ack ack) {
    String words = ack.words() == null ? ack.result().wire() : ack.words();
    if (item.call != null) {
      Call call = item.call;
      calls.remove(item.id);
      call.timer.cancel(false);
      if (ack.result() == Frame.Result.EXPIRED) {
        call.answer.completeExceptionally(new BridgeTimedOut("no answer within " + timeLimit(call.timeout)
            + ": withdrawn, never handed on", false));
      } else {
        call.answer.completeExceptionally(new BridgeRefused(words));
      }
      return null;
    }
    outbox.markDone(item.id, ack.result().wire());
    return () -> callbacks.failed(item.id, item.lane, words);
  }

  private void holdBack(Lane lane, Item item, boolean unknownName) {
    lane.waiting.put(item.seq, item);
    for (Item later : new ArrayList<>(lane.inFlight.tailMap(item.seq, false).values())) {
      lane.inFlight.remove(later.seq);
      later.inFlight = false;
      inFlightBytes -= later.bytes;
      lane.waiting.put(later.seq, later);
    }
    if (unknownName) {
      lane.unknownName = true;
    } else {
      lane.holdUntilNanos = System.nanoTime() + lane.busyWait.toNanos();
      Duration doubled = lane.busyWait.multipliedBy(2);
      lane.busyWait = doubled.compareTo(MAX_BUSY_WAIT) > 0 ? MAX_BUSY_WAIT : doubled;
    }
  }

  private void deadline(UUID id) {
    Session withdrawOn = null;
    synchronized (this) {
      Call call = calls.get(id);
      if (call == null || call.answer.isDone()) {
        return;
      }
      Item item = items.get(id);
      if (item == null) {
        calls.remove(id);
        call.answer.completeExceptionally(new BridgeTimedOut("taken by " + call.otherName
            + ", but no answer within " + timeLimit(call.timeout), true));
      } else if (!item.inFlight) {
        calls.remove(id);
        items.remove(id);
        lanes.get(item.lane).waiting.remove(item.seq);
        call.answer.completeExceptionally(new BridgeTimedOut("no answer within " + timeLimit(call.timeout)
            + ": " + notSent(item) + ", withdrawn", false));
      } else {
        call.withdrawing = true;
        withdrawOn = session;
        call.timer = scheduler.schedule(() -> graceOver(id), WITHDRAW_GRACE.toNanos(), TimeUnit.NANOSECONDS);
      }
    }
    if (withdrawOn != null) {
      try {
        withdrawOn.send(new Frame.Withdraw(id));
      } catch (SessionClosed e) {
        // detach finishes the withdrawal
      }
    }
  }

  private String notSent(Item item) {
    if (item.busyAnswers > 0) {
      return item.busyFrom + " answered busy " + (item.busyAnswers == 1 ? "once" : item.busyAnswers + " times");
    }
    return "not sent (" + (session == null ? "offline" : "waiting its turn") + ")";
  }

  private synchronized void graceOver(UUID id) {
    Call call = calls.get(id);
    if (call != null && !call.answer.isDone()) {
      finishWithdrawal(call, "no word yet from " + call.otherName);
    }
  }

  private void finishWithdrawal(Call call, String detail) {
    calls.remove(call.msg.id());
    call.answer.completeExceptionally(new BridgeTimedOut("no answer within " + timeLimit(call.timeout)
        + ": withdrawn; " + detail, false));
  }

  /**
   * {@return a time limit in words, its unit in full: "120 seconds", "1 second", "300 milliseconds"}
   *
   * @param duration the time limit
   */
  public static String timeLimit(Duration duration) {
    long millis = duration.toMillis();
    if (millis % 1000 != 0) {
      return millis + (millis == 1 ? " millisecond" : " milliseconds");
    }
    long secs = duration.toSeconds();
    return secs + (secs == 1 ? " second" : " seconds");
  }

  private Lane lane(String name) {
    return lanes.computeIfAbsent(name, n -> new Lane(n, firstBusyWait));
  }

  // the sending thread
  private void sendLoop() {
    while (true) {
      Item item;
      Session on;
      synchronized (this) {
        if (closed) {
          return;
        }
        sweepOld();
        item = next();
        if (item == null) {
          try {
            wait(200);
          } catch (InterruptedException e) {
            return;
          }
          continue;
        }
        on = session;
      }
      try {
        send(on, item);
      } catch (SessionClosed e) {
        // detach puts it back
      } catch (NotSendable e) {
        // found before anything of it went out: that message fails, in words, and the connection carries on
        fail(item, e.getMessage());
      } catch (RuntimeException e) {
        // part of it may be on the wire: the other side cannot tell where it stops, so the connection ends too; the
        // message itself fails, in words, rather than being sent again and failing again until its time runs out
        LOG.log(Level.WARNING, "bridge: sending " + item.id + " failed", e);
        fail(item, "this side failed while sending it: " + e.getMessage());
        on.close("this side failed while sending: " + e.getMessage());
      }
    }
  }

  private Item next() {
    if (session == null || !session.isOpen() || offers == null) {
      return null;
    }
    List<Lane> all = new ArrayList<>(lanes.values());
    long now = System.nanoTime();
    for (int i = 0; i < all.size(); i++) {
      Lane lane = all.get((nextLane + i) % all.size());
      if (lane.waiting.isEmpty() || lane.holdUntilNanos - now > 0) {
        continue;
      }
      if (!lane.name.equals(ANSWERS) && (lane.unknownName || !offers.takes(lane.name))) {
        continue;
      }
      Item head = lane.waiting.firstEntry().getValue();
      if (!lane.inFlight.isEmpty() && lane.inFlight.lastKey() > head.seq) {
        continue;
      }
      if (inFlightBytes > 0 && inFlightBytes + head.bytes > window) {
        continue;
      }
      lane.waiting.remove(head.seq);
      lane.inFlight.put(head.seq, head);
      head.inFlight = true;
      inFlightBytes += head.bytes;
      highestInFlightBytes = Math.max(highestInFlightBytes, inFlightBytes);
      nextLane = (nextLane + i + 1) % all.size();
      return head;
    }
    return null;
  }

  private void send(Session on, Item item) {
    Frame frame;
    if (item.call != null) {
      long left = Math.max(0, TimeUnit.NANOSECONDS.toMillis(item.call.deadlineNanos - System.nanoTime()));
      Frame.Msg m = item.call.msg;
      frame = new Frame.Msg(m.id(), m.to(), true, left, m.payload(), m.tags(), m.priority(), m.traceId(),
          m.history(), m.attachments());
    } else {
      frame = outbox.read(item.id);
      if (frame == null) {
        release(item);
        return;
      }
      outbox.markSent(item.id, clock.instant());
      if (item.bytes - ITEM_OVERHEAD_BYTES > otherMaxMessageBytes) {
        long size = item.bytes - ITEM_OVERHEAD_BYTES;
        giveUp(item, "too large: " + Sizes.exact(size) + " (" + Sizes.inWords(size) + "); " + otherName()
            + " takes at most " + Sizes.limit(otherMaxMessageBytes));
        return;
      }
    }
    List<AttachmentInfo> attachments = frame instanceof Frame.Msg m ? m.attachments()
        : ((Frame.Answer) frame).attachments();
    // all opened before the frame goes: once it is out the other side waits for every chunk, and a caller may delete
    // its files as soon as its call has timed out, while they are still being sent
    List<FileChannel> files = openAttachments(item, attachments);
    try {
      on.send(frame);
      for (int index = 0; index < attachments.size(); index++) {
        sendAttachment(on, item, index, files.get(index), attachments.get(index));
      }
    } finally {
      closeAll(files);
    }
  }

  /** Opens the files of a message's attachments; if one cannot be sent whole, none stays open. */
  private List<FileChannel> openAttachments(Item item, List<AttachmentInfo> attachments) {
    List<FileChannel> files = new ArrayList<>();
    try {
      for (int index = 0; index < attachments.size(); index++) {
        Path file = item.call != null ? item.call.files.get(index) : outbox.attachmentFile(item.id, index);
        String name = attachments.get(index).name();
        try {
          FileChannel opened = FileChannel.open(file, StandardOpenOption.READ);
          files.add(opened);
          if (opened.size() < attachments.get(index).size()) {
            throw new NotSendable("not sent: its attachment " + name + " is shorter than when it was attached");
          }
        } catch (NoSuchFileException e) {
          throw new NotSendable("not sent: its attachment " + name + " is gone");
        } catch (IOException e) {
          throw new NotSendable("not sent: its attachment " + name + " cannot be read: " + e.getMessage());
        }
      }
      return files;
    } catch (NotSendable e) {
      closeAll(files);
      throw e;
    }
  }

  private static void closeAll(List<FileChannel> files) {
    for (FileChannel file : files) {
      try {
        file.close();
      } catch (IOException e) {
        LOG.log(Level.FINE, "closing an attachment", e);
      }
    }
  }

  /** Sends an attachment's chunks; once its message is refused, the rest is left out. */
  private static void sendAttachment(Session on, Item item, int index, FileChannel file, AttachmentInfo info) {
    byte[] buffer = new byte[FrameCodec.MAX_CHUNK_DATA_BYTES];
    // closed with its channel, by the caller
    InputStream in = Channels.newInputStream(file);
    try {
      long offset = 0;
      int n;
      while (!item.refused && offset < info.size()
          && (n = in.readNBytes(buffer, 0, (int) Math.min(buffer.length, info.size() - offset))) > 0) {
        on.send(new Chunk(item.id, index, offset, ByteBuffer.wrap(buffer.clone(), 0, n)));
        offset += n;
      }
      if (offset != info.size() && !item.refused) {
        throw new IOException("the file is shorter than when it was attached");
      }
    } catch (IOException e) {
      if (item.refused) {
        // the refusal came between the check and the read: the rest is left out anyway
        return;
      }
      throw new UncheckedIOException("cannot read the attachment " + info.name() + " of " + item.id + ": "
          + e.getMessage(), e);
    }
  }

  private synchronized void release(Item item) {
    Lane lane = lanes.get(item.lane);
    if (lane.inFlight.remove(item.seq) != null) {
      inFlightBytes -= item.bytes;
    }
    items.remove(item.id);
    notifyAll();
  }

  /** A message that cannot be sent, found before any of it went out. */
  private static final class NotSendable extends RuntimeException {
    private static final long serialVersionUID = 1L;

    NotSendable(String words) {
      super(words);
    }
  }

  /** Ends a message that cannot be sent: a call fails at once, an event is given up; both in words. */
  private void fail(Item item, String words) {
    Call call = item.call;
    if (call == null) {
      giveUp(item, words);
      return;
    }
    synchronized (this) {
      release(item);
      calls.remove(item.id);
    }
    call.timer.cancel(false);
    call.answer.completeExceptionally(new BridgeRefused(words));
  }

  private void giveUp(Item item, String words) {
    release(item);
    outbox.markDone(item.id, "given up");
    callbacks.failed(item.id, item.lane, words);
  }

  /**
   * Gives up messages first sent more than 24 hours ago, waiting or in flight (checked at most once a minute of the
   * clock). A late acknowledgement of one is ignored.
   */
  private void sweepOld() {
    Instant now = clock.instant();
    if (Duration.between(lastSweep, now).compareTo(Duration.ofMinutes(1)) < 0) {
      return;
    }
    lastSweep = now;
    List<Item> old = new ArrayList<>();
    for (Item item : items.values()) {
      if (item.call == null) {
        Instant first = outbox.firstSent(item.id);
        if (first != null && Duration.between(first, now).compareTo(GIVE_UP_AFTER) > 0) {
          old.add(item);
        }
      }
    }
    for (Item item : old) {
      Lane lane = lanes.get(item.lane);
      lane.waiting.remove(item.seq);
      if (lane.inFlight.remove(item.seq) != null) {
        inFlightBytes -= item.bytes;
      }
      items.remove(item.id);
      outbox.markDone(item.id, "given up");
      scheduler.execute(() -> callbacks.failed(item.id, item.lane,
          "not acknowledged 24 hours after it was first sent: given up; it may have been delivered"));
    }
  }

  @Override
  public void close() {
    synchronized (this) {
      closed = true;
      notifyAll();
    }
    try {
      sender.join(5_000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
