package com.modcron.bridge.internal;

import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.AttachmentInfo;
import com.modcron.bridge.protocol.FrameCodec;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * The outbox: messages not yet acknowledged, on disk. Append-only segment files ({@code 00000001.seg}, …) of
 * {@link RecordFile} records:
 *
 * <ul>
 *   <li>{@code M}: a message: {@code [u32 header length][header JSON][payload JSON]}; the header is
 *       {@code {seq, createdAt, frame}}, the frame being the {@code msg} or {@code answer} without its payload;
 *   <li>{@code S}: first sent: {@code {id, at}};
 *   <li>{@code D}: done: {@code {id, result}}.
 * </ul>
 *
 * <p>Attachments are files of their own in {@code att/}, on disk before their message is. {@link #append} returns once
 * the message is on disk. Only the oldest segment is ever deleted (when nothing in it is waiting); a mostly done
 * oldest segment is compacted by copying what still waits into the newest.
 */
public final class Outbox implements AutoCloseable {
  /** Thrown when the outbox is full. */
  public static final class Full extends Exception {
    private static final long serialVersionUID = 1L;

    Full(String words) {
      super(words);
    }
  }

  /**
   * A message waiting in the outbox.
   *
   * @param id its message id
   * @param seq its place in the order of the outbox
   * @param createdAt when it was put in
   * @param header the frame without its payload
   * @param bytes payload and attachment bytes
   */
  public record Entry(UUID id, long seq, Instant createdAt, Frame header, long bytes) {
    /** {@return the name it is for, or null for an answer} */
    public String to() {
      return header instanceof Frame.Msg msg ? msg.to() : null;
    }

    /** {@return whether it is an answer to a call} */
    public boolean isAnswer() {
      return header instanceof Frame.Answer;
    }
  }

  private static final Logger LOG = Logger.getLogger(Outbox.class.getName());
  private static final byte MESSAGE = 'M';
  private static final byte SENT = 'S';
  private static final byte DONE = 'D';
  private static final JsonMapper JSON = FrameCodec.mapper();

  private final Path dir;
  private final Path attachments;
  private final int maxMessages;
  private final long maxBytes;
  private final long segmentBytes;
  private final TreeMap<Integer, Segment> segments = new TreeMap<>();
  private final Map<UUID, Located> live = new LinkedHashMap<>();
  private int liveMessages;
  private long liveBytes;
  private long nextSeq = 1;
  private Segment current;

  private static final class Segment {
    final int number;
    final RecordFile file;
    int live;

    Segment(int number, RecordFile file) {
      this.number = number;
      this.file = file;
    }
  }

  private static final class Located {
    Entry entry;
    Segment segment;
    long payloadPosition;
    int payloadLength;
    Instant firstSent;
  }

  private Outbox(Path dir, int maxMessages, long maxBytes, long segmentBytes) {
    this.dir = dir;
    this.attachments = dir.resolve("att");
    this.maxMessages = maxMessages;
    this.maxBytes = maxBytes;
    this.segmentBytes = segmentBytes;
  }

  /**
   * Opens the outbox in a folder, reading back what waits there.
   *
   * @param dir the outbox folder
   * @param maxMessages most events waiting (answers are not counted)
   * @param maxBytes most event bytes waiting
   * @param segmentBytes size at which a new segment file is started
   * @return the outbox
   */
  public static Outbox open(Path dir, int maxMessages, long maxBytes, long segmentBytes) {
    Outbox outbox = new Outbox(dir, maxMessages, maxBytes, segmentBytes);
    outbox.load();
    return outbox;
  }

  private void load() {
    try {
      Files.createDirectories(attachments);
      List<Path> files;
      try (Stream<Path> list = Files.list(dir)) {
        files = list.filter(p -> p.getFileName().toString().matches("\\d{8}\\.seg")).sorted().toList();
      }
      for (Path file : files) {
        RecordFile.Contents contents = RecordFile.read(file);
        if (contents.torn()) {
          LOG.log(Level.WARNING, "outbox: {0} ends in a torn record; cut off after {1} bytes",
              new Object[] {file.getFileName(), contents.validLength()});
        }
        int number = Integer.parseInt(file.getFileName().toString().substring(0, 8));
        Segment segment = new Segment(number, RecordFile.open(file, contents.validLength()));
        segments.put(number, segment);
        for (RecordFile.Read read : contents.records()) {
          replay(segment, read);
        }
      }
      if (segments.isEmpty()) {
        current = newSegment(1);
      } else {
        current = segments.lastEntry().getValue();
      }
      dropOldSegments();
      cleanAttachments();
    } catch (IOException e) {
      throw new UncheckedIOException("cannot open the outbox in " + dir, e);
    }
  }

  private void replay(Segment segment, RecordFile.Read read) {
    switch (read.type()) {
      case MESSAGE -> {
        ByteBuffer body = ByteBuffer.wrap(read.body());
        int headerLength = body.getInt();
        ObjectNode header = (ObjectNode) JSON.readTree(read.body(), 4, headerLength);
        // Not treeToValue: its signature changed in Jackson 3.1, so code compiled against 3.1 fails on 3.0.
        Frame frame = JSON.readerFor(Frame.class).readValue(header.get("frame"));
        long seq = header.get("seq").asLong();
        Instant createdAt = Instant.parse(header.get("createdAt").asString());
        long payloadPosition = read.position() + RecordFile.HEADER_BYTES + 1 + 4 + headerLength;
        int payloadLength = read.body().length - 4 - headerLength;
        Located old = live.get(idOf(frame));
        if (old != null) {
          // a copy made by compaction: the newer place wins
          old.segment.live--;
          old.segment = segment;
          old.payloadPosition = payloadPosition;
          old.payloadLength = payloadLength;
          segment.live++;
        } else {
          Located located = new Located();
          located.entry = new Entry(idOf(frame), seq, createdAt, frame, payloadLength + attachmentBytes(frame));
          located.segment = segment;
          located.payloadPosition = payloadPosition;
          located.payloadLength = payloadLength;
          add(located);
        }
        nextSeq = Math.max(nextSeq, seq + 1);
      }
      case SENT -> {
        JsonNode json = JSON.readTree(read.body());
        Located located = live.get(UUID.fromString(json.get("id").asString()));
        if (located != null && located.firstSent == null) {
          located.firstSent = Instant.parse(json.get("at").asString());
        }
      }
      case DONE -> {
        JsonNode json = JSON.readTree(read.body());
        remove(UUID.fromString(json.get("id").asString()));
      }
      default -> LOG.log(Level.WARNING, "outbox: unknown record type {0} skipped", read.type());
    }
  }

  /**
   * Puts a message in, its attachments copied beside it, and returns once all of it is on disk.
   *
   * @param frame the {@code msg} or {@code answer}, with its payload; its attachment list is filled in here
   * @param attachmentSources files to copy in, with their names and types (for a {@code msg})
   * @param now the time now
   * @return the entry
   * @throws Full if it is an event and the outbox already holds its most messages or bytes
   */
  public Entry append(Frame frame, List<AttachmentSource> attachmentSources, Instant now) throws Full {
    UUID id = idOf(frame);
    List<AttachmentInfo> infos = copyAttachments(id, attachmentSources);
    byte[] payload = JSON.writeValueAsBytes(payloadOf(frame));
    Frame header = withoutPayload(frame, infos);
    long bytes = payload.length + infos.stream().mapToLong(AttachmentInfo::size).sum();
    RecordFile file;
    long end;
    Entry entry;
    synchronized (this) {
      if (!(frame instanceof Frame.Answer)) {
        if (liveMessages >= maxMessages) {
          deleteAttachments(id, infos.size());
          throw new Full("outbox full: " + liveMessages + " messages waiting");
        }
        if (liveBytes + bytes > maxBytes) {
          deleteAttachments(id, infos.size());
          throw new Full("outbox full: " + mib(liveBytes) + " MiB waiting, " + mib(maxBytes) + " MiB at most");
        }
      }
      entry = new Entry(id, nextSeq++, now, header, bytes);
      Located located = writeMessage(entry, payload);
      add(located);
      file = located.segment.file;
      end = file.size();
      rollIfFull();
    }
    file.force(end);
    return entry;
  }

  /**
   * Reads a waiting message back whole: header and payload.
   *
   * @param id its message id
   * @return the frame with its payload, or null if it is no longer waiting
   */
  public synchronized Frame read(UUID id) {
    Located located = live.get(id);
    if (located == null) {
      return null;
    }
    byte[] payload = located.segment.file.read(located.payloadPosition, located.payloadLength);
    JsonNode node = JSON.readTree(payload);
    return withPayload(located.entry.header(), node);
  }

  /**
   * The file holding one of a waiting message's attachments.
   *
   * @param id the message id
   * @param index the attachment's index
   * @return the file
   */
  public Path attachmentFile(UUID id, int index) {
    return attachments.resolve(id + "-" + index);
  }

  /**
   * Notes that a message was sent for the first time (the 24 hours count from here). Not forced to disk.
   *
   * @param id the message id
   * @param at when
   * @return when it was first sent: {@code at}, or an earlier time already noted
   */
  public synchronized Instant markSent(UUID id, Instant at) {
    Located located = live.get(id);
    if (located == null) {
      return at;
    }
    if (located.firstSent == null) {
      located.firstSent = at;
      ObjectNode json = JSON.createObjectNode().put("id", id.toString()).put("at", at.toString());
      current.file.append(SENT, JSON.writeValueAsBytes(json));
    }
    return located.firstSent;
  }

  /**
   * When a message was first sent.
   *
   * @param id the message id
   * @return when, or null if never (or no longer waiting)
   */
  public synchronized Instant firstSent(UUID id) {
    Located located = live.get(id);
    return located == null ? null : located.firstSent;
  }

  /**
   * Takes a message out: acknowledged, given up or refused. Not forced to disk: if the note is lost in a crash, the
   * message is sent again and the other side answers {@code repeat}.
   *
   * @param id the message id
   * @param result what became of it, for the record
   */
  public synchronized void markDone(UUID id, String result) {
    Located located = live.get(id);
    if (located == null) {
      return;
    }
    ObjectNode json = JSON.createObjectNode().put("id", id.toString()).put("result", result);
    current.file.append(DONE, JSON.writeValueAsBytes(json));
    remove(id);
    deleteAttachments(id, attachmentCount(located.entry.header()));
    dropOldSegments();
  }

  /** {@return the waiting messages in the order they were put in} */
  public synchronized List<Entry> waiting() {
    return live.values().stream().map(l -> l.entry).sorted(Comparator.comparingLong(Entry::seq)).toList();
  }

  /**
   * Whether a message is still waiting.
   *
   * @param id the message id
   * @return whether it is
   */
  public synchronized boolean contains(UUID id) {
    return live.containsKey(id);
  }

  /** {@return how many events wait (answers not counted)} */
  public synchronized int waitingMessages() {
    return liveMessages;
  }

  /** {@return how many bytes of events wait} */
  public synchronized long waitingBytes() {
    return liveBytes;
  }

  /** {@return how many segment files there are} */
  public synchronized int segmentCount() {
    return segments.size();
  }

  @Override
  public synchronized void close() {
    for (Segment segment : segments.values()) {
      segment.file.force(segment.file.size());
      segment.file.close();
    }
    segments.clear();
  }

  private Located writeMessage(Entry entry, byte[] payload) {
    ObjectNode header = JSON.createObjectNode();
    header.put("seq", entry.seq());
    header.put("createdAt", entry.createdAt().toString());
    header.set("frame", JSON.valueToTree(entry.header()));
    byte[] headerBytes = JSON.writeValueAsBytes(header);
    ByteBuffer body = ByteBuffer.allocate(4 + headerBytes.length + payload.length);
    body.putInt(headerBytes.length).put(headerBytes).put(payload);
    long end = current.file.append(MESSAGE, body.array());
    Located located = new Located();
    located.entry = entry;
    located.segment = current;
    located.payloadLength = payload.length;
    located.payloadPosition = end - payload.length;
    return located;
  }

  private void add(Located located) {
    live.put(located.entry.id(), located);
    located.segment.live++;
    if (!located.entry.isAnswer()) {
      liveMessages++;
      liveBytes += located.entry.bytes();
    }
  }

  private void remove(UUID id) {
    Located located = live.remove(id);
    if (located == null) {
      return;
    }
    located.segment.live--;
    if (!located.entry.isAnswer()) {
      liveMessages--;
      liveBytes -= located.entry.bytes();
    }
  }

  private void rollIfFull() {
    if (current.file.size() < segmentBytes) {
      return;
    }
    current = newSegment(current.number + 1);
    compactOldest();
    dropOldSegments();
  }

  /** Copies what still waits in the oldest segments into the newest, while they are mostly done. */
  private void compactOldest() {
    long onDisk = segments.values().stream().mapToLong(s -> s.file.size()).sum();
    while (segments.size() > 2 && onDisk > 2 * (liveBytes + segmentBytes)) {
      Segment oldest = segments.firstEntry().getValue();
      List<Located> moving = live.values().stream().filter(l -> l.segment == oldest).toList();
      for (Located located : moving) {
        byte[] payload = oldest.file.read(located.payloadPosition, located.payloadLength);
        Located copy = writeMessage(located.entry, payload);
        oldest.live--;
        located.segment = copy.segment;
        located.payloadPosition = copy.payloadPosition;
        current.live++;
        if (located.firstSent != null) {
          ObjectNode json = JSON.createObjectNode().put("id", located.entry.id().toString())
              .put("at", located.firstSent.toString());
          current.file.append(SENT, JSON.writeValueAsBytes(json));
        }
      }
      current.file.force(current.file.size());
      onDisk -= oldest.file.size();
      deleteSegment(oldest);
    }
  }

  private void dropOldSegments() {
    while (segments.size() > 1) {
      Segment oldest = segments.firstEntry().getValue();
      if (oldest.live > 0 || oldest == current) {
        return;
      }
      deleteSegment(oldest);
    }
  }

  private void deleteSegment(Segment segment) {
    segments.remove(segment.number);
    segment.file.close();
    try {
      Files.deleteIfExists(segment.file.path());
    } catch (IOException e) {
      throw new UncheckedIOException("cannot delete " + segment.file.path().getFileName(), e);
    }
  }

  private Segment newSegment(int number) {
    Path path = dir.resolve(String.format("%08d.seg", number));
    Segment segment = new Segment(number, RecordFile.open(path, 0));
    segments.put(number, segment);
    return segment;
  }

  private List<AttachmentInfo> copyAttachments(UUID id, List<AttachmentSource> sources) {
    List<AttachmentInfo> infos = new ArrayList<>();
    for (int i = 0; i < sources.size(); i++) {
      AttachmentSource source = sources.get(i);
      Path target = attachmentFile(id, i);
      try {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        long size;
        try (InputStream in = new DigestInputStream(Files.newInputStream(source.file()), digest);
            FileChannel out = FileChannel.open(target, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
          OutputStream stream = Channels.newOutputStream(out);
          size = in.transferTo(stream);
          out.force(true);
        }
        if (size > AttachmentInfo.MAX_SIZE) {
          // grown past the limit since it was checked: refused here, where its size is measured
          deleteAttachments(id, i + 1);
          throw new IllegalArgumentException("the attachment " + source.name() + " is " + size
              + " bytes; an attachment is at most " + AttachmentInfo.MAX_SIZE + " (4 GiB less one byte)");
        }
        infos.add(new AttachmentInfo(source.name(), source.contentType(), size,
            HexFormat.of().formatHex(digest.digest())));
      } catch (IOException e) {
        deleteAttachments(id, i + 1);
        throw new UncheckedIOException("cannot copy the attachment " + source.name() + " into the outbox", e);
      } catch (NoSuchAlgorithmException e) {
        throw new IllegalStateException(e);
      }
    }
    if (!sources.isEmpty()) {
      RecordFile.forceDirectory(attachments);
    }
    return infos;
  }

  private void deleteAttachments(UUID id, int count) {
    for (int i = 0; i < count; i++) {
      try {
        Files.deleteIfExists(attachmentFile(id, i));
      } catch (IOException e) {
        LOG.log(Level.WARNING, "outbox: cannot delete an attachment of " + id, e);
      }
    }
  }

  private void cleanAttachments() throws IOException {
    try (Stream<Path> files = Files.list(attachments)) {
      for (Path file : files.toList()) {
        String name = file.getFileName().toString();
        int dash = name.lastIndexOf('-');
        boolean keep = false;
        if (dash > 0) {
          try {
            keep = live.containsKey(UUID.fromString(name.substring(0, dash)));
          } catch (IllegalArgumentException e) {
            keep = false;
          }
        }
        if (!keep) {
          Files.deleteIfExists(file);
        }
      }
    }
  }

  private static UUID idOf(Frame frame) {
    return switch (frame) {
      case Frame.Msg msg -> msg.id();
      case Frame.Answer answer -> answer.id();
      default -> throw new IllegalArgumentException("only msg and answer frames go in the outbox");
    };
  }

  private static JsonNode payloadOf(Frame frame) {
    return frame instanceof Frame.Msg msg ? msg.payload() : ((Frame.Answer) frame).payload();
  }

  private static long attachmentBytes(Frame frame) {
    return attachmentsOf(frame).stream().mapToLong(AttachmentInfo::size).sum();
  }

  private static int attachmentCount(Frame frame) {
    return attachmentsOf(frame).size();
  }

  private static List<AttachmentInfo> attachmentsOf(Frame frame) {
    return frame instanceof Frame.Msg msg ? msg.attachments() : ((Frame.Answer) frame).attachments();
  }

  private static Frame withoutPayload(Frame frame, List<AttachmentInfo> infos) {
    return switch (frame) {
      case Frame.Msg m -> new Frame.Msg(m.id(), m.to(), m.call(), m.timeoutMs(), null, m.tags(), m.priority(),
          m.traceId(), m.history(), infos.isEmpty() ? m.attachments() : infos);
      case Frame.Answer a -> new Frame.Answer(a.id(), a.callId(), null, a.tags(),
          infos.isEmpty() ? a.attachments() : infos, a.error());
      default -> throw new IllegalArgumentException("only msg and answer frames go in the outbox");
    };
  }

  static Frame withPayload(Frame header, JsonNode payload) {
    return switch (header) {
      case Frame.Msg m -> new Frame.Msg(m.id(), m.to(), m.call(), m.timeoutMs(), payload, m.tags(), m.priority(),
          m.traceId(), m.history(), m.attachments());
      case Frame.Answer a -> new Frame.Answer(a.id(), a.callId(), payload, a.tags(), a.attachments(), a.error());
      default -> throw new IllegalArgumentException("only msg and answer frames go in the outbox");
    };
  }

  private static String mib(long bytes) {
    return String.valueOf(bytes / (1024 * 1024));
  }

  /**
   * A file to attach.
   *
   * @param name its name, as the other side sees it
   * @param contentType its media type
   * @param file where it is
   */
  public record AttachmentSource(String name, String contentType, Path file) {}
}
