package com.modcron.bridge.internal;

import com.modcron.bridge.protocol.FrameCodec;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * The ids this side has taken, with what it answered, kept at least 24 hours: one {@link RecordFile} per hour
 * ({@code yyyyMMddHH.ids}), records {@code {id, at, result, words}}. Files older than 25 hours are deleted.
 */
public final class SeenIds implements AutoCloseable {
  /** How long an id is remembered at least. */
  public static final Duration KEPT = Duration.ofHours(24);

  private static final Duration KEPT_ON_DISK = Duration.ofHours(25);
  private static final DateTimeFormatter HOUR = DateTimeFormatter.ofPattern("yyyyMMddHH").withZone(ZoneOffset.UTC);
  private static final JsonMapper JSON = FrameCodec.mapper();
  private static final byte SEEN = 'T';

  /**
   * What this side answered to a message it took.
   *
   * @param at when
   * @param result the acknowledgement result ({@code taken} or {@code refused})
   * @param words for refused, why
   */
  public record Seen(Instant at, String result, String words) {}

  private final Path dir;
  private final Map<UUID, Seen> seen = new HashMap<>();
  private final TreeMap<String, RecordFile> files = new TreeMap<>();

  private SeenIds(Path dir) {
    this.dir = dir;
  }

  /**
   * Opens the store, reading back what is there.
   *
   * @param dir its folder
   * @param now the time now
   * @return the store
   */
  public static SeenIds open(Path dir, Instant now) {
    SeenIds store = new SeenIds(dir);
    store.load(now);
    return store;
  }

  private void load(Instant now) {
    try {
      Files.createDirectories(dir);
      try (Stream<Path> list = Files.list(dir)) {
        for (Path file : list.filter(p -> p.getFileName().toString().matches("\\d{10}\\.ids")).sorted().toList()) {
          String hour = file.getFileName().toString().substring(0, 10);
          RecordFile.Contents contents = RecordFile.read(file);
          for (RecordFile.Read read : contents.records()) {
            JsonNode json = JSON.readTree(read.body());
            seen.put(UUID.fromString(json.get("id").asString()), new Seen(Instant.parse(json.get("at").asString()),
                json.get("result").asString(), json.path("words").asString(null)));
          }
          files.put(hour, RecordFile.open(file, contents.validLength()));
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot open the ids seen in " + dir, e);
    }
    expire(now);
  }

  /**
   * What this side answered to a message, if it took it.
   *
   * @param id the message id
   * @return what it answered, or null if it has not taken it
   */
  public synchronized Seen get(UUID id) {
    return seen.get(id);
  }

  /**
   * Notes a message as taken (or refused). Not on disk until {@link Mark#force()}.
   *
   * @param id the message id
   * @param at when
   * @param result {@code taken} or {@code refused}
   * @param words for refused, why
   * @return a mark to force to disk before acknowledging
   */
  public synchronized Mark record(UUID id, Instant at, String result, String words) {
    seen.put(id, new Seen(at, result, words));
    String hour = HOUR.format(at);
    RecordFile file = files.computeIfAbsent(hour, h -> RecordFile.open(dir.resolve(h + ".ids"), 0));
    ObjectNode json = JSON.createObjectNode().put("id", id.toString()).put("at", at.toString()).put("result", result);
    if (words != null) {
      json.put("words", words);
    }
    long end = file.append(SEEN, JSON.writeValueAsBytes(json));
    if (files.size() > 1 && !hour.equals(files.firstKey())) {
      expire(at);
    }
    return new Mark(file, end);
  }

  /** {@return how many ids are remembered} */
  public synchronized int size() {
    return seen.size();
  }

  /**
   * Forgets ids older than 25 hours, and their files.
   *
   * @param now the time now
   */
  public synchronized void expire(Instant now) {
    Instant limit = now.minus(KEPT_ON_DISK);
    String oldestKept = HOUR.format(limit);
    Iterator<Map.Entry<String, RecordFile>> it = files.entrySet().iterator();
    while (it.hasNext()) {
      Map.Entry<String, RecordFile> entry = it.next();
      if (entry.getKey().compareTo(oldestKept) >= 0) {
        break;
      }
      entry.getValue().close();
      try {
        Files.deleteIfExists(entry.getValue().path());
      } catch (IOException e) {
        throw new UncheckedIOException("cannot delete " + entry.getValue().path().getFileName(), e);
      }
      it.remove();
    }
    seen.values().removeIf(s -> s.at().isBefore(limit));
  }

  @Override
  public synchronized void close() {
    for (RecordFile file : files.values()) {
      file.force(file.size());
      file.close();
    }
    files.clear();
  }

  /** A record written but perhaps not yet on disk. */
  public static final class Mark {
    private final RecordFile file;
    private final long end;

    Mark(RecordFile file, long end) {
      this.file = file;
      this.end = end;
    }

    /** Returns once the record is on disk; one force serves every record written before it. */
    public void force() {
      file.force(end);
    }
  }
}
