package com.modcron.bridge.protocol;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonValue;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.NullNode;

/**
 * A JSON frame, as in the protocol's frame table. Each is one JSON object whose {@code "t"} field names it. Binary
 * chunks of attachments are {@link Chunk}s, not frames of this kind.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "t")
@JsonSubTypes({
  @JsonSubTypes.Type(value = Frame.Hello.class, name = "hello"),
  @JsonSubTypes.Type(value = Frame.Bye.class, name = "bye"),
  @JsonSubTypes.Type(value = Frame.Offers.class, name = "offers"),
  @JsonSubTypes.Type(value = Frame.Msg.class, name = "msg"),
  @JsonSubTypes.Type(value = Frame.Ack.class, name = "ack"),
  @JsonSubTypes.Type(value = Frame.Answer.class, name = "answer"),
  @JsonSubTypes.Type(value = Frame.Withdraw.class, name = "withdraw"),
  @JsonSubTypes.Type(value = Frame.Ping.class, name = "ping"),
  @JsonSubTypes.Type(value = Frame.Pong.class, name = "pong")
})
@JsonInclude(JsonInclude.Include.NON_NULL)
public sealed interface Frame {

  /** What kind of side a side is. */
  enum Kind {
    /** A Modcron server. */
    SERVER("server"),
    /** An app using a bridge library. */
    APP("app");

    private final String wire;

    Kind(String wire) {
      this.wire = wire;
    }

    /** {@return the name on the wire} */
    @JsonValue
    public String wire() {
      return wire;
    }
  }

  /**
   * The first frame each side sends. Frozen: never changes between protocol versions.
   *
   * @param protocol the protocol version this side speaks
   * @param kind server or app
   * @param id the side's stable id
   * @param name the side's name, for showing
   * @param software what software it runs, e.g. {@code modcron-bridge-java/0.1.0}
   * @param maxMessageBytes the largest message it takes
   * @param windowBytes the most unacknowledged bytes it wants in flight towards it
   * @param token the pairing code's token: on a first connection, from the paster only
   */
  record Hello(int protocol, Kind kind, String id, String name, String software, long maxMessageBytes,
      long windowBytes, String token) implements Frame {}

  /**
   * Sent before closing on purpose. Frozen, but for one compatible addition: {@code unpaired}, first sent by 0.2.0,
   * which a side that does not know it ignores.
   *
   * @param reason why, in words
   * @param unpaired whether this side has unpaired: the receiver unpairs too (left out when false)
   */
  record Bye(String reason, @JsonInclude(JsonInclude.Include.NON_DEFAULT) Boolean unpaired) implements Frame {
    /**
     * Never a null {@code unpaired}: a {@code bye} without the field (as every 0.1.0 side sends) does not unpair.
     *
     * @param reason why, in words
     * @param unpaired whether this side has unpaired
     */
    public Bye {
      unpaired = Boolean.TRUE.equals(unpaired);
    }

    /**
     * A {@code bye} that closes without unpairing.
     *
     * @param reason why, in words
     */
    public Bye(String reason) {
      this(reason, false);
    }
  }

  /**
   * What this side takes and what it sends.
   *
   * @param takes the names it takes
   * @param sends the names it sends
   */
  record Offers(List<Take> takes, List<Send> sends) implements Frame {
    /**
     * Never null lists.
     *
     * @param takes the names it takes
     * @param sends the names it sends
     */
    public Offers {
      takes = takes == null ? List.of() : List.copyOf(takes);
      sends = sends == null ? List.of() : List.copyOf(sends);
    }

    /**
     * Tells whether a name is taken.
     *
     * @param name the name
     * @return whether it is among those taken
     */
    public boolean takes(String name) {
      return takes.stream().anyMatch(t -> t.name().equals(name));
    }
  }

  /**
   * A name a side takes.
   *
   * @param name what the other side addresses
   * @param description what it does, in words
   * @param answers whether it answers (a call)
   * @param example an example payload, or JSON null
   */
  record Take(String name, String description, boolean answers, JsonNode example) {
    /**
     * Never a Java null example.
     *
     * @param name what the other side addresses
     * @param description what it does, in words
     * @param answers whether it answers
     * @param example an example payload
     */
    public Take {
      example = example == null ? NullNode.getInstance() : example;
    }
  }

  /**
   * A name a side sends to (an app's event).
   *
   * @param name the name
   * @param description what it is, in words
   * @param example an example payload, or JSON null
   */
  record Send(String name, String description, JsonNode example) {
    /**
     * Never a Java null example.
     *
     * @param name the name
     * @param description what it is, in words
     * @param example an example payload
     */
    public Send {
      example = example == null ? NullNode.getInstance() : example;
    }
  }

  /**
   * One place a message passed.
   *
   * @param id the side's stable id
   * @param name the side's name
   * @param kind server or app
   * @param node what on that side it passed: a node, or e.g. {@code event signup}
   * @param at when
   */
  record Hop(String id, String name, Kind kind, String node, Instant at) {}

  /**
   * An attachment's description; its bytes follow as {@link Chunk}s.
   *
   * @param name its file name
   * @param contentType its media type
   * @param size its length in bytes, at most {@link #MAX_SIZE}
   * @param sha256 its SHA-256, lower-case hexadecimal
   */
  record AttachmentInfo(String name, String contentType, long size, String sha256) {
    /** The largest attachment: chunk offsets are unsigned 32-bit numbers, so 4 GiB less one byte. */
    public static final long MAX_SIZE = 0xFFFF_FFFFL;
  }

  /** A message's priority when it does not give one: the middle of Modcron's scale, 0 (most urgent) to 9. */
  int DEFAULT_PRIORITY = 5;

  /**
   * Whether a priority is on Modcron's scale.
   *
   * @param priority the priority
   * @return whether it is 0 to 9
   */
  static boolean validPriority(int priority) {
    return priority >= 0 && priority <= 9;
  }

  /**
   * Tags as carried: never null, and a tag without a value has the value {@code ""}.
   *
   * @param tags the tags as given, or null
   * @return the tags as carried
   */
  static Map<String, String> carriedTags(Map<String, String> tags) {
    if (tags == null || tags.isEmpty()) {
      return Map.of();
    }
    Map<String, String> carried = new java.util.LinkedHashMap<>();
    tags.forEach((name, value) -> carried.put(name, value == null ? "" : value));
    return java.util.Collections.unmodifiableMap(carried);
  }

  /**
   * A message: to a name, sent or called.
   *
   * @param id its message id
   * @param to the name it is for
   * @param call whether an answer is awaited
   * @param timeoutMs for a call, the time left when it was sent
   * @param payload its JSON payload
   * @param tags its tags, string to string (a tag without a value is {@code ""})
   * @param priority its priority, 0 (most urgent) to 9; left out it is {@link #DEFAULT_PRIORITY}. Carried, not acted
   *     on: order per name is the same whatever the priority. One outside 0–9 still reads, and the receiving side
   *     refuses that message in words (one bad message must not drop the link)
   * @param traceId its trace id
   * @param history where it has been
   * @param attachments its attachments
   */
  record Msg(UUID id, String to, boolean call, Long timeoutMs, JsonNode payload, Map<String, String> tags,
      Integer priority, String traceId, List<Hop> history, List<AttachmentInfo> attachments) implements Frame {
    /**
     * Never null collections, payload or priority.
     *
     * @param id its message id
     * @param to the name it is for
     * @param call whether an answer is awaited
     * @param timeoutMs for a call, the time left when it was sent
     * @param payload its JSON payload
     * @param tags its tags
     * @param priority its priority
     * @param traceId its trace id
     * @param history where it has been
     * @param attachments its attachments
     */
    public Msg {
      payload = payload == null ? NullNode.getInstance() : payload;
      tags = carriedTags(tags);
      priority = priority == null ? DEFAULT_PRIORITY : priority;
      history = history == null ? List.of() : List.copyOf(history);
      attachments = attachments == null ? List.of() : List.copyOf(attachments);
    }
  }

  /**
   * The receiving side's word on a message.
   *
   * @param id the message's id
   * @param result what became of it
   * @param words why, for anything but taken and repeat
   */
  record Ack(UUID id, Result result, String words) implements Frame {}

  /** What became of a message. */
  enum Result {
    /** Taken: handed on, or on disk. */
    TAKEN("taken"),
    /** Taken earlier: not handed on again. */
    REPEAT("repeat"),
    /** Not now: try again later. */
    BUSY("busy"),
    /** Nothing takes this name. */
    UNKNOWN_NAME("unknown-name"),
    /** Larger than this side takes. */
    TOO_LARGE("too-large"),
    /** A call whose time ran out, or that was withdrawn. */
    EXPIRED("expired"),
    /** Refused, in words. */
    REFUSED("refused");

    private final String wire;

    Result(String wire) {
      this.wire = wire;
    }

    /** {@return the name on the wire} */
    @JsonValue
    public String wire() {
      return wire;
    }

    /** {@return whether the sender is done with the message (it is not sent again)} */
    public boolean isFinal() {
      return this != BUSY && this != UNKNOWN_NAME;
    }
  }

  /**
   * The answer to a call; acknowledged like a message.
   *
   * @param id its own message id
   * @param callId the call it answers
   * @param payload the answer's payload
   * @param tags its tags
   * @param attachments its attachments
   * @param error words, when the call failed (then no payload)
   */
  record Answer(UUID id, UUID callId, JsonNode payload, Map<String, String> tags, List<AttachmentInfo> attachments,
      String error) implements Frame {
    /**
     * Never null collections or payload.
     *
     * @param id its own message id
     * @param callId the call it answers
     * @param payload the answer's payload
     * @param tags its tags
     * @param attachments its attachments
     * @param error words, when the call failed
     */
    public Answer {
      payload = payload == null ? NullNode.getInstance() : payload;
      tags = carriedTags(tags);
      attachments = attachments == null ? List.of() : List.copyOf(attachments);
    }
  }

  /**
   * The caller no longer waits for a call.
   *
   * @param id the call's id
   */
  record Withdraw(UUID id) implements Frame {}

  /**
   * Are you there.
   *
   * @param at when it was sent
   */
  record Ping(Instant at) implements Frame {}

  /**
   * Here.
   *
   * @param at when it was sent
   */
  record Pong(Instant at) implements Frame {}
}
