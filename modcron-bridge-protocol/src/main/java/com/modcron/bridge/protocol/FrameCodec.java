package com.modcron.bridge.protocol;

import com.modcron.bridge.protocol.noise.NoiseTransport;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns frames into transport plaintexts and back: one kind byte, then the body. A JSON frame longer than one
 * transport message is cut into parts ({@code j} … {@code J}).
 */
public final class FrameCodec {
  /** Kind byte of a JSON frame, or of the last part of one. */
  public static final byte JSON = 0x4A;
  /** Kind byte of a part of a JSON frame, more following. */
  public static final byte JSON_PART = 0x6A;
  /** Kind byte of a binary chunk. */
  public static final byte BINARY = 0x42;
  /** Kind byte of plain bytes, in a session whose purpose carries bytes only. */
  public static final byte BYTES = 0x53;
  /** Kind byte of the end of one direction's bytes, in a session whose purpose carries bytes only. */
  public static final byte END = 0x45;

  /** The most JSON one transport message carries. */
  public static final int MAX_PART_BYTES = NoiseTransport.MAX_PLAINTEXT_BYTES - 1;
  /** The longest JSON part of a frame: larger data goes in attachments. A fixed rule of the protocol. */
  public static final int MAX_JSON_BYTES = 16 << 20;

  /** The most plain bytes one transport message carries. */
  public static final int MAX_BYTES_DATA_BYTES = NoiseTransport.MAX_PLAINTEXT_BYTES - 1;

  /** The most attachment data one chunk carries. */
  public static final int MAX_CHUNK_DATA_BYTES = NoiseTransport.MAX_PLAINTEXT_BYTES - 1 - Chunk.HEADER_BYTES;

  private static final JsonMapper MAPPER = JsonMapper.builder()
      .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
      .build();

  private FrameCodec() {}

  /** {@return the JSON mapper frames are written and read with} */
  public static JsonMapper mapper() {
    return MAPPER;
  }

  /**
   * Refuses, in words, a frame whose JSON part is over {@link #MAX_JSON_BYTES}: the sender says so before anything is
   * sent, as the receiving side would end the link on it.
   *
   * @param frame the frame
   * @param what what it is, for the words ("the event", "the answer")
   * @throws IllegalArgumentException if its JSON part is too long
   */
  public static void requireJsonWithinLimit(Frame frame, String what) {
    long bytes = jsonBytes(frame);
    if (bytes > MAX_JSON_BYTES) {
      throw new IllegalArgumentException(what + " is " + Sizes.exact(bytes) + " of JSON (" + Sizes.inWords(bytes)
          + "); the JSON part is at most " + Sizes.limit(MAX_JSON_BYTES) + ": "
          + "put large data in an attachment");
    }
  }

  /**
   * Counts a frame's JSON bytes without keeping them.
   *
   * @param frame the frame
   * @return the length of its JSON
   */
  public static long jsonBytes(Frame frame) {
    long[] count = new long[1];
    java.io.OutputStream counter = new java.io.OutputStream() {
      @Override
      public void write(int b) {
        count[0]++;
      }

      @Override
      public void write(byte[] b, int off, int len) {
        count[0] += len;
      }
    };
    MAPPER.writeValue(counter, frame);
    return count[0];
  }

  /**
   * Writes a frame as one or more transport plaintexts.
   *
   * @param frame the frame
   * @return the plaintexts, to be sent one after the other with nothing between them
   */
  public static Encoded encode(Frame frame) {
    byte[] json = MAPPER.writeValueAsBytes(frame);
    List<byte[]> parts = new ArrayList<>(json.length / MAX_PART_BYTES + 1);
    int at = 0;
    do {
      int length = Math.min(MAX_PART_BYTES, json.length - at);
      byte[] part = new byte[length + 1];
      part[0] = at + length < json.length ? JSON_PART : JSON;
      System.arraycopy(json, at, part, 1, length);
      parts.add(part);
      at += length;
    } while (at < json.length);
    return new Encoded(parts, json.length);
  }

  /**
   * Reads one whole JSON frame.
   *
   * @param json the frame's JSON, as {@link Reader#readUnparsed(byte[])} gave it
   * @return the frame
   * @throws ProtocolViolation if it does not read
   */
  public static Frame parse(byte[] json) {
    try {
      return MAPPER.readValue(json, Frame.class);
    } catch (JacksonException e) {
      throw new ProtocolViolation("a frame that does not read: " + e.getOriginalMessage(), e);
    }
  }

  /**
   * Reads only the kind and the id of a JSON frame, without building it: a streaming scan with the same mapper that
   * {@link #parse(byte[])} uses, which skips everything else. A frame of tiny records costs many times its text when
   * it is built; this costs next to nothing beyond the bytes. Where a key comes twice it takes what the parse takes:
   * the first {@code "t"} (the kind decides what the frame is read as) and the last {@code "id"}.
   *
   * @param json the frame's JSON
   * @return its kind ({@code "msg"}, {@code "answer"} and so on) and id, each null when it has none
   * @throws ProtocolViolation if it is not a JSON object
   */
  public static Peek peek(byte[] json) {
    String type = null;
    UUID id = null;
    try (JsonParser parser = MAPPER.createParser(json)) {
      if (parser.nextToken() != JsonToken.START_OBJECT) {
        throw new ProtocolViolation("a frame that is not a JSON object");
      }
      for (String name = parser.nextName(); name != null; name = parser.nextName()) {
        JsonToken value = parser.nextToken();
        if (name.equals("t") && value == JsonToken.VALUE_STRING && type == null) {
          type = parser.getString();
        } else if (name.equals("id")) {
          id = value == JsonToken.VALUE_STRING ? uuid(parser.getString()) : null;
          parser.skipChildren();
        } else {
          parser.skipChildren();
        }
      }
    } catch (JacksonException e) {
      throw new ProtocolViolation("a frame that does not read: " + e.getOriginalMessage(), e);
    }
    return new Peek(type, id);
  }

  private static UUID uuid(String text) {
    try {
      return UUID.fromString(text);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * What {@link #peek(byte[])} found.
   *
   * @param type the frame's kind, its {@code "t"}, or null
   * @param id its {@code "id"}, or null when it has none or it is not a UUID
   */
  public record Peek(String type, UUID id) {
    /** {@return whether it is a message or an answer: a frame that is acknowledged} */
    public boolean isMessage() {
      return "msg".equals(type) || "answer".equals(type);
    }
  }

  /**
   * Writes a chunk as one transport plaintext.
   *
   * @param chunk the chunk, with at most {@link #MAX_CHUNK_DATA_BYTES} of data
   * @return the plaintext
   */
  public static byte[] encode(Chunk chunk) {
    ByteBuffer data = chunk.data();
    if (data.remaining() > MAX_CHUNK_DATA_BYTES) {
      throw new IllegalArgumentException("a chunk carries at most " + MAX_CHUNK_DATA_BYTES + " bytes");
    }
    ByteBuffer out = ByteBuffer.allocate(1 + Chunk.HEADER_BYTES + data.remaining());
    out.put(BINARY);
    out.putLong(chunk.messageId().getMostSignificantBits());
    out.putLong(chunk.messageId().getLeastSignificantBits());
    out.putInt(chunk.attachment());
    out.putInt((int) chunk.offset());
    out.put(data);
    return out.array();
  }

  /**
   * A frame written as transport plaintexts.
   *
   * @param parts the plaintexts in order
   * @param jsonBytes the length of the frame's JSON
   */
  public record Encoded(List<byte[]> parts, int jsonBytes) {
    /**
     * Copies the list.
     *
     * @param parts the plaintexts in order
     * @param jsonBytes the length of the frame's JSON
     */
    public Encoded {
      parts = List.copyOf(parts);
    }
  }

  /**
   * Reads transport plaintexts back into frames and chunks, joining parts. One per connection and direction; not safe
   * for several threads at once.
   */
  public static final class Reader {
    private final long maxJsonBytes;
    // the parts as they came, kind byte and all: joined once, when the last one is in
    private List<byte[]> pending;
    private long pendingBytes;
    private int lastJsonBytes;

    /**
     * Makes a reader.
     *
     * @param maxJsonBytes the longest JSON frame taken; longer is a protocol violation
     */
    public Reader(long maxJsonBytes) {
      this.maxJsonBytes = maxJsonBytes;
    }

    /**
     * Reads one plaintext.
     *
     * @param plaintext a decrypted transport message
     * @return a {@link Frame}, a {@link Chunk}, or {@code null} when a JSON frame is not complete yet
     * @throws ProtocolViolation if it cannot be read
     */
    public Object read(byte[] plaintext) {
      Object read = readUnparsed(plaintext);
      return read instanceof byte[] json ? parse(json) : read;
    }

    /**
     * Reads one plaintext, but leaves a whole JSON frame unread, so that its side can look at it first (count it, or
     * refuse it) and then {@link FrameCodec#parse(byte[]) parse} it.
     *
     * @param plaintext a decrypted transport message
     * @return a JSON frame's bytes ({@code byte[]}), a {@link Chunk}, or {@code null} when a JSON frame is not complete
     *     yet
     * @throws ProtocolViolation if it cannot be read
     */
    public Object readUnparsed(byte[] plaintext) {
      if (plaintext.length == 0) {
        throw new ProtocolViolation("an empty frame");
      }
      byte kind = plaintext[0];
      if (pending != null && kind != JSON && kind != JSON_PART) {
        throw new ProtocolViolation("a frame came between the parts of a JSON frame");
      }
      return switch (kind) {
        case JSON_PART -> {
          append(plaintext);
          yield null;
        }
        case JSON -> {
          byte[] json;
          if (pending == null) {
            json = Arrays.copyOfRange(plaintext, 1, plaintext.length);
          } else {
            append(plaintext);
            json = joined();
          }
          lastJsonBytes = json.length;
          yield json;
        }
        case BINARY -> chunk(plaintext);
        default -> throw new ProtocolViolation("unknown frame kind 0x" + Integer.toHexString(kind & 0xff));
      };
    }

    /** {@return the length of the JSON of the last frame read, as it came: no frame is written again to measure it} */
    public int lastJsonBytes() {
      return lastJsonBytes;
    }

    private void append(byte[] plaintext) {
      if (pending == null) {
        pending = new ArrayList<>();
        pendingBytes = 0;
      }
      if (pendingBytes + plaintext.length - 1 > maxJsonBytes) {
        throw new ProtocolViolation(maxJsonBytes == MAX_JSON_BYTES ? "JSON part over 16 MB"
            : "a JSON frame longer than " + maxJsonBytes + " bytes");
      }
      pending.add(plaintext);
      pendingBytes += plaintext.length - 1;
    }

    private byte[] joined() {
      byte[] json = new byte[(int) pendingBytes];
      int at = 0;
      for (byte[] part : pending) {
        System.arraycopy(part, 1, json, at, part.length - 1);
        at += part.length - 1;
      }
      pending = null;
      return json;
    }

    private static Chunk chunk(byte[] plaintext) {
      if (plaintext.length < 1 + Chunk.HEADER_BYTES) {
        throw new ProtocolViolation("a chunk shorter than its header");
      }
      ByteBuffer in = ByteBuffer.wrap(plaintext, 1, plaintext.length - 1);
      UUID id = new UUID(in.getLong(), in.getLong());
      int attachment = in.getInt();
      long offset = Integer.toUnsignedLong(in.getInt());
      if (attachment < 0) {
        throw new ProtocolViolation("a chunk with an attachment index past 2^31");
      }
      return new Chunk(id, attachment, offset, in.slice());
    }
  }
}
