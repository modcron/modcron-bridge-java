package com.modcron.bridge.protocol;

import java.nio.ByteBuffer;
import java.util.UUID;

/**
 * A binary chunk of an attachment (frame kind {@code B}): which message and attachment it belongs to, where in the
 * attachment it goes, and its bytes.
 */
public final class Chunk {
  /** Bytes of the header after the kind byte: message id, attachment index, offset. */
  public static final int HEADER_BYTES = 16 + 4 + 4;

  private final UUID messageId;
  private final int attachment;
  private final long offset;
  private final ByteBuffer data;

  /**
   * Makes a chunk.
   *
   * @param messageId the message the attachment belongs to
   * @param attachment the attachment's index in the message's list
   * @param offset where in the attachment the data goes
   * @param data the bytes (not copied; the chunk owns them from here)
   */
  public Chunk(UUID messageId, int attachment, long offset, ByteBuffer data) {
    if (attachment < 0 || offset < 0 || offset > 0xFFFF_FFFFL) {
      throw new IllegalArgumentException("a chunk's index and offset are unsigned 32-bit numbers");
    }
    this.messageId = messageId;
    this.attachment = attachment;
    this.offset = offset;
    this.data = data;
  }

  /** {@return the message the attachment belongs to} */
  public UUID messageId() {
    return messageId;
  }

  /** {@return the attachment's index in the message's list} */
  public int attachment() {
    return attachment;
  }

  /** {@return where in the attachment the data goes} */
  public long offset() {
    return offset;
  }

  /** {@return the bytes, as a read-only view} */
  public ByteBuffer data() {
    return data.asReadOnlyBuffer();
  }

  @Override
  public String toString() {
    return "Chunk[" + messageId + " #" + attachment + " @" + offset + ", " + data.remaining() + " bytes]";
  }
}
