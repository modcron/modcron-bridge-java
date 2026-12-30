package com.modcron.bridge.protocol.session;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.UUID;

/**
 * What a session tells its side. Called on the thread that delivers the connection's messages, one at a time and in
 * order; a slow listener holds back reading from the connection.
 */
public interface SessionListener {
  /**
   * Both {@code hello}s have passed and the versions match: frames may be sent.
   *
   * @param session the session
   * @param other the other side's {@code hello}
   */
  void opened(Session session, Hello other);

  /**
   * A frame arrived (not {@code hello}, {@code bye}, {@code ping} or {@code pong}: the session handles those).
   *
   * @param session the session
   * @param frame the frame
   */
  void frame(Session session, Frame frame);

  /**
   * A whole JSON frame has arrived and is about to be read: its side may count it first, and refuse it before anything
   * is built from it (a frame of many tiny records costs many times its text once it is read). The default reads
   * everything.
   *
   * <p>A refused message or answer is never read: {@link #refused(Session, UUID, Refusal)} is told its id. Any other
   * refused frame ends the session, with the refusal's words.
   *
   * <p>Called on the thread that delivers the connection's messages, one frame at a time, as the other methods are.
   * The array is the reader's own buffer, passed without a copy: the frame is read from these very bytes after this
   * returns, so they must not be kept or changed. If it throws, the session ends, as when any other method here
   * throws ("this side failed: …").
   *
   * @param session the session
   * @param json the frame's JSON, exactly the bytes it is read from if it is not refused
   * @return null to read it, or why not
   */
  default Refusal beforeRead(Session session, byte[] json) {
    return null;
  }

  /**
   * A message or answer was refused by {@link #beforeRead(Session, byte[])} and not read. The default sends the other
   * side an {@code ack} with the refusal's result and words, on a thread of its own; the message's attachment chunks
   * still come, to {@link #chunk(Session, Chunk)}, and are its side's to drop. The default starts a thread for each
   * refusal, in no set order: a side that refuses often sends through an ordered sender of its own, as the app
   * library's intake does.
   *
   * <p>A message refused {@link Frame.Result#BUSY} comes again, with the same id and its chunks, on the same session
   * or a later one: a side that drops the chunks of a refused id stops dropping them when the message comes again.
   *
   * @param session the session
   * @param id the message's id
   * @param refusal the refusal
   */
  default void refused(Session session, UUID id, Refusal refusal) {
    // never written on the reading thread (see Session): a reader waiting to write cannot read
    boolean started = session.apart(() -> {
      try {
        session.send(new Frame.Ack(id, refusal.result(), refusal.words()));
      } catch (SessionClosed e) {
        // nobody to tell
      }
    });
    if (!started) {
      session.close("this side cannot answer now: it has no free thread");
    }
  }

  /**
   * Why a frame is not read.
   *
   * @param result what the other side is told: {@link Frame.Result#TOO_LARGE} for never, {@link Frame.Result#BUSY}
   *     for not now, or {@link Frame.Result#REFUSED}
   * @param words why, for the other side
   */
  record Refusal(Frame.Result result, String words) {
    /**
     * Checks it.
     *
     * @param result what the other side is told; not taken or repeat
     * @param words why, not blank
     */
    public Refusal {
      Objects.requireNonNull(result, "result");
      if (result == Frame.Result.TAKEN || result == Frame.Result.REPEAT) {
        throw new IllegalArgumentException("a refusal is not " + result.wire());
      }
      if (words == null || words.isBlank()) {
        throw new IllegalArgumentException("a refusal says why");
      }
    }
  }

  /**
   * An attachment chunk arrived.
   *
   * @param session the session
   * @param chunk the chunk
   */
  void chunk(Session session, Chunk chunk);

  /**
   * Bytes arrived, in the order sent; only in a session whose purpose carries bytes
   * ({@link com.modcron.bridge.protocol.pairing.Purpose.Carries#BYTES}). Until this returns, nothing more is read from
   * the connection, which holds back the other side; it may take as long as it needs, and that time is not counted as
   * silence of the other side. When the session closes meanwhile, {@link #closed} comes on another thread. The default
   * closes the session in words.
   *
   * @param session the session
   * @param data the bytes; they may be kept
   */
  default void bytes(Session session, ByteBuffer data) {
    session.close("this side takes no bytes");
  }

  /**
   * The other side has sent its last bytes ({@link Session#sendEnd()}); this side may go on sending its own. Only in a
   * session whose purpose carries bytes. The default closes the session in words.
   *
   * @param session the session
   */
  default void end(Session session) {
    session.close("this side takes no bytes");
  }

  /**
   * The session is over. Called once, whether it opened or not. In a session that carries messages it can come on
   * another thread while {@link #opened} is under way. In one that carries bytes it comes only after {@code opened} has
   * returned (unless {@code opened} itself closed the session).
   *
   * @param session the session
   * @param reason why, in words: the other side's {@code bye} reason when it sent one
   */
  void closed(Session session, String reason);
}
