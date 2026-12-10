package com.modcron.bridge.protocol.session;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;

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
   * An attachment chunk arrived.
   *
   * @param session the session
   * @param chunk the chunk
   */
  void chunk(Session session, Chunk chunk);

  /**
   * The session is over. Called once, whether it opened or not.
   *
   * @param session the session
   * @param reason why, in words: the other side's {@code bye} reason when it sent one
   */
  void closed(Session session, String reason);
}
