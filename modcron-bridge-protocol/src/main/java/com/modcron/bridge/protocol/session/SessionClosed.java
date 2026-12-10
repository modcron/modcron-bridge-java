package com.modcron.bridge.protocol.session;

import java.io.Serial;

/** The session closed: nothing more can be sent on it. */
public class SessionClosed extends RuntimeException {
  @Serial private static final long serialVersionUID = 1L;

  /**
   * Makes one.
   *
   * @param reason why the session closed, in words
   */
  public SessionClosed(String reason) {
    super(reason == null ? "the session closed" : reason);
  }
}
