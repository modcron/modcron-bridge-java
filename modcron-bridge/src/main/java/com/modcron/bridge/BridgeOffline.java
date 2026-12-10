package com.modcron.bridge;

import java.io.Serial;

/** The other side is not connected, so a call cannot be made now. (Events wait in the outbox instead.) */
public final class BridgeOffline extends BridgeException {
  @Serial private static final long serialVersionUID = 1L;

  /**
   * Makes one.
   *
   * @param words what happened
   */
  public BridgeOffline(String words) {
    super(words);
  }
}
