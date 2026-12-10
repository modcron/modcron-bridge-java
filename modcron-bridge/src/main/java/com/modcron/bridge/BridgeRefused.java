package com.modcron.bridge;

import java.io.Serial;

/** The other side refused a message or a call: nothing takes its name, it is too large, or the other side's handler or flow failed. The words say which. */
public final class BridgeRefused extends BridgeException {
  @Serial private static final long serialVersionUID = 1L;

  /**
   * Makes one.
   *
   * @param words what happened
   */
  public BridgeRefused(String words) {
    super(words);
  }
}
