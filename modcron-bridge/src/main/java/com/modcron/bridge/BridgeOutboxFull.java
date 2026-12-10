package com.modcron.bridge;

import java.io.Serial;

/** The outbox holds its most messages or bytes: the event was not taken. The words say how full it is and since when the other side is away. */
public final class BridgeOutboxFull extends BridgeException {
  @Serial private static final long serialVersionUID = 1L;

  /**
   * Makes one.
   *
   * @param words what happened
   */
  public BridgeOutboxFull(String words) {
    super(words);
  }
}
