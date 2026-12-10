package com.modcron.bridge;

import java.io.Serial;

/**
 * A call had no answer within its time limit. If it had not been acknowledged by then, it was withdrawn: the other side
 * never hands it on.
 */
public final class BridgeTimedOut extends BridgeException {
  @Serial private static final long serialVersionUID = 1L;

  /** Whether the other side had taken the call. */
  private final boolean taken;

  /**
   * Makes one.
   *
   * @param words what happened
   * @param taken whether the other side had taken the call before the time ran out (then it was not withdrawn)
   */
  public BridgeTimedOut(String words, boolean taken) {
    super(words);
    this.taken = taken;
  }

  /** {@return whether the other side had taken the call (and may still act on it); false means it was withdrawn} */
  public boolean taken() {
    return taken;
  }
}
