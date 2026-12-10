package com.modcron.bridge.protocol;

import java.io.Serial;

/**
 * The other side broke the protocol: a frame that does not decrypt, does not parse, or comes out of turn. The
 * connection it came on cannot be used any more.
 */
public class ProtocolViolation extends RuntimeException {
  @Serial private static final long serialVersionUID = 1L;

  /**
   * Makes one with words only.
   *
   * @param words what was wrong, in words
   */
  public ProtocolViolation(String words) {
    super(words);
  }

  /**
   * Makes one with words and the failure behind them.
   *
   * @param words what was wrong, in words
   * @param cause the underlying failure
   */
  public ProtocolViolation(String words, Throwable cause) {
    super(words, cause);
  }
}
