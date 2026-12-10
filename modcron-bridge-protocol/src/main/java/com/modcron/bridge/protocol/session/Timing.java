package com.modcron.bridge.protocol.session;

import java.time.Duration;

/**
 * Liveness times: send {@code ping} after {@code pingAfter} without sending anything; the other side is gone after
 * {@code goneAfter} without a frame from it. The handshake and {@code hello}s must pass within {@code goneAfter}.
 *
 * @param pingAfter quiet time before a ping (protocol: 15 s)
 * @param goneAfter silence after which the other side is gone (protocol: 45 s)
 */
public record Timing(Duration pingAfter, Duration goneAfter) {
  /** The protocol's times: 15 s and 45 s. */
  public static final Timing PROTOCOL = new Timing(Duration.ofSeconds(15), Duration.ofSeconds(45));

  /**
   * Checks the times.
   *
   * @param pingAfter quiet time before a ping
   * @param goneAfter silence after which the other side is gone
   */
  public Timing {
    if (pingAfter.compareTo(goneAfter) >= 0) {
      throw new IllegalArgumentException("pingAfter must be shorter than goneAfter");
    }
  }
}
