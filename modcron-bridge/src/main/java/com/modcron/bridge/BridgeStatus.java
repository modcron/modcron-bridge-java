package com.modcron.bridge;

import com.modcron.bridge.protocol.Frame.Take;
import java.time.Instant;
import java.util.List;

/**
 * How the bridge is: paired or not, up or down, since when and why, the counts, and what the other side last said it
 * takes.
 *
 * @param state the state
 * @param otherSide the other side, once known
 * @param since when the state began
 * @param reason why it is down, in words (null when up)
 * @param counts the counts
 * @param otherSideTakes what the other side takes, as it last said (kept while it is away)
 */
public record BridgeStatus(State state, OtherSide otherSide, Instant since, String reason, Counts counts,
    List<Take> otherSideTakes) {

  /** The bridge's state. */
  public enum State {
    /** Not paired, and no pairing code open. */
    UNPAIRED,
    /** A pairing code is open (made here, or pasted here) and the other side has not connected with it yet. */
    PAIRING,
    /** Paired, the other side not connected. */
    DOWN,
    /** Paired and connected. */
    UP
  }

  /**
   * The other side.
   *
   * @param kind {@code server} or {@code app}
   * @param name its name
   * @param id its stable id
   */
  public record OtherSide(String kind, String name, String id) {}

  /**
   * The counts since the bridge started (waiting: now).
   *
   * @param waiting events in the outbox, not yet acknowledged
   * @param sent messages the other side acknowledged as taken
   * @param failed messages refused, too large or given up
   * @param received messages handed to handlers
   * @param repeatsSkipped messages that came again and were not handed on again
   */
  public record Counts(long waiting, long sent, long failed, long received, long repeatsSkipped) {}

  /** {@return whether the other side is connected} */
  public boolean isUp() {
    return state == State.UP;
  }
}
