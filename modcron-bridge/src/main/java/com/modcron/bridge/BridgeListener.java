package com.modcron.bridge;

import java.util.UUID;

/** Told when the other side comes and goes, and when a message is given up. Called on the bridge's threads. */
public interface BridgeListener {
  /**
   * The other side connected.
   *
   * @param status the status now
   */
  default void up(BridgeStatus status) {}

  /**
   * The other side went away.
   *
   * @param status the status now, with the reason
   */
  default void down(BridgeStatus status) {}

  /**
   * A message left the outbox without being taken: refused, too large, or unacknowledged 24 hours after it was first
   * sent ("it may have been delivered").
   *
   * @param messageId its id
   * @param name the name it was for
   * @param words why
   */
  default void givenUp(UUID messageId, String name, String words) {}
}
