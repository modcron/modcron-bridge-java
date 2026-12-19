package com.modcron.bridge;

import java.util.UUID;

/**
 * Told when the other side comes and goes, and when a message is given up. Called on the bridge's threads.
 *
 * <p>Up and down come one at a time, to one listener after another, in the order they happened, and always in pairs:
 * a listener told down was told up before. So a slow listener holds up the others: hand long work to a thread of your
 * own. A listener that closes the bridge in its {@code up} is told down at once, and the listeners after it hear
 * neither.
 */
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
