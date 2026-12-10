package com.modcron.bridge.protocol.session;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

/**
 * One WebSocket connection as a session sees it: binary messages out, and a way to close. Whatever hosts the
 * WebSocket (a client, or a server endpoint) implements it, and hands each binary message that arrives to
 * {@link Session#received(ByteBuffer)} and the closing to {@link Session#linkClosed(String)}.
 */
public interface Link {
  /**
   * Sends one binary WebSocket message. Called by one thread at a time, and only after the previous send completed.
   *
   * @param message the whole message
   * @return completes when the message is handed to the network
   */
  CompletableFuture<Void> send(ByteBuffer message);

  /**
   * Closes the connection. Called once; must not block for long.
   *
   * @param reason why, in words (may be shown by the other side's WebSocket library)
   */
  void close(String reason);
}
