package com.modcron.bridge.standin;

import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import java.util.function.Function;

/** How the stand-in reaches the app: a WebSocket dialler, or links in memory. Reconnects on its own after a close. */
public interface Wire extends AutoCloseable {
  /**
   * Connects, and again after every close, until closed.
   *
   * @param sessions starts a connecting session on a new link
   */
  void start(Function<Link, Session> sessions);

  /** A session opened: the next wait starts from the first. */
  void opened();

  /** Drops the current connection at once, as a network failure would. */
  void cut();

  @Override
  void close();
}
