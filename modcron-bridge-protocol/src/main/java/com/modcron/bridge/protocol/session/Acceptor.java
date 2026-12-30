package com.modcron.bridge.protocol.session;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.function.Function;

/**
 * The listening side's counterpart of a {@link Connector}: starts a session on each connection accepted and holds it
 * until it is over, also while its handshake is under way, so that closing leaves none behind.
 */
public final class Acceptor implements AutoCloseable {
  private static final String STOPPED = "the other side stopped";

  private final Function<Link, Session> sessions;
  private final Executor executor;
  private final Set<Session> held = ConcurrentHashMap.newKeySet();
  private final Object lock = new Object();
  private boolean closed;

  /**
   * Makes an acceptor.
   *
   * @param sessions starts a listening session on a new link ({@link Session#listening})
   */
  public Acceptor(Function<Link, Session> sessions) {
    this(sessions, Apart.EACH_ITS_THREAD);
  }

  /**
   * Makes an acceptor on the host's threads only.
   *
   * @param sessions starts a listening session on a new link
   * @param executor runs the closing of each session, as the executor given to the sessions
   */
  public Acceptor(Function<Link, Session> sessions, Executor executor) {
    this.sessions = sessions;
    this.executor = executor;
  }

  /**
   * Takes a connection just accepted and starts its session.
   *
   * @param link the connection
   * @return the session to feed, or null when this acceptor is closed: the link has then been closed, in words
   */
  public Session accept(Link link) {
    Session session;
    synchronized (lock) {
      if (!closed) {
        session = sessions.apply(link);
        held.add(session);
      } else {
        session = null;
      }
    }
    if (session == null) {
      link.close(STOPPED);
      return null;
    }
    session.whenOver(() -> held.remove(session));
    return session;
  }

  /** {@return how many sessions are not over yet, those still in their handshake included} */
  public int size() {
    return held.size();
  }

  /** Closes every session and takes no more connections, in the words a {@link Connector} uses. */
  @Override
  public void close() {
    close(STOPPED);
  }

  /**
   * Closes every session, those still in their handshake included, and takes no more connections. The sessions are
   * closed at the same time, so one that accepts nothing more does not hold up the others.
   *
   * @param reason why, in words
   */
  public void close(String reason) {
    List<Session> open;
    synchronized (lock) {
      closed = true;
      open = List.copyOf(held);
    }
    CountDownLatch closing = new CountDownLatch(open.size());
    for (Session session : open) {
      Apart.startOrRun(executor, () -> {
        try {
          session.close(reason);
        } finally {
          closing.countDown();
        }
      });
    }
    try {
      closing.await();
    } catch (InterruptedException e) {
      // they go on closing without this thread
      Thread.currentThread().interrupt();
    }
  }
}
