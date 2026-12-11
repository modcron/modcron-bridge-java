package com.modcron.bridge.protocol.session;

import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * The connecting side's dialler loop: opens a connection to the listening side through a {@link Dialler} (the JDK's own
 * client unless told otherwise), starts a session on it, and when it closes connects again with backoff (1 s, doubling
 * to at most 60 s, ±20 % jitter; back to 1 s once a session has opened). An opening that gets no answer is given up
 * after {@link #OPEN_TIMEOUT} and tried again, and {@link #close()} never waits on one.
 */
public final class Connector implements AutoCloseable {
  /** The first wait before connecting again. */
  public static final Duration FIRST_BACKOFF = Duration.ofSeconds(1);
  /** The longest wait before connecting again. */
  public static final Duration MAX_BACKOFF = Duration.ofSeconds(60);
  /** The longest an opening (TCP, TLS and the WebSocket upgrade) may take before it is given up and tried again. */
  public static final Duration OPEN_TIMEOUT = Duration.ofSeconds(10);
  /** The largest WebSocket message this side takes: a Noise message is at most 65,535 bytes. */
  public static final int MAX_MESSAGE_BYTES = Dialler.MAX_MESSAGE_BYTES;

  private final URI address;
  private final Dialler dialler;
  private final Function<Link, Session> sessions;
  private final ScheduledExecutorService scheduler;
  private final Random jitter;
  private final Duration firstBackoff;
  private final Duration maxBackoff;
  private final Duration openTimeout;
  private final Object lock = new Object();
  private Duration backoff;
  private boolean stopped;
  private ScheduledFuture<?> pending;
  private Session current;
  private Link link;
  private CompletableFuture<Link> opening;
  /** Numbers each attempt, so a late callback can tell whether the opening or link it holds is still the current one. */
  private long attempts;
  private long openingAttempt;
  private long linkAttempt;

  /**
   * Makes a connector on the JDK's own client; call {@link #start()} to connect.
   *
   * @param address the listening side's WebSocket address ({@code ws://} or {@code wss://})
   * @param sessions starts a connecting session on a new link ({@link Session#connecting})
   * @param scheduler runs the waits between attempts
   * @param jitter spreads the waits (seed it in tests)
   */
  public Connector(URI address, Function<Link, Session> sessions, ScheduledExecutorService scheduler,
      Random jitter) {
    this(address, sessions, scheduler, jitter, Dialler.jdk());
  }

  /**
   * Makes a connector on a dialler of the host's own (its sockets, counted and closed by the host).
   *
   * @param address the listening side's WebSocket address
   * @param sessions starts a connecting session on a new link
   * @param scheduler runs the waits between attempts
   * @param jitter spreads the waits
   * @param dialler opens the connections (closed with the connector)
   */
  public Connector(URI address, Function<Link, Session> sessions, ScheduledExecutorService scheduler,
      Random jitter, Dialler dialler) {
    this(address, sessions, scheduler, jitter, dialler, FIRST_BACKOFF, MAX_BACKOFF, OPEN_TIMEOUT);
  }

  /**
   * Makes a connector on the JDK's own client with other backoff times (for tests).
   *
   * @param address the listening side's WebSocket address
   * @param sessions starts a connecting session on a new link
   * @param scheduler runs the waits between attempts
   * @param jitter spreads the waits
   * @param firstBackoff the first wait
   * @param maxBackoff the longest wait
   */
  public Connector(URI address, Function<Link, Session> sessions, ScheduledExecutorService scheduler,
      Random jitter, Duration firstBackoff, Duration maxBackoff) {
    this(address, sessions, scheduler, jitter, Dialler.jdk(), firstBackoff, maxBackoff, OPEN_TIMEOUT);
  }

  /**
   * Makes a connector with other backoff and opening times (for tests).
   *
   * @param address the listening side's WebSocket address
   * @param sessions starts a connecting session on a new link
   * @param scheduler runs the waits between attempts
   * @param jitter spreads the waits
   * @param dialler opens the connections (closed with the connector)
   * @param firstBackoff the first wait
   * @param maxBackoff the longest wait
   * @param openTimeout the longest an opening may take
   */
  public Connector(URI address, Function<Link, Session> sessions, ScheduledExecutorService scheduler,
      Random jitter, Dialler dialler, Duration firstBackoff, Duration maxBackoff, Duration openTimeout) {
    this.address = address;
    this.sessions = sessions;
    this.scheduler = scheduler;
    this.jitter = jitter;
    this.dialler = dialler;
    this.firstBackoff = firstBackoff;
    this.maxBackoff = maxBackoff;
    this.backoff = firstBackoff;
    this.openTimeout = openTimeout;
  }

  /** Connects now, and again whenever the connection is lost, until {@link #close()}. */
  public void start() {
    synchronized (lock) {
      if (stopped || pending != null || opening != null || link != null) {
        return;
      }
      pending = scheduler.schedule(this::attempt, 0, TimeUnit.MILLISECONDS);
    }
  }

  /** {@return the current session, or null while not connected} */
  public Session session() {
    synchronized (lock) {
      return current;
    }
  }

  /** Drops the current connection at once (as if the network failed); it is made again after the backoff. */
  public void cut() {
    Link open;
    synchronized (lock) {
      open = link;
    }
    if (open != null) {
      open.close("cut");
    }
  }

  /**
   * Stops connecting and closes the current session, if any. Returns at once: an opening still under way is given
   * up, and the dialler is closed.
   */
  @Override
  public void close() {
    Session session;
    CompletableFuture<Link> open;
    synchronized (lock) {
      stopped = true;
      if (pending != null) {
        pending.cancel(false);
      }
      session = current;
      open = opening;
    }
    if (open != null) {
      open.cancel(true);
    }
    if (session != null) {
      session.close("the other side stopped");
    }
    dialler.close();
  }

  /** Tells the connector a session opened: the next wait starts from the first again. */
  public void opened() {
    synchronized (lock) {
      backoff = firstBackoff;
    }
  }

  private void attempt() {
    synchronized (lock) {
      pending = null;
      if (stopped) {
        return;
      }
    }
    long number;
    synchronized (lock) {
      number = ++attempts;
    }
    Connection connection = new Connection(number);
    CompletableFuture<Link> open;
    try {
      open = dialler.dial(address, openTimeout, connection);
    } catch (RuntimeException e) {
      retry();
      return;
    }
    synchronized (lock) {
      opening = open;
      openingAttempt = number;
    }
    // a dialler that never settles is given up a little after its own time
    var guard = scheduler.schedule(() -> open.cancel(true), openTimeout.toMillis() + 1_000, TimeUnit.MILLISECONDS);
    var unused = open.whenComplete((opened, failure) -> {
      guard.cancel(false);
      synchronized (lock) {
        if (openingAttempt == number) {
          opening = null;
        }
      }
      if (failure != null) {
        retry();
      } else {
        connection.opened(opened);
      }
    });
  }

  private void retry() {
    synchronized (lock) {
      link = null;
      current = null;
      if (stopped || pending != null) {
        return;
      }
      long millis = backoff.toMillis();
      long spread = Math.round(millis * (0.8 + 0.4 * jitter.nextDouble()));
      backoff = backoff.multipliedBy(2).compareTo(maxBackoff) > 0 ? maxBackoff : backoff.multipliedBy(2);
      pending = scheduler.schedule(this::attempt, spread, TimeUnit.MILLISECONDS);
    }
  }

  /** One connection: holds what arrives until its session has started, and ends it once. */
  private final class Connection implements Dialler.Inbound {
    private final long number;
    private Session session;
    private boolean started;
    private boolean ended;
    private String endReason;
    private final List<ByteBuffer> early = new ArrayList<>();

    Connection(long number) {
      this.number = number;
    }

    void opened(Link opened) {
      synchronized (lock) {
        if (stopped) {
          opened.close("the other side stopped");
          return;
        }
        link = opened;
        linkAttempt = number;
      }
      Session newSession = null;
      try {
        newSession = sessions.apply(opened);
      } catch (SessionClosed e) {
        // closed during its first message: the dialler reports the end
      } catch (RuntimeException e) {
        opened.close("this side failed to start a session: " + e.getMessage());
      }
      List<ByteBuffer> waiting;
      boolean endedEarly;
      String reason;
      synchronized (this) {
        session = newSession;
        this.started = true;
        waiting = List.copyOf(early);
        early.clear();
        endedEarly = ended;
        reason = endReason;
      }
      synchronized (lock) {
        if (linkAttempt == number) {
          current = newSession;
        }
      }
      if (newSession != null) {
        for (ByteBuffer message : waiting) {
          newSession.received(message);
        }
        if (endedEarly) {
          newSession.linkClosed(reason);
        }
      }
      if (endedEarly) {
        retry();
      }
    }

    @Override
    public void received(ByteBuffer message) {
      Session target;
      synchronized (this) {
        if (!started) {
          early.add(message);
          return;
        }
        target = session;
      }
      if (target != null) {
        target.received(message);
      }
    }

    @Override
    public void ended(String reason) {
      Session target;
      synchronized (this) {
        if (ended) {
          return;
        }
        ended = true;
        endReason = reason;
        if (!started) {
          // it ended before it opened, or before its session started: opened() or the failed dial deals with it
          return;
        }
        target = session;
      }
      if (target != null) {
        target.linkClosed(reason);
      }
      retry();
    }
  }
}
