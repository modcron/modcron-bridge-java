package com.modcron.bridge.protocol.session;

import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * The connecting side's dialler loop: opens a connection to the listening side through a {@link Dialler} (the JDK's own
 * client unless told otherwise), starts a session on it, and when it closes connects again with backoff (1 s, doubling
 * to at most 60 s, ±20 % jitter; back to 1 s once a session has opened). An opening that gets no answer is given up
 * after {@link #OPEN_TIMEOUT} and tried again, and {@link #close()} never waits on one. It goes on until it is closed:
 * whatever fails, and also when a dialler does not report that a connection ended whose session is over.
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
  private final Executor executor;
  private final Random jitter;
  private final Duration firstBackoff;
  private final Duration maxBackoff;
  private final Duration openTimeout;
  private final Object lock = new Object();
  private Duration backoff;
  private long lastTryNanos;
  private boolean stopped;
  private ScheduledFuture<?> pending;
  private Session current;
  private Link link;
  private CompletableFuture<Link> opening;
  /** Numbers each attempt, so a late callback can tell whether the opening or link it holds is still the current one. */
  private long attempts;
  private long openingAttempt;
  private long linkAttempt;
  private Consumer<Throwable> dialFailed = cause -> {};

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
   * Makes a connector with other waits, for a host that wants a lost connection back sooner, or later. Each wait is
   * spread by ±20 %, so the longest is a fifth longer than {@code maxBackoff}.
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
    this(address, sessions, scheduler, jitter, dialler, firstBackoff, maxBackoff, openTimeout, Apart.EACH_ITS_THREAD);
  }

  /**
   * Makes a connector on the host's threads only: the scheduler, on which nothing waits, the executor, and the
   * dialler's own.
   *
   * @param address the listening side's WebSocket address
   * @param sessions starts a connecting session on a new link
   * @param scheduler runs the waits between attempts
   * @param jitter spreads the waits
   * @param dialler opens the connections (closed with the connector)
   * @param firstBackoff the first wait
   * @param maxBackoff the longest wait
   * @param openTimeout the longest an opening may take
   * @param executor runs each attempt, as the executor given to the sessions
   */
  public Connector(URI address, Function<Link, Session> sessions, ScheduledExecutorService scheduler,
      Random jitter, Dialler dialler, Duration firstBackoff, Duration maxBackoff, Duration openTimeout,
      Executor executor) {
    this.executor = executor;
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

  /**
   * Has each opening that fails reported, with its cause (refused, no answer in time, an address that does not
   * resolve): the connector itself only tries again. Set it before {@link #start()}. Nothing is reported once the
   * connector is closed.
   *
   * @param told gets the cause; called on the thread that saw the failure, and should return soon
   * @return this connector
   */
  public Connector onDialFailed(Consumer<Throwable> told) {
    dialFailed = told;
    return this;
  }

  /**
   * Dials one time, and not again: for a host that wants to know at once whether a connection can be made. The dialler
   * stays open for other connections.
   *
   * @param address the listening side's WebSocket address
   * @param sessions starts a connecting session on the new link ({@link Session#connecting})
   * @param scheduler gives up an opening that a dialler does not settle
   * @param dialler opens the connection
   * @return the session once it has started, before its handshake (what becomes of it then, its listener hears), or the
   *     cause of the failure. Cancelling it gives the opening up; a session that has started is closed by its own
   *     {@code close}
   */
  public static CompletableFuture<Session> once(URI address, Function<Link, Session> sessions,
      ScheduledExecutorService scheduler, Dialler dialler) {
    return once(address, sessions, scheduler, dialler, OPEN_TIMEOUT);
  }

  /**
   * As {@link #once(URI, Function, ScheduledExecutorService, Dialler)}, with another opening time.
   *
   * @param address the listening side's WebSocket address
   * @param sessions starts a connecting session on the new link
   * @param scheduler gives up an opening that a dialler does not settle
   * @param dialler opens the connection
   * @param openTimeout the longest the opening may take
   * @return the session once it has started, or the cause of the failure
   */
  public static CompletableFuture<Session> once(URI address, Function<Link, Session> sessions,
      ScheduledExecutorService scheduler, Dialler dialler, Duration openTimeout) {
    return once(address, sessions, scheduler, dialler, openTimeout, Apart.EACH_ITS_THREAD);
  }

  /**
   * As {@link #once(URI, Function, ScheduledExecutorService, Dialler, Duration)}, on the host's threads only: this
   * one, the scheduler, on which nothing waits, the executor, and the dialler's own.
   *
   * @param address the listening side's WebSocket address
   * @param sessions starts a connecting session on the new link
   * @param scheduler gives up an opening that a dialler does not settle
   * @param dialler opens the connection
   * @param openTimeout the longest the opening may take
   * @param executor runs the giving up, as the executor given to the sessions
   * @return the session once it has started, or the cause of the failure
   */
  public static CompletableFuture<Session> once(URI address, Function<Link, Session> sessions,
      ScheduledExecutorService scheduler, Dialler dialler, Duration openTimeout, Executor executor) {
    CompletableFuture<Session> result = new CompletableFuture<>();
    Incoming incoming = new Incoming() {
      @Override
      void over() {
        // not dialled again: the session has told its listener
      }
    };
    CompletableFuture<Link> open;
    try {
      open = dialler.dial(address, openTimeout, incoming);
    } catch (RuntimeException e) {
      result.completeExceptionally(e);
      return result;
    }
    var guard = giveUpLater(open, scheduler, openTimeout, executor);
    var unused = open.whenComplete((opened, failure) -> {
      guard.cancel(false);
      if (failure != null) {
        result.completeExceptionally(cause(failure));
        return;
      }
      if (result.isDone()) {
        opened.close("given up");
        return;
      }
      Session session;
      try {
        session = sessions.apply(opened);
      } catch (RuntimeException e) {
        opened.close("this side failed to start a session: " + e.getMessage());
        result.completeExceptionally(e);
        return;
      }
      if (!result.complete(session)) {
        session.close("given up");
      }
      incoming.begin(session);
    });
    var unusedToo = result.whenComplete((session, failure) -> {
      if (result.isCancelled()) {
        open.cancel(true);
      }
    });
    return result;
  }

  /** A dialler that never settles is given up a little after its own time. */
  private static ScheduledFuture<?> giveUpLater(CompletableFuture<Link> open, ScheduledExecutorService scheduler,
      Duration openTimeout, Executor executor) {
    // what waits for the opening goes on from here, so not on the scheduler's thread
    return scheduler.schedule(() -> Apart.startOrRun(executor, () -> open.cancel(true)), openTimeout.toMillis() + 1_000, TimeUnit.MILLISECONDS);
  }

  private static Throwable cause(Throwable failure) {
    Throwable cause = failure;
    while (cause instanceof CompletionException && cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  private void tellDialFailed(Throwable failure) {
    synchronized (lock) {
      if (stopped) {
        return;
      }
    }
    dialFailed.accept(cause(failure));
  }

  /** Connects now, and again whenever the connection is lost, until {@link #close()}. */
  public void start() {
    synchronized (lock) {
      if (stopped || pending != null || opening != null || link != null) {
        return;
      }
      pending = scheduler.schedule(this::attemptApart, 0, TimeUnit.MILLISECONDS);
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

  /**
   * {@return how long ago the connector last began to open a connection, or null when it has not yet}
   */
  public Duration sinceLastTry() {
    synchronized (lock) {
      return attempts == 0 ? null : Duration.ofNanos(Math.max(0, System.nanoTime() - lastTryNanos));
    }
  }

  /** {@return how long until the next try, or null when none is waiting: it is connected, opening or closed} */
  public Duration untilNextTry() {
    synchronized (lock) {
      return pending == null || stopped ? null : Duration.ofNanos(Math.max(0, pending.getDelay(TimeUnit.NANOSECONDS)));
    }
  }

  /**
   * Tries now, when the next try is waiting; the waits after it start from the first again.
   *
   * @return whether a try was waiting (false: it is connected, opening or closed)
   */
  public boolean tryNow() {
    synchronized (lock) {
      if (stopped || pending == null) {
        return false;
      }
      // one that is just coming up finds that it is no longer the pending one, or takes this one's place
      pending.cancel(false);
      backoff = firstBackoff;
      pending = scheduler.schedule(this::attemptApart, 0, TimeUnit.MILLISECONDS);
      return true;
    }
  }

  /**
   * Tells the connector a session opened: the next wait starts from the first again. The connector sees that itself
   * when the connection ends; a host need not call this.
   */
  public void opened() {
    synchronized (lock) {
      backoff = firstBackoff;
    }
  }

  /** Not on the scheduler's thread: a dialler, or the first message of a session, may take time. */
  private void attemptApart() {
    synchronized (lock) {
      if (pending == null) {
        // brought forward by tryNow() just as it came up: the one try has begun already
        return;
      }
      pending = null;
    }
    Apart.startOrRun(executor, this::attempt);
  }

  private void attempt() {
    long number;
    synchronized (lock) {
      if (stopped) {
        return;
      }
      number = ++attempts;
      lastTryNanos = System.nanoTime();
    }
    Connection connection = new Connection(number);
    CompletableFuture<Link> open;
    try {
      open = dialler.dial(address, openTimeout, connection);
    } catch (RuntimeException | Error e) {
      // an Error too, such as no memory for a thread: it passes, and dialling must not have ended by then
      try {
        tellDialFailed(e);
      } finally {
        retry();
      }
      return;
    }
    synchronized (lock) {
      opening = open;
      openingAttempt = number;
    }
    var guard = giveUpLater(open, scheduler, openTimeout, executor);
    var unused = open.whenComplete((opened, failure) -> {
      guard.cancel(false);
      synchronized (lock) {
        if (openingAttempt == number) {
          opening = null;
        }
      }
      if (failure != null) {
        try {
          tellDialFailed(failure);
        } finally {
          retry();
        }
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
      pending = scheduler.schedule(this::attemptApart, spread, TimeUnit.MILLISECONDS);
    }
  }

  /** What a dialler reports of one connection: held until its session has started, then handed on in order. */
  private abstract static class Incoming implements Dialler.Inbound {
    /** Held while messages are handed on, so that one that arrives meanwhile waits for those held before it. */
    private final ReentrantLock handingOn = new ReentrantLock();
    private final List<ByteBuffer> early = new ArrayList<>();
    private Session session;
    private boolean started;
    private boolean ended;
    private String endReason;

    /** {@return whether the connection's session was open at some time} */
    final synchronized boolean hadOpened() {
      return session != null && session.hasOpened();
    }

    /** The connection has ended, and its session, if it has one, was told. Called once. */
    abstract void over();

    /**
     * The session has started: it gets what arrived meanwhile, and what comes from now on.
     *
     * @param newSession the session, or null when it could not start: what arrives is dropped
     */
    final void begin(Session newSession) {
      boolean endedEarly;
      String reason;
      handingOn.lock();
      try {
        List<ByteBuffer> waiting;
        synchronized (this) {
          session = newSession;
          started = true;
          waiting = List.copyOf(early);
          early.clear();
          endedEarly = ended;
          reason = endReason;
        }
        if (newSession != null) {
          for (ByteBuffer message : waiting) {
            newSession.received(message);
          }
        }
      } finally {
        handingOn.unlock();
      }
      if (endedEarly) {
        if (newSession != null) {
          newSession.linkClosed(reason);
        }
        over();
      }
    }

    @Override
    public final void received(ByteBuffer message) {
      Session target;
      synchronized (this) {
        if (!started) {
          early.add(message);
          return;
        }
        target = session;
      }
      if (target != null) {
        handingOn.lock();
        try {
          target.received(message);
        } finally {
          handingOn.unlock();
        }
      }
    }

    @Override
    public final void ended(String reason) {
      Session target;
      synchronized (this) {
        if (ended) {
          return;
        }
        ended = true;
        endReason = reason;
        if (!started) {
          // it ended before it opened, or before its session started: begin() or the failed dial deals with it
          return;
        }
        target = session;
      }
      if (target != null) {
        target.linkClosed(reason);
      }
      over();
    }
  }

  /** One connection of this connector: when it is over, the connector dials again. */
  private final class Connection extends Incoming {
    private final long number;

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
      String failure = null;
      try {
        newSession = sessions.apply(opened);
      } catch (SessionClosed e) {
        failure = e.getMessage();
      } catch (RuntimeException | Error e) {
        failure = "this side failed to start a session: " + e.getMessage();
        opened.close(failure);
      }
      boolean stoppedMeanwhile;
      synchronized (lock) {
        stoppedMeanwhile = stopped;
        if (linkAttempt == number) {
          current = newSession;
        }
      }
      if (stoppedMeanwhile && newSession != null) {
        // close() came while the session was starting, and did not see it
        newSession.close("the other side stopped");
      }
      begin(newSession);
      // the dialler reports each end; if one does not, the connection is over all the same, and is dialled again
      if (failure != null) {
        ended(failure);
      } else if (newSession != null) {
        Session watched = newSession;
        watched.whenOver(() -> ended(watched.closeReason()));
      }
    }

    @Override
    void over() {
      if (hadOpened()) {
        Connector.this.opened();
      }
      retry();
    }
  }
}
