package com.modcron.bridge.standin;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Connections in memory between the stand-in and a {@link Bridge}: each direction delivers in order on its own thread,
 * with a bounded number of messages in transit so a slow reader holds the writer back, as TCP does.
 */
public final class MemoryWire implements Wire {
  private final Supplier<Bridge> app;
  private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
  private final long reconnectMillis;
  private final int inTransit;
  private volatile boolean stopped;
  private volatile Pipe current;
  private Function<Link, Session> sessions;
  /** For a test: while set, a send of the app's on a {@link #holdOn} thread completes once this holds (at most 10 s). */
  private volatile java.util.function.BooleanSupplier appSendsDoneWhen;
  private volatile java.util.function.Predicate<Thread> holdOn = thread -> false;
  /** For a test: while set, what the app sends as a connection opens completes once this holds (at most 10 s). */
  private volatile java.util.function.BooleanSupplier appOpeningDoneWhen;
  private volatile boolean appOpeningHeld;
  /** For a test: while set, what the app sends on a half-open connection completes once this holds (at most 10 s). */
  private volatile java.util.function.BooleanSupplier appDeadSendsDoneWhen;
  private volatile boolean appDeadSendHeld;
  /** For a test: while set, the app closing its link waits until this holds (at most 10 s). */
  private volatile java.util.function.BooleanSupplier appCloseWhen;
  /** For a test: the next connection delivers nothing towards the app until this holds (at most 10 s). */
  private volatile java.util.function.BooleanSupplier towardsAppWhen;
  private volatile boolean towardsAppHeld;
  private volatile Pipe heldPipe;
  /** For a test: run on the next connection just before its last handshake step, the other side's hello, is read. */
  private volatile Runnable beforeAppReadsHello;
  /** For a test: run on that connection as soon as the app has read that hello. */
  private volatile Runnable afterAppReadsHello;

  /**
   * Makes a wire.
   *
   * @param app the bridge to connect to, as it is now (it may be restarted)
   * @param reconnectMillis the wait before connecting again
   */
  public MemoryWire(Supplier<Bridge> app, long reconnectMillis) {
    this(app, reconnectMillis, 64);
  }

  /**
   * Makes a wire that holds fewer messages in transit each way, so it backs up sooner.
   *
   * @param app the bridge to connect to, as it is now (it may be restarted)
   * @param reconnectMillis the wait before connecting again
   * @param inTransit how many messages each direction holds before a send waits
   */
  public MemoryWire(Supplier<Bridge> app, long reconnectMillis, int inTransit) {
    this.app = app;
    this.reconnectMillis = reconnectMillis;
    this.inTransit = inTransit;
  }

  @Override
  public void start(Function<Link, Session> newSessions) {
    this.sessions = newSessions;
    var unused = scheduler.schedule(this::connect, 0, TimeUnit.MILLISECONDS);
  }

  @Override
  public void opened() {
    // fixed wait in memory
  }

  private void connect() {
    if (stopped) {
      return;
    }
    Bridge bridge = app.get();
    if (bridge == null) {
      var unused = scheduler.schedule(this::connect, reconnectMillis, TimeUnit.MILLISECONDS);
      return;
    }
    Pipe pipe = new Pipe();
    if (beforeAppReadsHello != null) {
      pipe.beforeHello = beforeAppReadsHello;
      beforeAppReadsHello = null;
      heldPipe = pipe;
    }
    current = pipe;
    // the stand-in's session sends its first message while it is being made, so the app's answer can come back before
    // the pipe knows that session: what comes towards the stand-in waits until it is known, as a real client's does
    CountDownLatch standInKnown = new CountDownLatch(1);
    pipe.toStandIn.delivery.execute(() -> awaitKnown(standInKnown));
    java.util.function.BooleanSupplier towardsApp = towardsAppWhen;
    if (towardsApp != null) {
      towardsAppWhen = null;
      heldPipe = pipe;
      pipe.toApp.delivery.execute(() -> await(towardsApp));
    }
    try {
      pipe.appSession = bridge.accept(pipe.toStandIn);
      pipe.standInSession = sessions.apply(pipe.toApp);
    } catch (RuntimeException e) {
      // the app closing while being connected to (it is being restarted): try again
      pipe.cut("could not connect: " + e.getMessage(), false);
    } finally {
      standInKnown.countDown();
      towardsAppHeld = towardsApp != null;
    }
  }

  private static void awaitKnown(CountDownLatch known) {
    try {
      if (!known.await(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("the stand-in's session was not made within 10 s");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public void cut() {
    Pipe pipe = current;
    if (pipe != null) {
      pipe.cut("cut", false);
    }
  }

  /**
   * Kills the current connection half-open, as a vehicle losing signal does: from now on nothing gets through either
   * way and sending still seems to work, but only one side is told. The other side finds out from its own liveness
   * timeout, or from a newer connection replacing this one.
   *
   * @param appNotices whether the app is told (then the stand-in, deaf, reconnects only once its own timeout fires)
   * @param reconnectMillis when the stand-in is told: the wait before it connects again (set it against the app's
   *     timeout to race it: well before, about the same moment, or after)
   */
  public void halfCut(boolean appNotices, long reconnectMillis) {
    Pipe pipe = current;
    if (pipe != null) {
      pipe.halfCut(appNotices, reconnectMillis);
    }
  }

  /**
   * For a test: from now on a send of the app's made on the calling thread completes only once {@code when} holds (at
   * most 3 s), after it was delivered, so that thread goes on only after what the stand-in did about it has reached
   * the app. Sends on other threads (the app's own) are not held.
   *
   * @param when what must hold before the app's send completes
   */
  public void holdAppSendsUntil(java.util.function.BooleanSupplier when) {
    Thread caller = Thread.currentThread();
    holdOn = thread -> thread == caller;
    appSendsDoneWhen = when;
  }

  /**
   * For a test: as {@link #holdAppSendsUntil}, for what the app's sending thread sends: its messages and their
   * attachment chunks. Acknowledgements and pongs go out on other threads and are not held.
   *
   * @param when what must hold before a send of the sending thread completes
   */
  public void holdAppMessagesUntil(java.util.function.BooleanSupplier when) {
    holdOn = thread -> thread.getName().equals("modcron-bridge-sender");
    appSendsDoneWhen = when;
  }

  /**
   * For a test: from now on, on a connection that has just opened, what the app sends on the thread that reads (first
   * of all the names it takes and sends) completes only once {@code when} holds (at most 10 s). The app has the
   * connection by then, and has not told its listeners.
   *
   * @param when what must hold before those sends complete
   */
  public void holdAppOpeningUntil(java.util.function.BooleanSupplier when) {
    appOpeningHeld = false;
    appOpeningDoneWhen = when;
  }

  /**
   * For a test: from now on what the app sends on a connection that {@link #halfCut} killed (such as its bye when a
   * newer connection replaces it) completes only once {@code when} holds (at most 10 s).
   *
   * @param when what must hold before those sends complete
   */
  public void holdAppDeadSendsUntil(java.util.function.BooleanSupplier when) {
    appDeadSendHeld = false;
    appDeadSendsDoneWhen = when;
  }

  /** {@return whether a send has been held by {@link #holdAppDeadSendsUntil}} */
  public boolean appDeadSendHeld() {
    return appDeadSendHeld;
  }

  /** {@return whether a send has been held by {@link #holdAppOpeningUntil}} */
  public boolean appOpeningHeld() {
    return appOpeningHeld;
  }

  /**
   * For a test: from now on the app closing its end of a link (its session finishing) waits until {@code when} holds
   * (at most 10 s), on the thread that closes it, before the stand-in hears of it and before the app's listener is
   * told.
   *
   * @param when what must hold before the app's close goes on
   */
  public void holdAppCloseUntil(java.util.function.BooleanSupplier when) {
    appCloseWhen = when;
  }

  /**
   * For a test: the next connection is made (the app has taken it, and the stand-in has sent its first handshake
   * message), but nothing reaches the app on it until {@code when} holds (at most 10 s), so the app's handshake
   * finishes only then. See {@link #holdingTowardsApp}.
   *
   * @param when what must hold before the app hears anything on the next connection
   */
  public void holdTowardsAppUntil(java.util.function.BooleanSupplier when) {
    towardsAppHeld = false;
    towardsAppWhen = when;
  }

  /**
   * For a test: on the next connection, runs this on the app's reading thread just before the app reads the stand-in's
   * {@code hello}. The app has checked the stand-in's key by then, and the connection opens as it reads the hello.
   *
   * @param what what to run, once
   */
  public void beforeAppReadsHello(Runnable what) {
    beforeAppReadsHello = what;
  }

  /**
   * For a test: on the connection that {@link #beforeAppReadsHello} is for, runs this on the app's reading thread as
   * soon as the app is back from reading the {@code hello}.
   *
   * @param what what to run, once
   */
  public void afterAppReadsHello(Runnable what) {
    afterAppReadsHello = what;
  }

  /**
   * For a test, on the connection that {@link #beforeAppReadsHello} is for: from now on the stand-in gets nothing of
   * it, and so answers nothing, until {@code when} holds (at most 10 s).
   *
   * @param when what must hold before the stand-in hears anything more
   */
  public void holdTowardsStandInUntil(java.util.function.BooleanSupplier when) {
    heldPipe.toStandIn.delivery.execute(() -> await(when));
  }

  /** {@return whether the connection asked for by {@link #holdTowardsAppUntil} has been made, and is held} */
  public boolean holdingTowardsApp() {
    return towardsAppHeld;
  }

  /**
   * {@return the reason the app gave when it closed the connection asked for by {@link #holdTowardsAppUntil} or
   * {@link #beforeAppReadsHello}, or null while it has not closed it} What the stand-in hears of that close depends on
   * timing (the bye, or a send failing on the closing link); what the app said does not.
   */
  public String heldConnectionClosedByApp() {
    Pipe pipe = heldPipe;
    return pipe == null ? null : pipe.closedByAppWith;
  }

  private static void await(java.util.function.BooleanSupplier when) {
    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!when.getAsBoolean() && System.nanoTime() - until < 0) {
      try {
        Thread.sleep(5);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  @Override
  public void close() {
    stopped = true;
    cut();
    scheduler.shutdownNow();
  }

  private final class Pipe {
    final End toApp = new End(true);
    final End toStandIn = new End(false);
    volatile Session appSession;
    volatile Session standInSession;
    volatile Runnable beforeHello;
    /** Messages handed to the app: two of the handshake, then the hello (on the app's reading thread only). */
    private int handedToApp;
    private boolean over;
    /** Half-open: everything sent is lost, and only the side told knows. */
    volatile boolean dead;
    /** Half-open with the stand-in deaf: it connects again when its own timeout closes the link. */
    volatile boolean reconnectOnStandInClose;
    /** The reason the app gave when it closed its end of this pipe itself, or null. */
    volatile String closedByAppWith;

    void halfCut(boolean appNotices, long reconnectMillis) {
      synchronized (this) {
        if (over) {
          return;
        }
        over = true;
        dead = true;
        // a stand-in without a session on this pipe has nothing to time out: it connects again as if told
        reconnectOnStandInClose = appNotices && standInSession != null;
        if (appNotices && standInSession == null) {
          appNotices = false;
          reconnectMillis = MemoryWire.this.reconnectMillis;
        }
      }
      if (appNotices) {
        toApp.delivery.execute(() -> {
          if (appSession != null) {
            appSession.linkClosed("half-open: the app noticed");
          }
        });
      } else {
        toStandIn.delivery.execute(() -> {
          if (standInSession != null) {
            standInSession.linkClosed("half-open: the stand-in noticed");
          }
        });
        if (!stopped) {
          var unused = scheduler.schedule(MemoryWire.this::connect, reconnectMillis, TimeUnit.MILLISECONDS);
        }
      }
      toApp.delivery.shutdown();
      toStandIn.delivery.shutdown();
    }

    /** A session closed its end of the link itself (a bye, or its liveness timeout). */
    void closedBy(boolean standIn, String reason) {
      synchronized (this) {
        if (!standIn && closedByAppWith == null) {
          closedByAppWith = reason;
        }
        if (dead) {
          if (standIn && reconnectOnStandInClose && !stopped) {
            reconnectOnStandInClose = false;
            var unused = scheduler.schedule(MemoryWire.this::connect, reconnectMillis, TimeUnit.MILLISECONDS);
          }
          return;
        }
      }
      cut(reason, true);
    }

    /** Ends the pipe: abruptly (what is in transit is lost), or gracefully (it arrives first, as a bye does). */
    void cut(String reason, boolean graceful) {
      synchronized (this) {
        if (over) {
          return;
        }
        over = true;
      }
      if (!graceful) {
        toApp.shut();
        toStandIn.shut();
      } else {
        toApp.closing = true;
        toStandIn.closing = true;
      }
      toApp.delivery.execute(() -> {
        if (appSession != null) {
          appSession.linkClosed(reason);
        }
      });
      toStandIn.delivery.execute(() -> {
        if (standInSession != null) {
          standInSession.linkClosed(reason);
        }
      });
      toApp.delivery.shutdown();
      toStandIn.delivery.shutdown();
      if (!stopped) {
        var unused = scheduler.schedule(MemoryWire.this::connect, reconnectMillis, TimeUnit.MILLISECONDS);
      }
    }

    /** One direction: what this end's owner sends goes to the far session. */
    final class End implements Link {
      /** The thread that hands what this end sends to the far session. */
      volatile Thread reader;
      final ExecutorService delivery = Executors.newSingleThreadExecutor(work -> {
        Thread thread = new Thread(work);
        reader = thread;
        return thread;
      });
      final java.util.concurrent.Semaphore inTransit = new java.util.concurrent.Semaphore(MemoryWire.this.inTransit);
      final boolean towardsApp;
      volatile boolean shut;
      volatile boolean closing;

      End(boolean towardsApp) {
        this.towardsApp = towardsApp;
      }

      void shut() {
        shut = true;
        inTransit.release(1000);
      }

      @Override
      public CompletableFuture<Void> send(ByteBuffer message) {
        java.util.function.BooleanSupplier when =
            towardsApp || !holdOn.test(Thread.currentThread()) ? null : appSendsDoneWhen;
        Session app = appSession;
        if (!towardsApp && appOpeningDoneWhen != null && Thread.currentThread() == toApp.reader && app != null
            && app.isOpen()) {
          when = appOpeningDoneWhen;
          appOpeningHeld = true;
        }
        if (!towardsApp && dead && appDeadSendsDoneWhen != null) {
          when = appDeadSendsDoneWhen;
          appDeadSendHeld = true;
        }
        java.util.function.BooleanSupplier doneWhen = when;
        CompletableFuture<Void> sent = sendNow(message);
        return when == null ? sent
            : sent.thenCompose(v -> CompletableFuture.runAsync(() -> await(doneWhen), Thread::startVirtualThread));
      }

      private CompletableFuture<Void> sendNow(ByteBuffer message) {
        if (dead) {
          return CompletableFuture.completedFuture(null);
        }
        if (shut || closing) {
          return CompletableFuture.failedFuture(new IllegalStateException("cut"));
        }
        ByteBuffer copy = ByteBuffer.allocate(message.remaining()).put(message).flip();
        if (inTransit.tryAcquire()) {
          return enqueue(copy);
        }
        // full, as a socket's buffers are: the send completes when the reader makes room, and the sending session's
        // own timeout decides how long that may take. Two waiting sends could pass each other here; they never meet,
        // because a session holds its send lock until a send completes, so each end has one send in flight
        CompletableFuture<Void> done = new CompletableFuture<>();
        Thread.ofVirtual().start(() -> {
          try {
            while (!inTransit.tryAcquire(50, TimeUnit.MILLISECONDS)) {
              if (shut || closing || dead) {
                done.completeExceptionally(new IllegalStateException("cut"));
                return;
              }
            }
            try {
              enqueue(copy).join();
              done.complete(null);
            } catch (java.util.concurrent.CompletionException e) {
              done.completeExceptionally(e.getCause());
            }
          } catch (InterruptedException e) {
            done.completeExceptionally(e);
          }
        });
        return done;
      }

      private CompletableFuture<Void> enqueue(ByteBuffer copy) {
        try {
          delivery.execute(() -> {
            inTransit.release();
            Session far = towardsApp ? appSession : standInSession;
            if (!shut && !dead && far != null) {
              if (towardsApp && ++handedToApp == 3 && beforeHello != null) {
                beforeHello.run();
              }
              far.received(copy);
              Runnable after = afterAppReadsHello;
              if (towardsApp && handedToApp == 3 && beforeHello != null && after != null) {
                after.run();
              }
            }
          });
          return CompletableFuture.completedFuture(null);
        } catch (java.util.concurrent.RejectedExecutionException e) {
          inTransit.release();
          return CompletableFuture.failedFuture(e);
        }
      }

      @Override
      public void close(String reason) {
        java.util.function.BooleanSupplier when = towardsApp ? null : appCloseWhen;
        if (when != null) {
          await(when);
        }
        // the stand-in sends on toApp, so this end closing is the stand-in closing its link
        closedBy(towardsApp, reason);
      }
    }
  }
}
