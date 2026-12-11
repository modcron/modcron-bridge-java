package com.modcron.bridge.standin;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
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
  private volatile boolean stopped;
  private volatile Pipe current;
  private Function<Link, Session> sessions;

  /**
   * Makes a wire.
   *
   * @param app the bridge to connect to, as it is now (it may be restarted)
   * @param reconnectMillis the wait before connecting again
   */
  public MemoryWire(Supplier<Bridge> app, long reconnectMillis) {
    this.app = app;
    this.reconnectMillis = reconnectMillis;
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
    current = pipe;
    pipe.appSession = bridge.accept(pipe.toStandIn);
    pipe.standInSession = sessions.apply(pipe.toApp);
  }

  @Override
  public void cut() {
    Pipe pipe = current;
    if (pipe != null) {
      pipe.cut("cut", false);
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
    private boolean over;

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
      final ExecutorService delivery = Executors.newSingleThreadExecutor();
      final java.util.concurrent.Semaphore inTransit = new java.util.concurrent.Semaphore(64);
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
        if (shut || closing) {
          return CompletableFuture.failedFuture(new IllegalStateException("cut"));
        }
        ByteBuffer copy = ByteBuffer.allocate(message.remaining()).put(message).flip();
        CompletableFuture<Void> done = new CompletableFuture<>();
        try {
          if (!inTransit.tryAcquire(30, TimeUnit.SECONDS)) {
            return CompletableFuture.failedFuture(new IllegalStateException("stuck"));
          }
          delivery.execute(() -> {
            inTransit.release();
            Session far = towardsApp ? appSession : standInSession;
            if (!shut && far != null) {
              far.received(copy);
            }
          });
          done.complete(null);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          done.completeExceptionally(e);
        } catch (java.util.concurrent.RejectedExecutionException e) {
          done.completeExceptionally(e);
        }
        return done;
      }

      @Override
      public void close(String reason) {
        cut(reason, true);
      }
    }
  }
}
