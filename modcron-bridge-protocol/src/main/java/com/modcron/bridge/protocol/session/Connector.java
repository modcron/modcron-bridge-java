package com.modcron.bridge.protocol.session;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * The connecting side's dialler: opens a WebSocket to the listening side with the JDK's own client, starts a session on
 * it, and when it closes connects again with backoff (1 s, doubling to at most 60 s, ±20 % jitter; back to 1 s once a
 * session has opened). An opening that gets no answer is given up after {@link #OPEN_TIMEOUT} and tried again, and
 * {@link #close()} never waits on one.
 */
public final class Connector implements AutoCloseable {
  /** The first wait before connecting again. */
  public static final Duration FIRST_BACKOFF = Duration.ofSeconds(1);
  /** The longest wait before connecting again. */
  public static final Duration MAX_BACKOFF = Duration.ofSeconds(60);
  /** The longest an opening (TCP, TLS and the WebSocket upgrade) may take before it is given up and tried again. */
  public static final Duration OPEN_TIMEOUT = Duration.ofSeconds(10);
  /** The largest WebSocket message this side takes: a Noise message is at most 65,535 bytes. */
  public static final int MAX_MESSAGE_BYTES = 65_535;

  private final URI address;
  private final Function<Link, Session> sessions;
  private final ScheduledExecutorService scheduler;
  private final Random jitter;
  private final HttpClient client;
  private final Duration firstBackoff;
  private final Duration maxBackoff;
  private final Duration openTimeout;
  private final Object lock = new Object();
  private Duration backoff;
  private boolean stopped;
  private ScheduledFuture<?> pending;
  private Session current;
  private WebSocket socket;
  private CompletableFuture<WebSocket> opening;

  /**
   * Makes a dialler; call {@link #start()} to connect.
   *
   * @param address the listening side's WebSocket address ({@code ws://} or {@code wss://})
   * @param sessions starts a connecting session on a new link ({@link Session#connecting})
   * @param scheduler runs the waits between attempts
   * @param jitter spreads the waits (seed it in tests)
   */
  public Connector(URI address, Function<Link, Session> sessions, ScheduledExecutorService scheduler,
      Random jitter) {
    this(address, sessions, scheduler, jitter, FIRST_BACKOFF, MAX_BACKOFF, OPEN_TIMEOUT);
  }

  /**
   * Makes a dialler with other backoff times (for tests).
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
    this(address, sessions, scheduler, jitter, firstBackoff, maxBackoff, OPEN_TIMEOUT);
  }

  /**
   * Makes a dialler with other backoff and opening times (for tests).
   *
   * @param address the listening side's WebSocket address
   * @param sessions starts a connecting session on a new link
   * @param scheduler runs the waits between attempts
   * @param jitter spreads the waits
   * @param firstBackoff the first wait
   * @param maxBackoff the longest wait
   * @param openTimeout the longest an opening may take
   */
  public Connector(URI address, Function<Link, Session> sessions, ScheduledExecutorService scheduler,
      Random jitter, Duration firstBackoff, Duration maxBackoff, Duration openTimeout) {
    this.address = address;
    this.sessions = sessions;
    this.scheduler = scheduler;
    this.jitter = jitter;
    this.firstBackoff = firstBackoff;
    this.maxBackoff = maxBackoff;
    this.backoff = firstBackoff;
    this.openTimeout = openTimeout;
    this.client = HttpClient.newBuilder().connectTimeout(openTimeout).build();
  }

  /** Connects now, and again whenever the connection is lost, until {@link #close()}. */
  public void start() {
    synchronized (lock) {
      if (stopped || pending != null || socket != null) {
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
    WebSocket ws;
    synchronized (lock) {
      ws = socket;
    }
    if (ws != null) {
      ws.abort();
    }
  }

  /**
   * Stops connecting and closes the current session, if any. Returns at once: an opening still under way is
   * abandoned, and the client does not wait for it.
   */
  @Override
  public void close() {
    Session session;
    CompletableFuture<WebSocket> open;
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
    client.shutdownNow();
  }

  /** Tells the dialler a session opened: the next wait starts from the first again. */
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
    SocketListener listener = new SocketListener();
    // the client's connect timeout covers TCP only; this one covers the whole opening, the WebSocket upgrade included
    CompletableFuture<WebSocket> open = client.newWebSocketBuilder().connectTimeout(openTimeout)
        .buildAsync(address, listener).orTimeout(openTimeout.toMillis(), TimeUnit.MILLISECONDS);
    synchronized (lock) {
      opening = open;
    }
    var unused = open.whenComplete((ws, failure) -> {
      synchronized (lock) {
        if (opening == open) {
          opening = null;
        }
      }
      if (failure != null) {
        retry();
      }
    });
  }

  private void retry() {
    synchronized (lock) {
      socket = null;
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

  private final class SocketListener implements WebSocket.Listener {
    private final ByteArrayOutputStream partial = new ByteArrayOutputStream();
    private Session session;
    private boolean ended;

    @Override
    public void onOpen(WebSocket webSocket) {
      synchronized (lock) {
        if (stopped) {
          webSocket.abort();
          return;
        }
        socket = webSocket;
      }
      Session started = null;
      try {
        started = sessions.apply(new SocketLink(webSocket, this));
      } catch (SessionClosed e) {
        // closed during its first message: onClose or onError follows
      }
      synchronized (lock) {
        session = started;
        current = started;
      }
      webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
      byte[] bytes = new byte[data.remaining()];
      data.get(bytes);
      if (partial.size() + bytes.length > MAX_MESSAGE_BYTES) {
        partial.reset();
        if (session != null) {
          session.close("protocol broken: a message over " + MAX_MESSAGE_BYTES + " bytes");
        } else {
          webSocket.abort();
          end("protocol broken: a message over " + MAX_MESSAGE_BYTES + " bytes");
        }
        return null;
      }
      partial.write(bytes, 0, bytes.length);
      if (last) {
        byte[] whole = partial.toByteArray();
        partial.reset();
        if (session != null) {
          session.received(ByteBuffer.wrap(whole));
        }
      }
      webSocket.request(1);
      return null;
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
      if (session != null) {
        session.close("protocol broken: a text message");
      }
      return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
      end(reason);
      return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
      end(error.getMessage());
    }

    /** Ends this connection: from the socket's own close or error, or when the session closed it. */
    void end(String reason) {
      synchronized (this) {
        if (ended) {
          return;
        }
        ended = true;
      }
      if (session != null) {
        session.linkClosed(reason);
      }
      retry();
    }
  }

  private static final class SocketLink implements Link {
    private final WebSocket socket;
    private final SocketListener listener;

    SocketLink(WebSocket socket, SocketListener listener) {
      this.socket = socket;
      this.listener = listener;
    }

    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      return socket.sendBinary(message, true).thenApply(ws -> null);
    }

    @Override
    public void close(String reason) {
      String shortReason = reason == null ? "" : reason.length() > 120 ? reason.substring(0, 120) : reason;
      var unused = socket.sendClose(WebSocket.NORMAL_CLOSURE, shortReason)
          .orTimeout(2, TimeUnit.SECONDS)
          .whenComplete((ws, failure) -> {
            socket.abort();
            // an aborted socket tells its listener nothing more: end the connection here, so a new one is made
            listener.end(reason);
          });
    }
  }
}
