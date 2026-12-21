package com.modcron.bridge.protocol.session;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

/**
 * Opens one WebSocket (binary messages only) from the connecting side to the listening side, for a {@link Connector}.
 * The connector keeps the backoff, jitter and session rules; a dialler only opens a connection and reports what comes
 * on it. The default is {@link #jdk()}, the JDK's own client; a host with its own sockets (to count and close them)
 * passes its own.
 */
@FunctionalInterface
public interface Dialler extends AutoCloseable {
  /** The largest WebSocket message a dialler hands on: a Noise message is at most 65,535 bytes. */
  int MAX_MESSAGE_BYTES = 65_535;

  /**
   * Starts opening a connection and returns at once.
   *
   * <p>The future completes with the open link, or exceptionally when it cannot open (refused, no answer within
   * {@code openTimeout}). Cancelling it gives the opening up and frees its socket (the connector cancels it on
   * {@link Connector#close()}, and when {@code openTimeout} has passed).
   *
   * <p>Once open, the dialler gives each whole binary message to {@link Inbound#received}, and ends the connection on a
   * text message or a message over {@link #MAX_MESSAGE_BYTES}. It calls {@link Inbound#ended} exactly once when the
   * connection ends for any reason, also after {@link Link#close} and after an abort the socket itself does not
   * report. The calls to {@code inbound} come one at a time, in order.
   *
   * <p>The link: {@link Link#send} sends one binary message (one at a time; complete it once written or queued), and
   * {@link Link#close} closes with a reason of at most 120 characters and ends the socket within about 2 seconds.
   *
   * @param address the listening side's address ({@code ws://} or {@code wss://})
   * @param openTimeout the longest the opening may take (TCP, TLS and the WebSocket upgrade)
   * @param inbound told what arrives and when the connection ends
   * @return the link, once open
   */
  CompletableFuture<Link> dial(URI address, Duration openTimeout, Inbound inbound);

  /** Frees what the dialler holds; nothing is opened after. Returns at once. */
  @Override
  default void close() {}

  /** What a dialler tells its connector about one connection. */
  interface Inbound {
    /**
     * A whole binary message arrived.
     *
     * @param message the message
     */
    void received(ByteBuffer message);

    /**
     * The connection ended (called once): the other side closed it or it failed, or this side closed its link (then
     * at once, while the socket may still be closing).
     *
     * @param reason why, or null
     */
    void ended(String reason);
  }

  /**
   * The JDK's own WebSocket client.
   *
   * @return a dialler with a client of its own (closed with it)
   */
  static Dialler jdk() {
    return new JdkDialler();
  }

  /** The default dialler, on {@link HttpClient}. */
  final class JdkDialler implements Dialler {
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Connector.OPEN_TIMEOUT).build();

    private JdkDialler() {}

    @Override
    public CompletableFuture<Link> dial(URI address, Duration openTimeout, Inbound inbound) {
      Listener listener = new Listener(inbound);
      // the client's connect timeout covers TCP only; this one covers the whole opening, the WebSocket upgrade included
      CompletableFuture<WebSocket> open = client.newWebSocketBuilder().connectTimeout(openTimeout)
          .buildAsync(address, listener).orTimeout(openTimeout.toMillis(), TimeUnit.MILLISECONDS);
      CompletableFuture<Link> link = open.thenApply(ws -> new SocketLink(ws, listener));
      var unused = link.whenComplete((l, failure) -> {
        if (failure != null) {
          // given up (cancelled, or timed out): the client may still finish the opening; the listener then closes the
          // socket at once, so no connection is left that nobody holds
          listener.giveUp();
          open.cancel(true);
        }
      });
      return link;
    }

    /** Abandons openings under way: the client does not wait for them. */
    @Override
    public void close() {
      client.shutdownNow();
    }

    private static final class Listener implements WebSocket.Listener {
      private final Inbound inbound;
      private final ByteArrayOutputStream partial = new ByteArrayOutputStream();
      /** Completes once the socket is done with (the other side's close, an error or an abort). */
      final CompletableFuture<Void> over = new CompletableFuture<>();
      private boolean ended;
      private boolean givenUp;
      private WebSocket opened;

      Listener(Inbound inbound) {
        this.inbound = inbound;
      }

      /** The opening was given up: a socket that opens anyway is closed at once. */
      void giveUp() {
        WebSocket late;
        synchronized (this) {
          givenUp = true;
          late = opened;
        }
        if (late != null) {
          late.abort();
        }
      }

      @Override
      public void onOpen(WebSocket webSocket) {
        boolean late;
        synchronized (this) {
          opened = webSocket;
          late = givenUp;
          if (late) {
            ended = true;
          }
        }
        if (late) {
          webSocket.abort();
          return;
        }
        webSocket.request(1);
      }

      @Override
      public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
        if (partial.size() + data.remaining() > MAX_MESSAGE_BYTES) {
          partial.reset();
          webSocket.abort();
          end("protocol broken: a message over " + MAX_MESSAGE_BYTES + " bytes");
          return null;
        }
        byte[] bytes = new byte[data.remaining()];
        data.get(bytes);
        partial.write(bytes, 0, bytes.length);
        if (last) {
          byte[] whole = partial.toByteArray();
          partial.reset();
          inbound.received(ByteBuffer.wrap(whole));
        }
        webSocket.request(1);
        return null;
      }

      @Override
      public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        webSocket.abort();
        end("protocol broken: a text message");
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

      void end(String reason) {
        try {
          tellEnded(reason);
        } finally {
          over.complete(null);
        }
      }

      /** Tells the connection, once, that it has ended; its socket may still be closing. */
      void tellEnded(String reason) {
        synchronized (this) {
          if (ended) {
            return;
          }
          ended = true;
        }
        inbound.ended(reason);
      }
    }

    private static final class SocketLink implements Link {
      private final WebSocket socket;
      private final Listener listener;

      SocketLink(WebSocket socket, Listener listener) {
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
        // the socket is cut only once the other side has answered our close (or after 2 seconds): cut at once, it
        // resets the connection, and a side that is writing then throws away what it has not read yet, our last
        // messages included; until then what arrives is still read, so that its close can arrive. The connection is
        // over for its side at once: a link that has gone silent never answers, and the next one does not wait for it
        listener.tellEnded(reason);
        var unused = socket.sendClose(WebSocket.NORMAL_CLOSURE, shortReason)
            .thenCompose(ws -> listener.over)
            .orTimeout(2, TimeUnit.SECONDS)
            .whenComplete((v, failure) -> {
              socket.abort();
              // an aborted socket tells its listener nothing more: end the connection here
              listener.end(reason);
            });
      }
    }
  }
}
