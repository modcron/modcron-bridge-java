package com.modcron.bridge.spring;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.protocol.noise.NoiseTransport;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.adapter.standard.StandardWebSocketSession;
import org.springframework.web.socket.handler.BinaryWebSocketHandler;

/** The app's WebSocket endpoint: each connection from Modcron becomes a bridge session. */
public class BridgeWebSocketHandler extends BinaryWebSocketHandler {
  private static final Logger LOG = Logger.getLogger(BridgeWebSocketHandler.class.getName());
  private static final String PARTIAL = "modcron-bridge.partial";
  private final Bridge bridge;
  private final Map<String, Session> sessions = new ConcurrentHashMap<>();

  /**
   * Makes the endpoint.
   *
   * @param bridge the bridge
   */
  public BridgeWebSocketHandler(Bridge bridge) {
    this.bridge = bridge;
  }

  @Override
  public void afterConnectionEstablished(WebSocketSession socket) {
    socket.setBinaryMessageSizeLimit(NoiseTransport.MAX_MESSAGE_BYTES);
    sessions.put(socket.getId(), bridge.accept(new SocketLink(socket)));
  }

  @Override
  protected void handleBinaryMessage(WebSocketSession socket, BinaryMessage message) {
    Session session = sessions.get(socket.getId());
    if (session == null) {
      return;
    }
    ByteBuffer payload = message.getPayload();
    ByteArrayOutputStream partial = (ByteArrayOutputStream) socket.getAttributes().get(PARTIAL);
    if (message.isLast() && partial == null) {
      session.received(payload);
      return;
    }
    if (partial == null) {
      partial = new ByteArrayOutputStream();
      socket.getAttributes().put(PARTIAL, partial);
    }
    byte[] bytes = new byte[payload.remaining()];
    payload.get(bytes);
    if (partial.size() + bytes.length > NoiseTransport.MAX_MESSAGE_BYTES) {
      session.close("protocol broken: a WebSocket message longer than 65,535 bytes");
      return;
    }
    partial.write(bytes, 0, bytes.length);
    if (message.isLast()) {
      socket.getAttributes().remove(PARTIAL);
      session.received(ByteBuffer.wrap(partial.toByteArray()));
    }
  }

  @Override
  protected void handleTextMessage(WebSocketSession socket, TextMessage message) {
    Session session = sessions.get(socket.getId());
    if (session != null) {
      session.close("protocol broken: a text message");
    }
  }

  @Override
  public void handleTransportError(WebSocketSession socket, Throwable exception) {
    Session session = sessions.remove(socket.getId());
    if (session != null) {
      session.linkClosed(exception.getMessage());
    }
  }

  @Override
  public void afterConnectionClosed(WebSocketSession socket, CloseStatus status) {
    Session session = sessions.remove(socket.getId());
    if (session != null) {
      session.linkClosed(status.getReason());
    }
  }

  @Override
  public boolean supportsPartialMessages() {
    return true;
  }

  /**
   * A connection as its session sees it. The web server writes on the calling thread and holds it for as long as the
   * other side reads nothing (Tomcat: 20 seconds a write), so the writes and the close each get a thread of their own,
   * and the session's own limits apply to the wait. They are ordinary threads: the session's pings go this way too, and
   * must not wait for the few threads that carry virtual ones while the app is busy.
   */
  static final class SocketLink implements Link {
    /** How long a close waits for the web server to have closed, and how long Tomcat then waits to say its close. */
    private static final Duration CLOSE_LIMIT = Duration.ofSeconds(1);
    /** Tomcat's name for a connection's own limit on a write, in milliseconds as a Long; read at each write. */
    private static final String TOMCAT_WRITE_LIMIT = "org.apache.tomcat.websocket.BLOCKING_SEND_TIMEOUT";

    private final WebSocketSession socket;
    /** One thread, ended when idle: a session sends one message at a time. */
    private final ThreadPoolExecutor writer = new ThreadPoolExecutor(1, 1, 30, TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(), Thread.ofPlatform().daemon().name("modcron-bridge-write").factory());

    SocketLink(WebSocketSession socket) {
      this.socket = socket;
      writer.allowCoreThreadTimeOut(true);
    }

    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      CompletableFuture<Void> sent = new CompletableFuture<>();
      try {
        writer.execute(() -> {
          try {
            socket.sendMessage(new BinaryMessage(message, true));
            sent.complete(null);
          } catch (IOException | RuntimeException | Error e) {
            sent.completeExceptionally(e);
          }
        });
      } catch (OutOfMemoryError e) {
        // the system gives no thread now
        sent.completeExceptionally(e);
      }
      return sent;
    }

    /**
     * Closes the connection, waiting at most {@link #CLOSE_LIMIT}. Behind a write that is stuck the web server cannot
     * say its close: Tomcat then cuts the connection after the same time, another server after its own limit.
     */
    @Override
    public void close(String reason) {
      String shortReason = reason == null ? null : reason.length() > 120 ? reason.substring(0, 120) : reason;
      if (socket instanceof StandardWebSocketSession standard) {
        try {
          standard.getNativeSession().getUserProperties().put(TOMCAT_WRITE_LIMIT, CLOSE_LIMIT.toMillis());
        } catch (RuntimeException e) {
          // Tomcat refuses once it has closed the connection itself: there is nothing left to limit
          LOG.log(Level.FINE, "bridge: limiting the close of a connection", e);
        }
      }
      Thread closing = Thread.ofPlatform().daemon().name("modcron-bridge-close").start(() -> {
        try {
          socket.close(CloseStatus.NORMAL.withReason(shortReason));
        } catch (IOException | RuntimeException e) {
          LOG.log(Level.FINE, "bridge: closing a connection", e);
        }
      });
      try {
        closing.join(CLOSE_LIMIT);
      } catch (InterruptedException e) {
        // it goes on closing without this thread
        Thread.currentThread().interrupt();
      }
    }
  }
}
