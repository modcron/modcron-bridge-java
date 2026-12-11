package com.modcron.bridge.spring;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.protocol.noise.NoiseTransport;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.BinaryWebSocketHandler;

/** The app's WebSocket endpoint: each connection from Modcron becomes a bridge session. */
public class BridgeWebSocketHandler extends BinaryWebSocketHandler {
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

  private static final class SocketLink implements Link {
    private final WebSocketSession socket;

    SocketLink(WebSocketSession socket) {
      this.socket = socket;
    }

    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      try {
        socket.sendMessage(new BinaryMessage(message, true));
        return CompletableFuture.completedFuture(null);
      } catch (IOException | IllegalStateException e) {
        return CompletableFuture.failedFuture(e);
      }
    }

    @Override
    public void close(String reason) {
      String shortReason = reason == null ? null : reason.length() > 120 ? reason.substring(0, 120) : reason;
      try {
        socket.close(CloseStatus.NORMAL.withReason(shortReason));
      } catch (IOException e) {
        // already closed
      }
    }
  }
}
