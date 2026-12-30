package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.websocket.Session;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.adapter.standard.StandardWebSocketSession;

/**
 * A connection the web server has closed by the time its session uses or closes it. Tomcat then refuses to give the
 * connection's properties: an exception from the close would reach the app from an unpair, and make the sending thread
 * give up a message that only has to wait for the next connection.
 */
class ClosedByServerTest {
  @Test
  void aCloseAfterTheWebServersOwnThrowsNothingAndIsStillPassedOn() throws Exception {
    CountDownLatch closed = new CountDownLatch(1);
    Session closedByServer = (Session) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {Session.class}, (proxy, method, args) -> switch (method.getName()) {
          case "getUserProperties" -> throw new IllegalStateException("The WebSocket session [1] has been closed");
          case "getId" -> "1";
          case "close" -> {
            closed.countDown();
            yield null;
          }
          default -> null;
        });
    StandardWebSocketSession socket = new StandardWebSocketSession(new HttpHeaders(), Map.of(), null, null);
    socket.initializeNativeSession(closedByServer);
    BridgeWebSocketHandler.SocketLink link = new BridgeWebSocketHandler.SocketLink(socket);
    assertThatCode(() -> link.close("unpaired")).doesNotThrowAnyException();
    assertThat(closed.await(10, TimeUnit.SECONDS)).as("the web server was asked to close").isTrue();
  }

  /** Pings go this way too: on a virtual thread they would wait for work that holds the threads those share. */
  @Test
  void writesAndTheCloseRunOnOrdinaryThreads() throws Exception {
    Map<String, Boolean> virtual = new ConcurrentHashMap<>();
    CountDownLatch both = new CountDownLatch(2);
    WebSocketSession noting = (WebSocketSession) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {WebSocketSession.class}, (proxy, method, args) -> {
          if (method.getName().equals("sendMessage") || method.getName().equals("close")) {
            virtual.put(method.getName(), Thread.currentThread().isVirtual());
            both.countDown();
          }
          return null;
        });
    BridgeWebSocketHandler.SocketLink link = new BridgeWebSocketHandler.SocketLink(noting);
    link.send(ByteBuffer.allocate(10)).get(10, TimeUnit.SECONDS);
    link.close("done");
    assertThat(both.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(virtual).isEqualTo(Map.of("sendMessage", false, "close", false));
  }

  /** Taken as sent, the session would go on as if the other side had the message. */
  @Test
  void aWriteTheWebServerRefusesIsAFailedSend() {
    WebSocketSession refusing = (WebSocketSession) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {WebSocketSession.class}, (proxy, method, args) -> {
          if (method.getName().equals("sendMessage")) {
            throw new IOException("the connection was reset");
          }
          return null;
        });
    CompletableFuture<Void> sent = new BridgeWebSocketHandler.SocketLink(refusing).send(ByteBuffer.allocate(10));
    assertThatThrownBy(() -> sent.get(10, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
        .hasRootCauseMessage("the connection was reset");
  }
}
