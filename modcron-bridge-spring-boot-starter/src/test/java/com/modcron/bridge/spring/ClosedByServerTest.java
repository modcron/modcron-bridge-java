package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import jakarta.websocket.Session;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.web.socket.adapter.standard.StandardWebSocketSession;

/**
 * A connection the web server has closed by the time its session closes it: Tomcat then refuses to give the
 * connection's properties. An exception from the close would reach the app from an unpair, and make the sending thread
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
}
