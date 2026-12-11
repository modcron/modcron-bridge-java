package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * The dialler against a listener that takes the TCP connection and never answers the WebSocket opening (a busy server,
 * or a proxy holding the upgrade): it gives the opening up, tries again, and {@link Connector#close()} returns at once.
 * The listener is this test's own, on the loopback address, and everything it opens is closed in {@code finally}.
 */
class ConnectorTest {
  @Test
  void aSilentListenerIsTriedAgainAndCloseDoesNotHang() throws Exception {
    AtomicInteger accepted = new AtomicInteger();
    List<Socket> held = new CopyOnWriteArrayList<>();
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      Thread acceptor = Thread.ofPlatform().daemon().name("silent-listener").start(() -> {
        while (!silent.isClosed()) {
          try {
            held.add(silent.accept());
            accepted.incrementAndGet();
          } catch (IOException e) {
            return;
          }
        }
      });
      try {
        Connector connector = new Connector(URI.create("ws://127.0.0.1:" + silent.getLocalPort() + "/modcron-bridge"),
            link -> {
              throw new AssertionError("no session can start: the listener never answers");
            }, scheduler, new Random(1), Duration.ofMillis(50), Duration.ofMillis(100), Duration.ofMillis(300));
        connector.start();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (accepted.get() < 3 && System.nanoTime() < end) {
          Thread.sleep(20);
        }
        assertThat(accepted.get()).as("openings tried").isGreaterThanOrEqualTo(3);
        assertTimeoutPreemptively(Duration.ofSeconds(2), connector::close, "close() returns at once");
        int afterClose = accepted.get();
        Thread.sleep(500);
        assertThat(accepted.get()).as("no opening after close").isLessThanOrEqualTo(afterClose + 1);
      } finally {
        silent.close();
        acceptor.join(2_000);
      }
    } finally {
      for (Socket socket : held) {
        socket.close();
      }
      scheduler.shutdownNow();
    }
  }
}
