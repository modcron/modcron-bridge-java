package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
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

  @Test
  void aMessageOverTheNoiseLimitDropsTheConnection() throws Exception {
    AtomicInteger accepted = new AtomicInteger();
    List<Socket> held = new CopyOnWriteArrayList<>();
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      Thread acceptor = Thread.ofPlatform().daemon().name("oversized-sender").start(() -> {
        while (!server.isClosed()) {
          try {
            Socket socket = server.accept();
            held.add(socket);
            accepted.incrementAndGet();
            answerUpgradeThenSendOversized(socket);
          } catch (IOException | java.security.NoSuchAlgorithmException e) {
            if (server.isClosed()) {
              return;
            }
          }
        }
      });
      try {
        Connector connector = new Connector(URI.create("ws://127.0.0.1:" + server.getLocalPort() + "/modcron-bridge"),
            link -> {
              throw new SessionClosed("no session in this test");
            }, scheduler, new Random(1), Duration.ofMillis(50), Duration.ofMillis(100), Duration.ofSeconds(2));
        connector.start();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (accepted.get() < 2 && System.nanoTime() < end) {
          Thread.sleep(20);
        }
        assertThat(accepted.get()).as("dropped and connected again").isGreaterThanOrEqualTo(2);
        assertTimeoutPreemptively(Duration.ofSeconds(2), connector::close);
      } finally {
        server.close();
        acceptor.join(2_000);
      }
    } finally {
      for (Socket socket : held) {
        socket.close();
      }
      scheduler.shutdownNow();
    }
  }

  /** Answers the WebSocket upgrade, then sends one binary message larger than any Noise message. */
  private static void answerUpgradeThenSendOversized(Socket socket)
      throws IOException, java.security.NoSuchAlgorithmException {
    InputStream in = socket.getInputStream();
    StringBuilder request = new StringBuilder();
    while (!request.toString().endsWith("\r\n\r\n")) {
      int b = in.read();
      if (b < 0) {
        return;
      }
      request.append((char) b);
    }
    String key = request.toString().lines().filter(l -> l.toLowerCase(java.util.Locale.ROOT)
        .startsWith("sec-websocket-key:")).findFirst().orElseThrow().substring(18).trim();
    String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1").digest(
        (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII)));
    OutputStream out = socket.getOutputStream();
    out.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
    int size = Connector.MAX_MESSAGE_BYTES + 1_000;
    out.write(new byte[] {(byte) 0x82, 127, 0, 0, 0, 0, 0, (byte) (size >>> 16), (byte) (size >>> 8), (byte) size});
    out.write(new byte[size]);
    out.flush();
  }
}
