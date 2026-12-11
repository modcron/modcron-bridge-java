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
import java.util.concurrent.CompletableFuture;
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
    // closed by hand in the inner finally, before the acceptor is joined
    ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    try {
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
            }, scheduler, new Random(1), Dialler.jdk(), Duration.ofMillis(50), Duration.ofMillis(100),
            Duration.ofMillis(300));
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
    // closed by hand in the inner finally, before the acceptor is joined
    ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    try {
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
            }, scheduler, new Random(1), Dialler.jdk(), Duration.ofMillis(50), Duration.ofMillis(100),
            Duration.ofSeconds(2));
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
    if (!answerUpgrade(socket, 0)) {
      return;
    }
    OutputStream out = socket.getOutputStream();
    int size = Connector.MAX_MESSAGE_BYTES + 1_000;
    out.write(new byte[] {(byte) 0x82, 127, 0, 0, 0, 0, 0, (byte) (size >>> 16), (byte) (size >>> 8), (byte) size});
    out.write(new byte[size]);
    out.flush();
  }

  /** Reads the WebSocket upgrade request and, after a wait, answers it; false if the client went first. */
  private static boolean answerUpgrade(Socket socket, long waitMillis)
      throws IOException, java.security.NoSuchAlgorithmException {
    InputStream in = socket.getInputStream();
    StringBuilder request = new StringBuilder();
    while (!request.toString().endsWith("\r\n\r\n")) {
      int b = in.read();
      if (b < 0) {
        return false;
      }
      request.append((char) b);
    }
    String key = request.toString().lines().filter(l -> l.toLowerCase(java.util.Locale.ROOT)
        .startsWith("sec-websocket-key:")).findFirst().orElseThrow().substring(18).trim();
    String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1").digest(
        (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII)));
    try {
      Thread.sleep(waitMillis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
    OutputStream out = socket.getOutputStream();
    out.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
    out.flush();
    return true;
  }

  @Test
  void anOpeningThatSucceedsAfterItWasGivenUpIsClosedAtOnce() throws Exception {
    List<Socket> held = new CopyOnWriteArrayList<>();
    List<String> lateSocketFate = new CopyOnWriteArrayList<>();
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    // closed by hand in the inner finally, before the acceptor is joined
    ServerSocket late = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    try {
      Thread acceptor = Thread.ofPlatform().daemon().name("late-answerer").start(() -> {
        try {
          Socket socket = late.accept();
          held.add(socket);
          // answer well after the dialler's 300 ms, then see whether the client keeps the connection
          if (answerUpgrade(socket, 800)) {
            socket.setSoTimeout(2_000);
            try {
              lateSocketFate.add(socket.getInputStream().read() < 0 ? "closed" : "data");
            } catch (java.net.SocketTimeoutException e) {
              lateSocketFate.add("kept open");
            } catch (IOException e) {
              lateSocketFate.add("closed");
            }
          }
          while (!late.isClosed()) {
            held.add(late.accept());
          }
        } catch (IOException | java.security.NoSuchAlgorithmException e) {
          // the listener closed
        }
      });
      Connector connector = new Connector(URI.create("ws://127.0.0.1:" + late.getLocalPort() + "/modcron-bridge"),
          link -> {
            throw new AssertionError("no session on an opening that was given up");
          }, scheduler, new Random(1), Dialler.jdk(), Duration.ofSeconds(10), Duration.ofSeconds(10),
          Duration.ofMillis(300));
      try {
        connector.start();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (lateSocketFate.isEmpty() && System.nanoTime() < end) {
          Thread.sleep(20);
        }
        assertThat(lateSocketFate).as("the late connection").containsExactly("closed");
      } finally {
        connector.close();
        late.close();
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
  void aDiallerOfTheHostsOwnIsUsedForEveryOpeningAndClosedWithTheConnector() throws Exception {
    List<CompletableFuture<Link>> dials = new CopyOnWriteArrayList<>();
    List<Dialler.Inbound> inbounds = new CopyOnWriteArrayList<>();
    List<Link> sessionsStarted = new CopyOnWriteArrayList<>();
    java.util.concurrent.atomic.AtomicBoolean diallerClosed = new java.util.concurrent.atomic.AtomicBoolean();
    Dialler host = new Dialler() {
      @Override
      public CompletableFuture<Link> dial(URI address, Duration openTimeout, Inbound inbound) {
        CompletableFuture<Link> dial = new CompletableFuture<>();
        dials.add(dial);
        inbounds.add(inbound);
        return dial;
      }

      @Override
      public void close() {
        diallerClosed.set(true);
      }
    };
    Link fake = new Link() {
      @Override
      public CompletableFuture<Void> send(java.nio.ByteBuffer message) {
        return CompletableFuture.completedFuture(null);
      }

      @Override
      public void close(String reason) {}
    };
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    try {
      Connector connector = new Connector(URI.create("wss://example.invalid/modcron-bridge"), link -> {
        sessionsStarted.add(link);
        return null;
      }, scheduler, new Random(1), host, Duration.ofMillis(20), Duration.ofMillis(40), Duration.ofSeconds(5));
      connector.start();
      awaitCount(dials, 1);
      dials.getFirst().complete(fake);
      awaitCount(sessionsStarted, 1);
      assertThat(sessionsStarted.getFirst()).isSameAs(fake);
      // the dialler says the connection ended: the connector dials again, through the same dialler
      inbounds.getFirst().ended("gone");
      awaitCount(dials, 2);
      // closing gives up the opening under way and closes the dialler, at once
      assertTimeoutPreemptively(Duration.ofSeconds(1), connector::close);
      assertThat(dials.get(1)).isCancelled();
      assertThat(diallerClosed).isTrue();
    } finally {
      scheduler.shutdownNow();
    }
  }

  private static void awaitCount(List<?> list, int count) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (list.size() < count && System.nanoTime() < end) {
      Thread.sleep(10);
    }
    assertThat(list).hasSizeGreaterThanOrEqualTo(count);
  }
}
