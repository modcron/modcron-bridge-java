package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.security.SecureRandom;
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
 * A connection over which nothing more comes (the other side's machine gone, a cable pulled): the session ends for
 * silence, and the connecting side dials again at once. Its close is still sent, and the socket is still given time
 * for the other side's answering close, but a link that is silent never gives that answer, and the next connection
 * does not wait for it.
 */
class DeadLinkTest {
  private static final Duration GONE_AFTER = Duration.ofMillis(400);

  @Test
  void aSessionEndedForSilenceIsDialledAgainWithoutWaitingForTheOtherSidesClose() throws Exception {
    List<Long> acceptedNanos = new CopyOnWriteArrayList<>();
    List<Socket> held = new CopyOnWriteArrayList<>();
    ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(URI.create("ws://localhost/modcron-bridge")));
    Hello hello = new Hello(1, Kind.SERVER, "modcron-1-id", "modcron-1", "test/1", 1L << 20, 1L << 16, null);
    Timing timing = new Timing(Duration.ofMillis(100), GONE_AFTER);
    SecureRandom random = new SecureRandom();
    // closed by hand in the inner finally, before the acceptor is joined
    ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    try {
      // answers the WebSocket opening, then neither reads nor writes: the connection stays up and says nothing
      Thread acceptor = Thread.ofPlatform().daemon().name("silent-after-opening").start(() -> {
        while (!silent.isClosed()) {
          try {
            Socket socket = silent.accept();
            held.add(socket);
            if (ConnectorTest.answerUpgrade(socket, 0)) {
              acceptedNanos.add(System.nanoTime());
            }
          } catch (IOException | java.security.NoSuchAlgorithmException e) {
            if (silent.isClosed()) {
              return;
            }
          }
        }
      });
      Connector connector = new Connector(URI.create("ws://127.0.0.1:" + silent.getLocalPort() + "/modcron-bridge"),
          link -> Session.connecting(link, server, new Quiet(), hello, timing, scheduler, random), scheduler,
          new Random(1), Dialler.jdk(), Duration.ofMillis(50), Duration.ofMillis(100), Duration.ofSeconds(2));
      try {
        connector.start();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (acceptedNanos.size() < 2 && System.nanoTime() < end) {
          Thread.sleep(20);
        }
        assertThat(acceptedNanos).as("connections opened").hasSizeGreaterThanOrEqualTo(2);
        long gapMillis = TimeUnit.NANOSECONDS.toMillis(acceptedNanos.get(1) - acceptedNanos.get(0));
        // silence noticed after 400 ms (the check runs every 33 ms), then at most 100 ms before the next dial: well
        // under the 2 seconds a close waits for the other side's answer
        assertThat(gapMillis).as("milliseconds from one connection to the next").isLessThan(1_500);
      } finally {
        connector.close();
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

  /**
   * The old connection's socket, still closing while the next connection is up, answers at last: a message, then its
   * close. Nothing of it reaches the new session or its side.
   */
  @Test
  void whatTheOldSocketSaysWhileItClosesNeverReachesTheNextSession() throws Exception {
    List<Socket> held = new CopyOnWriteArrayList<>();
    List<String> oldSocket = new CopyOnWriteArrayList<>();
    List<Session> sessions = new CopyOnWriteArrayList<>();
    List<Recorder> sides = new CopyOnWriteArrayList<>();
    AtomicInteger accepted = new AtomicInteger();
    // the first session goes silent soon; the next ones wait long, so that any further connection is one too many
    Timing patient = new Timing(Duration.ofSeconds(5), Duration.ofSeconds(10));
    ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(URI.create("ws://localhost/modcron-bridge")));
    Hello hello = new Hello(1, Kind.SERVER, "modcron-1-id", "modcron-1", "test/1", 1L << 20, 1L << 16, null);
    Timing timing = new Timing(Duration.ofMillis(100), GONE_AFTER);
    SecureRandom random = new SecureRandom();
    // closed by hand in the inner finally, before the acceptor is joined
    ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    try {
      Thread acceptor = Thread.ofPlatform().daemon().name("late-answer").start(() -> {
        boolean first = true;
        while (!listener.isClosed()) {
          try {
            Socket socket = listener.accept();
            held.add(socket);
            accepted.incrementAndGet();
            boolean answerLate = first;
            first = false;
            // each connection on its own thread: the next one opens while the first is still closing
            Thread.ofPlatform().daemon().name("late-answer-connection").start(() -> {
              try {
                if (ConnectorTest.answerUpgrade(socket, 0) && answerLate) {
                  // silent until the client's close has come, and a little longer: the next connection is up by then
                  awaitClose(socket);
                  Thread.sleep(300);
                  java.io.OutputStream out = socket.getOutputStream();
                  out.write(new byte[] {(byte) 0x82, 3, 1, 2, 3});
                  out.write(new byte[] {(byte) 0x88, 0});
                  out.flush();
                  oldSocket.add("answered");
                }
              } catch (IOException | java.security.NoSuchAlgorithmException | InterruptedException e) {
                oldSocket.add("failed: " + e);
              }
            });
          } catch (IOException e) {
            return;
          }
        }
      });
      Connector connector = new Connector(URI.create("ws://127.0.0.1:" + listener.getLocalPort() + "/modcron-bridge"),
          link -> {
            Recorder side = new Recorder();
            Session session = Session.connecting(link, server, side, hello, sessions.isEmpty() ? timing : patient,
                scheduler, random);
            sides.add(side);
            sessions.add(session);
            return session;
          }, scheduler, new Random(1), Dialler.jdk(), Duration.ofMillis(50), Duration.ofSeconds(5),
          Duration.ofSeconds(2));
      try {
        connector.start();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (oldSocket.isEmpty() && System.nanoTime() < end) {
          Thread.sleep(20);
        }
        assertThat(oldSocket).as("the old socket answered").contains("answered");
        assertThat(sessions).as("sessions started").hasSizeGreaterThanOrEqualTo(2);
        Thread.sleep(500);
        // the first session heard only its own end; the second, still in its handshake (it waits 10 seconds), heard
        // nothing at all: the old socket's message and close reached neither, nor made the connector dial again
        assertThat(sides.get(0).heard).containsExactly("closed: the handshake did not finish within 400 ms");
        assertThat(sides.get(1).heard).as("the second session's side").isEmpty();
        assertThat(sessions.get(1).isClosed()).as("the second session closed").isFalse();
        assertThat(accepted.get()).as("connections opened").isEqualTo(2);
      } finally {
        connector.close();
        listener.close();
        acceptor.join(2_000);
      }
    } finally {
      for (Socket socket : held) {
        socket.close();
      }
      scheduler.shutdownNow();
    }
  }

  /** Reads WebSocket frames from the client until its close. */
  private static void awaitClose(Socket socket) throws IOException {
    java.io.DataInputStream in = new java.io.DataInputStream(socket.getInputStream());
    while (true) {
      int opcode = in.readUnsignedByte() & 0x0f;
      int length = in.readUnsignedByte() & 0x7f;
      long size = length == 126 ? in.readUnsignedShort() : length == 127 ? in.readLong() : length;
      in.readFully(new byte[4]);
      in.readFully(new byte[(int) size]);
      if (opcode == 8) {
        return;
      }
    }
  }

  /** Records what a session tells its side. */
  private static final class Recorder implements SessionListener {
    final List<String> heard = new CopyOnWriteArrayList<>();

    @Override
    public void opened(Session session, Hello other) {
      heard.add("opened");
    }

    @Override
    public void frame(Session session, Frame frame) {
      heard.add("frame " + frame);
    }

    @Override
    public void chunk(Session session, Chunk chunk) {
      heard.add("chunk");
    }

    @Override
    public void closed(Session session, String reason) {
      heard.add("closed: " + reason);
    }
  }

  /** A side that hears nothing it needs to act on. */
  private static final class Quiet implements SessionListener {
    @Override
    public void opened(Session session, Hello other) {}

    @Override
    public void frame(Session session, Frame frame) {}

    @Override
    public void chunk(Session session, Chunk chunk) {}

    @Override
    public void closed(Session session, String reason) {}
  }
}
