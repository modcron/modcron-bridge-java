package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.BridgeStatus;
import com.modcron.bridge.spring.testapp.TestApp;
import com.modcron.bridge.standin.ConnectorWire;
import com.modcron.bridge.standin.StandInModcron;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.JsonNode;

/**
 * A connection whose other side has stopped reading: the web server holds a write to it for as long as its own limit
 * says (Tomcat: 20 seconds), and an unpair or a close must not wait for that.
 */
class DeafLinkTest {
  /** Longer than an unpair may take on such a connection, and shorter than Tomcat holds one write. */
  private static final Duration WITHIN = Duration.ofSeconds(10);

  /** The stand-in's flows: it takes every visit. */
  public static final class Flows {
    @BridgeHandler(name = "visit", description = "Takes visits")
    public void visit(JsonNode payload) {}
  }

  @TempDir Path dir;
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private RunningApp app;
  private StandInModcron modcron;
  private Relay relay;

  @AfterEach
  void stop() throws IOException {
    if (modcron != null) {
      modcron.close();
    }
    if (relay != null) {
      relay.close();
    }
    if (app != null) {
      app.close();
    }
    scheduler.shutdownNow();
  }

  @Test
  void anUnpairReturnsAndTheConnectionIsClosedWhenTheOtherSideHasStoppedReading() throws Exception {
    // a window larger than what the sockets hold, so that the app's writes get stuck before the window stops them
    long window = 64L << 20;
    app = new RunningApp(dir.resolve("app"), "modcron.bridge.window-bytes=" + window).start();
    relay = new Relay(app.address().getPort());
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")).window(window),
        new ConnectorWire(relay.address(), scheduler, new Random(1), Duration.ofMillis(50)), new Flows());
    modcron.paste(app.makeCode());
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(10));
    StarterTest.await(() -> app.bridge().status().isUp());

    Socket deaf = relay.stopReadingFromTheApp();
    String page = "/" + "p".repeat(300_000);
    int events = 100;
    for (int seq = 0; seq < events; seq++) {
      app.bridge().send(new TestApp.Visit(seq, page));
    }
    awaitStuck();
    assertThat(app.bridge().highestInFlightBytes()).as("bytes sent of %d events", events)
        .isLessThan(events * 300_000L);

    CompletableFuture<Void> unpaired = CompletableFuture.runAsync(app.bridge()::unpair,
        task -> Thread.ofPlatform().daemon().start(task));
    unpaired.get(WITHIN.toSeconds(), TimeUnit.SECONDS);
    assertThat(app.bridge().status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(endsWithin(deaf, WITHIN)).as("the app closed the connection").isTrue();
  }

  /** The session limits its wait for a send by the future it is given, so a send must never keep the caller. */
  @Test
  void aSendAndACloseThatTheWebServerHoldsDoNotKeepTheirCaller() throws Exception {
    CountDownLatch free = new CountDownLatch(1);
    CountDownLatch held = new CountDownLatch(2);
    WebSocketSession socket = (WebSocketSession) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {WebSocketSession.class}, (proxy, method, args) -> {
          if (method.getName().equals("sendMessage") || method.getName().equals("close")) {
            held.countDown();
            free.await();
          }
          return null;
        });
    try {
      BridgeWebSocketHandler.SocketLink link = new BridgeWebSocketHandler.SocketLink(socket);
      List<CompletableFuture<Void>> sends = new CopyOnWriteArrayList<>();
      Thread caller = Thread.ofPlatform().daemon().start(() -> {
        sends.add(link.send(ByteBuffer.allocate(10)));
        link.close("unpaired");
      });
      assertThat(caller.join(WITHIN)).as("the caller came back").isTrue();
      CompletableFuture<Void> sent = sends.getFirst();
      assertThat(held.await(WITHIN.toSeconds(), TimeUnit.SECONDS)).as("the web server has both").isTrue();
      assertThat(sent).isNotDone();
      free.countDown();
      sent.get(WITHIN.toSeconds(), TimeUnit.SECONDS);
    } finally {
      free.countDown();
    }
  }

  /** Waits until what the app has sent has not grown for a second. */
  private void awaitStuck() throws InterruptedException {
    long before = -1;
    long now = app.bridge().highestInFlightBytes();
    while (now != before) {
      Thread.sleep(1_000);
      before = now;
      now = app.bridge().highestInFlightBytes();
    }
  }

  /** {@return whether the connection's end comes, once what was still on its way has been read} */
  private static boolean endsWithin(Socket socket, Duration within) throws IOException {
    socket.setSoTimeout((int) within.toMillis());
    byte[] buffer = new byte[1 << 16];
    InputStream in = socket.getInputStream();
    try {
      while (in.read(buffer) >= 0) {
        // what the app wrote before it closed
      }
      return true;
    } catch (SocketTimeoutException e) {
      return false;
    } catch (IOException e) {
      // cut with data still to be sent: a reset
      return true;
    }
  }

  /** Stands between the stand-in and the app, and can stop reading what the app writes, as a side that hangs does. */
  private static final class Relay implements AutoCloseable {
    private final ServerSocket listening = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    private final int appPort;
    private volatile boolean deaf;
    private volatile Socket towardsApp;

    Relay(int appPort) throws IOException {
      this.appPort = appPort;
      Thread.ofPlatform().daemon().name("relay").start(this::accept);
    }

    URI address() {
      return URI.create("ws://localhost:" + listening.getLocalPort() + "/modcron-bridge");
    }

    /** Stops reading from the app; the connection stays, and what the stand-in says still reaches the app. */
    Socket stopReadingFromTheApp() {
      // a read under way still passes on the next thing the app writes
      deaf = true;
      return towardsApp;
    }

    private void accept() {
      while (!listening.isClosed()) {
        try {
          Socket modcron = listening.accept();
          Socket app = new Socket();
          // small, so that the app's writes get stuck soon
          app.setReceiveBufferSize(1 << 16);
          app.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), appPort));
          towardsApp = app;
          Thread.ofPlatform().daemon().name("relay-to-app").start(() -> pass(modcron, app, false));
          Thread.ofPlatform().daemon().name("relay-from-app").start(() -> pass(app, modcron, true));
        } catch (IOException e) {
          // the stand-in dials again, or the test is over
        }
      }
    }

    private void pass(Socket from, Socket to, boolean fromTheApp) {
      byte[] buffer = new byte[1 << 16];
      try {
        InputStream in = from.getInputStream();
        OutputStream out = to.getOutputStream();
        int n;
        while (!(fromTheApp && deaf) && (n = in.read(buffer)) >= 0) {
          out.write(buffer, 0, n);
        }
        if (!(fromTheApp && deaf)) {
          to.close();
        }
      } catch (IOException e) {
        // one of the two has closed
      }
    }

    @Override
    public void close() throws IOException {
      listening.close();
      Socket app = towardsApp;
      if (app != null) {
        app.close();
      }
    }
  }
}
