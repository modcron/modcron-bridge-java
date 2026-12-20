package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.BridgeStatus;
import com.modcron.bridge.spring.testapp.TestApp;
import com.modcron.bridge.standin.ConnectorWire;
import com.modcron.bridge.standin.StandInModcron;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * The side that dials (here the stand-in Modcron, over the protocol module's own WebSocket client) unpairs while the
 * app is writing to it as fast as it can: the app still hears that it was unpaired. The bye with {@code unpaired} is
 * the last message before the close, so it is lost if the dialling side cuts the connection before the app has read it.
 */
class UnpairWhileWritingTest {
  /** The stand-in's flows: it takes every visit. */
  public static final class Flows {
    final AtomicInteger taken = new AtomicInteger();

    @BridgeHandler(name = "visit", description = "Takes visits")
    public void visit(JsonNode payload) {
      taken.incrementAndGet();
    }
  }

  @TempDir Path dir;
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final Flows flows = new Flows();
  private RunningApp app;
  private StandInModcron modcron;

  @AfterEach
  void stop() {
    if (modcron != null) {
      modcron.close();
    }
    if (app != null) {
      app.close();
    }
    scheduler.shutdownNow();
  }

  @Test
  void anUnpairFromTheDiallingSideReachesAnAppThatIsWritingToIt() throws Exception {
    app = new RunningApp(dir.resolve("app")).start();
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
        new ConnectorWire(app.address(), scheduler, new Random(1), Duration.ofMillis(50)), flows);
    modcron.paste(app.makeCode());
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(10));
    StarterTest.await(() -> app.bridge().status().isUp());

    // about 18 MB waiting, sent as fast as the 4 MB window lets it: the app is still writing when the bye goes
    String page = "/" + "p".repeat(30_000);
    for (int seq = 0; seq < 600; seq++) {
      app.bridge().send(new TestApp.Visit(seq, page));
    }
    StarterTest.await(() -> flows.taken.get() >= 20);
    modcron.unpairAndSaySo();

    String words = "'modcron-1' unpaired this app: make a new pairing code to pair again";
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (app.bridge().status().state() != BridgeStatus.State.UNPAIRED && System.nanoTime() < end) {
      Thread.sleep(20);
    }
    BridgeStatus status = app.bridge().status();
    assertThat(status.state()).as("the app, %d visits taken; its reason: %s; the stand-in's: %s", flows.taken.get(),
        status.reason(), modcron.closeReasons().stream().distinct().toList()).isEqualTo(BridgeStatus.State.UNPAIRED);
    // the words go on with how many events wait to be sent after pairing again
    assertThat(status.reason()).startsWith(words);
  }
}
