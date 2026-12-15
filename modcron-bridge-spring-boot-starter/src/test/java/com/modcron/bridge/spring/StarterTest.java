package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.BridgeContext;
import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.BridgeRefused;
import com.modcron.bridge.BridgeStatus;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.spring.testapp.TestApp;
import com.modcron.bridge.standin.ConnectorWire;
import com.modcron.bridge.standin.StandInModcron;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/** The starter in a running Spring Boot app, with the stand-in Modcron over a real WebSocket. */
class StarterTest {
  /** The stand-in's flows. */
  public static final class Flows {
    final List<String> taken = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "signup", description = "Takes signups")
    public void signup(JsonNode payload, BridgeContext context) {
      taken.add("signup " + payload.get("seq").asInt());
    }

    @BridgeHandler(name = "visit", description = "Takes visits")
    public void visit(JsonNode payload) {
      taken.add("visit " + payload.get("seq").asInt());
    }

    @BridgeHandler(name = "credit-check", description = "Checks credit")
    public TestApp.CreditCheck creditCheck(TestApp.CreditRequest request) {
      return new TestApp.CreditCheck(request.seq(), 99);
    }
  }

  @TempDir Path dir;
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final Flows flows = new Flows();
  private RunningApp app;
  private StandInModcron modcron;

  @BeforeEach
  void clear() {
    TestApp.RECORD.clear();
  }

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

  private StandInModcron standIn(StandInModcron.Settings settings) {
    return new StandInModcron(settings, new ConnectorWire(app.address(), scheduler, new Random(1),
        Duration.ofMillis(50)), flows);
  }

  @Test
  void anAppPairsOnItsPairingPageAndBothSidesWork() throws Exception {
    app = new RunningApp(dir.resolve("app")).start();
    assertThat(app.get("/admin/modcron-bridge", false).statusCode()).isEqualTo(403);
    assertThat(app.get("/admin/modcron-bridge", true).body()).contains("unpaired", "Make a pairing code");
    assertThat(app.get("/actuator/health", false).body()).contains("\"modcronBridge\"", "\"state\":\"unpaired\"");

    String code = app.makeCode();
    modcron = standIn(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")));
    modcron.paste(code);
    modcron.start();
    assertThat(modcron.awaitUp(Duration.ofSeconds(10)).name()).isEqualTo("test-app");
    await(() -> app.bridge().status().isUp());
    await(() -> TestApp.RECORD.events.contains("up modcron-1"));
    assertThat(app.get("/actuator/health", false).body()).contains("\"state\":\"up\"", "\"otherSide\":\"modcron-1\"");

    app.bridge().send(new TestApp.Signup(1, "a@example.com"));
    app.bridge().send(new TestApp.Visit(1, "/"));
    await(() -> flows.taken.size() == 2);
    assertThat(flows.taken).containsExactlyInAnyOrder("signup 1", "visit 1");

    Frame.Answer invite = modcron.call("create-invite", new TestApp.InviteRequest(7, "b@example.com"),
        Duration.ofSeconds(5)).get(5, TimeUnit.SECONDS);
    assertThat(invite.payload().get("url").asString()).isEqualTo("https://example.com/i/7");
    assertThat(app.bridge().call("credit-check", new TestApp.CreditRequest(3), Duration.ofSeconds(5),
        TestApp.CreditCheck.class)).isEqualTo(new TestApp.CreditCheck(3, 99));
    assertThatThrownBy(() -> app.bridge().call("unknown", new TestApp.CreditRequest(3), Duration.ofSeconds(5),
        TestApp.CreditCheck.class)).isInstanceOf(BridgeRefused.class);

    assertThat(app.get("/actuator/metrics/modcron.bridge.sent", false).body()).contains("modcron.bridge.sent");
    BridgeStatus status = app.bridge().status();
    assertThat(status.otherSideTakes()).extracting(Frame.Take::name)
        .containsExactlyInAnyOrder("signup", "visit", "credit-check");

    modcron.close();
    modcron = null;
    await(() -> TestApp.RECORD.events.contains("down"));
    assertThat(app.get("/actuator/health", false).statusCode()).isEqualTo(503);
  }

  @Test
  void modcronUnpairingWhileConnectedIsShownOnThePairingPageAndInHealth() throws Exception {
    app = new RunningApp(dir.resolve("app")).start();
    modcron = standIn(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")));
    modcron.paste(app.makeCode());
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(10));
    await(() -> app.bridge().status().isUp());

    modcron.unpairAndSaySo();
    String words = "'modcron-1' unpaired this app: make a new pairing code to pair again";
    await(() -> app.bridge().status().state() == BridgeStatus.State.UNPAIRED);
    assertThat(app.bridge().status().reason()).isEqualTo(words);
    // the page writes the words as HTML: the quotes around the name are escaped
    assertThat(app.get("/admin/modcron-bridge", true).body()).contains("unpaired",
        words.replace("'", "&#39;"), "Make a pairing code");
    assertThat(app.get("/actuator/health", false).body()).contains("\"state\":\"unpaired\"",
        "\"reason\":\"" + words + "\"");
  }

  @Test
  void anAppPairsWithACodeMadeInModcronFromASetting() throws Exception {
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
        new ConnectorWire(java.net.URI.create("ws://localhost:1/none"), scheduler, new Random(1),
            Duration.ofMillis(50)), flows);
    String code = modcron.makeCode().text();
    modcron.close();
    app = new RunningApp(dir.resolve("app"), "modcron.bridge.pair-with=" + code).start();
    assertThat(app.bridge().status().state()).isEqualTo(BridgeStatus.State.PAIRING);
    modcron = standIn(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")));
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(10));
    await(() -> app.bridge().status().isUp());

    // the setting is still there at the next start, and pairs nothing again
    app.stop();
    app.start();
    await(() -> app.bridge().status().isUp());
    assertThat(modcron.isPaired()).isTrue();
  }

  @Test
  void versionMismatchAndAnUnpairedKeyAreRefusedInWordsOverAWebSocket() throws Exception {
    app = new RunningApp(dir.resolve("app")).start();
    String code = app.makeCode();
    modcron = standIn(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")).protocol(2));
    modcron.paste(code);
    modcron.start();
    String words = "modcron-1 speaks bridge protocol 2; test-app speaks 1: update test-app";
    try {
      await(() -> modcron.closeReasons().contains(words));
      await(() -> words.equals(app.bridge().status().reason()));
    } catch (AssertionError e) {
      throw new AssertionError("stand-in: " + modcron.closeReasons().stream().distinct().toList() + "; app: "
          + app.bridge().status().reason(), e);
    }
    modcron.close();

    modcron = standIn(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")));
    modcron.paste(app.makeCode());
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(10));
    // the app's side too: the stand-in can be up a moment before the app has the session, and an unpair before that
    // has nothing to say it over
    await(() -> app.bridge().status().isUp());
    app.bridge().unpair();
    try {
      await(() -> modcron.closeReasons().contains(PairingWords.NOT_PAIRED));
    } catch (AssertionError e) {
      throw new AssertionError("stand-in: " + modcron.closeReasons().stream().distinct().toList() + "; app: "
          + app.bridge().status().reason(), e);
    }
    assertThat(app.bridge().status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    // said over the WebSocket before the keys went: the stand-in unpaired too
    assertThat(modcron.isPaired()).isFalse();
  }

  static void await(BooleanSupplier condition) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("condition not met within 20 s");
      }
      Thread.sleep(20);
    }
  }
}
