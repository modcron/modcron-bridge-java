package com.modcron.bridge;

import static com.modcron.bridge.BridgeTest.awaitTrue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.standin.MemoryWire;
import com.modcron.bridge.standin.StandInModcron;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/** Unpairing is said before the keys go: what the app shows, and that its outbox is kept for the next pairing. */
class UnpairingTest {
  @BridgeEvent(name = "signup", description = "A visitor signed up")
  record Signup(int seq) {}

  /** The flows of a Modcron that takes signups. */
  public static final class Flows {
    final List<JsonNode> signups = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "signup", description = "Takes signups")
    public void signup(JsonNode payload) {
      signups.add(payload);
    }
  }

  private static final String UNPAIRED = "'modcron-1' unpaired this app: make a new pairing code to pair again";

  @TempDir Path dir;
  private Bridge app;
  private StandInModcron modcron;
  private MemoryWire wire;
  private final List<BridgeStatus> downs = new CopyOnWriteArrayList<>();

  @AfterEach
  void stop() {
    if (modcron != null) {
      modcron.close();
    }
    if (app != null) {
      app.close();
    }
  }

  /** A stand-in from the given folder; with no flows, it takes nothing, so the app's events wait in its outbox. */
  private StandInModcron standIn(String folder, Object... flows) {
    wire = new MemoryWire(() -> app, 20);
    return new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve(folder)), wire, flows);
  }

  private void pairWithAStandInThatTakesNothing() throws Exception {
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    app.addListener(new BridgeListener() {
      @Override
      public void down(BridgeStatus status) {
        downs.add(status);
      }
    });
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    modcron = standIn("modcron");
    modcron.paste(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> app.status().isUp());
  }

  @Test
  void modcronUnpairingWhileConnectedLeavesTheAppUnpairedInWordsWithItsOutboxKept() throws Exception {
    pairWithAStandInThatTakesNothing();
    for (int i = 0; i < 3; i++) {
      app.send(new Signup(i));
    }
    assertThat(app.status().counts().waiting()).isEqualTo(3);

    modcron.unpairAndSaySo();
    String words = UNPAIRED + "; 3 events wait to be sent after you pair again";
    awaitTrue(() -> app.status().state() == BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).isEqualTo(words);
    assertThat(app.status().counts().waiting()).isEqualTo(3);
    awaitTrue(() -> !downs.isEmpty());
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(downs.getFirst().reason()).isEqualTo(words);
    assertThatThrownBy(() -> app.call("quote", "x", Duration.ofSeconds(1), Void.class))
        .isInstanceOf(BridgeOffline.class).hasMessage(words + ": cannot call 'quote'");

    // the stand-in keeps dialling with its new key, as an older Modcron would: refused, and the words stay
    int before = modcron.closeReasons().size();
    awaitTrue(() -> modcron.closeReasons().size() >= before + 2);
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).isEqualTo(words);
    app.send(new Signup(3));
    assertThat(app.status().reason())
        .isEqualTo(UNPAIRED + "; 4 events wait to be sent after you pair again");

    // still said after a restart, from the note in the pairing file
    modcron.close();
    java.time.Instant since = app.status().since();
    app.close();
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason())
        .isEqualTo(UNPAIRED + "; 4 events wait to be sent after you pair again");
    assertThat(app.status().since()).isEqualTo(since);

    // whichever Modcron pairs next gets every event that waited: never a loss
    Flows flows = new Flows();
    modcron = standIn("modcron-2", flows);
    modcron.paste(app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text());
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.PAIRING);
    modcron.start();
    awaitTrue(() -> flows.signups.size() == 4);
    assertThat(flows.signups).extracting(s -> s.get("seq").asInt()).containsExactly(0, 1, 2, 3);
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(app.status().reason()).isNull();
  }

  @Test
  void theAppUnpairingForgetsItsKeysEvenWhenTheOtherSideClosesBeforeTheUnpairingGoesOn() throws Exception {
    pairWithAStandInThatTakesNothing();
    // the bye arrives, the stand-in unpairs and closes, and the app hears the close before the thread that said
    // the bye goes on: the app forgets its keys all the same, and whoever hears it is down hears it is unpaired
    wire.holdAppSendsUntil(() -> !downs.isEmpty());
    app.unpair();
    awaitTrue(() -> !modcron.isPaired());
    assertThat(downs).isNotEmpty();
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
  }

  @Test
  void aCloseHeardLateAfterTheAppUnpairedLeavesTheNextPairingAlone() throws Exception {
    pairWithAStandInThatTakesNothing();
    // the app's session closes on the thread that hears the stand-in close, and that thread is held before the app
    // handles the close, while unpair() returns and the app makes a new code: the late close must leave it alone
    java.util.concurrent.atomic.AtomicBoolean newCode = new java.util.concurrent.atomic.AtomicBoolean();
    wire.holdAppSendsUntil(() -> !app.status().isUp());
    wire.holdAppCloseUntil(newCode::get);
    app.unpair();
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    newCode.set(true);
    awaitTrue(() -> !downs.isEmpty());

    modcron.close();
    modcron = standIn("modcron-2");
    modcron.paste(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> app.status().isUp());
  }

  @Test
  void anAppThatUnpairsItselfSaysUnpairedHereAlsoAfterARestart() throws Exception {
    pairWithAStandInThatTakesNothing();
    app.unpair();
    awaitTrue(() -> !modcron.isPaired());
    String here = "Unpaired here: make a new pairing code to pair again";
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).isEqualTo(here);

    modcron.close();
    app.close();
    // no "by" at all: a JSON null reads back as "" on Jackson 3.0.0, so this holds the line on every Jackson version
    Path file = dir.resolve("app").resolve("pairing.json");
    assertThat(java.nio.file.Files.readString(file)).contains("\"unpaired\"").doesNotContain("\"by\"");
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).isEqualTo(here);
    app.close();

    // a note written with "by": null (as a build before this fix did) still reads as unpaired here
    String json = java.nio.file.Files.readString(file);
    java.nio.file.Files.writeString(file,
        json.replaceFirst("\"unpaired\"\\s*:\\s*\\{", "\"unpaired\": {\"by\": null, "));
    assertThat(java.nio.file.Files.readString(file)).contains("\"by\": null");
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class).build();
    assertThat(app.status().reason()).isEqualTo(here);
  }

  @Test
  void theAppUnpairingWhileConnectedSaysSoAndTheOtherSideUnpairsToo() throws Exception {
    pairWithAStandInThatTakesNothing();
    app.unpair();
    awaitTrue(() -> !modcron.isPaired());
    // the stand-in drops the key before it notes the close's reason
    awaitTrue(() -> modcron.closeReasons().contains("unpaired by test-app: make a new pairing code to pair again"));
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
    assertThat(app.status().reason()).doesNotContain("unpaired this app");
    // told after the keys went: whoever hears it is down hears it is unpaired
    awaitTrue(() -> !downs.isEmpty());
    assertThat(downs.getFirst().state()).isEqualTo(BridgeStatus.State.UNPAIRED);
  }

  @Test
  void anAppUnpairedWhileAwayIsNotTakenAsUnpairedButSaysWhatMayHaveHappened() throws Exception {
    pairWithAStandInThatTakesNothing();
    modcron.close();
    awaitTrue(() -> !app.status().isUp());
    app.send(new Signup(0));

    // unpaired over there while the app was away: it never heard a bye that says so
    modcron = standIn("modcron");
    modcron.unpair();
    modcron.start();
    awaitTrue(() -> Bridge.NOT_RECOGNISED.equals(app.status().reason()));
    assertThat(Bridge.NOT_RECOGNISED)
        .isEqualTo("the other side does not recognise this pairing; if it was unpaired there, make a new pairing code");
    BridgeStatus status = app.status();
    assertThat(status.state()).isEqualTo(BridgeStatus.State.DOWN);
    assertThat(status.otherSide().name()).isEqualTo("modcron-1");
    assertThat(status.counts().waiting()).isEqualTo(1);
  }

  @Test
  void aDamagedUnpairedNoteIsRefusedInWordsAtTheStart() throws Exception {
    app = Bridge.builder().name("test-app").dataDir(dir.resolve("app")).build();
    app.close();
    app = null;
    Path file = dir.resolve("app").resolve("pairing.json");
    String json = java.nio.file.Files.readString(file);
    java.nio.file.Files.writeString(file, json.replaceFirst("\\{", "{\"unpaired\": {},"));
    assertThatThrownBy(() -> Bridge.builder().name("test-app").dataDir(dir.resolve("app")).build())
        .isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot read")
        .hasMessageEndingWith("the unpaired note has no time");
    java.nio.file.Files.writeString(file, json.replaceFirst("\\{", "{\"unpaired\": {\"at\": \"soon\"},"));
    assertThatThrownBy(() -> Bridge.builder().name("test-app").dataDir(dir.resolve("app")).build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageEndingWith("the unpaired note's time 'soon' is not a date and time");
  }

  @Test
  void theWordsCountWhatWaits() {
    assertThat(Bridge.unpairedWords("modcron-1", 0)).isEqualTo(UNPAIRED);
    assertThat(Bridge.unpairedWords("modcron-1", 1))
        .isEqualTo(UNPAIRED + "; 1 event waits to be sent after you pair again");
    assertThat(Bridge.unpairedWords("modcron-1", 2))
        .isEqualTo(UNPAIRED + "; 2 events wait to be sent after you pair again");
  }
}
