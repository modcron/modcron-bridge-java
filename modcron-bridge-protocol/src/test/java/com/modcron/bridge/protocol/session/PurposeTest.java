package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.protocol.pairing.Purpose;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Two purposes refuse each other: a code in words, a connection in the handshake. */
class PurposeTest {
  static final Purpose OTHER = new Purpose("tst1:", "test-purpose", Purpose.Carries.MESSAGES,
      Purpose.CodeTime.BOTH_SIDES,
      new Purpose.Words("test code", "Test Purpose code", "joined", "join again", "test protocol"));
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final Timing PATIENT = new Timing(Duration.ofSeconds(10), Duration.ofSeconds(30));
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

  @AfterEach
  void stop() {
    scheduler.shutdownNow();
  }

  static PairingCode code(Purpose purpose) {
    return PairingCode.make(purpose, URI.create("wss://example.com/x"), X25519KeyPair.generate(RANDOM).publicKey(),
        "modcron-1", Instant.parse("2026-12-10T23:00:00Z"), RANDOM);
  }

  /** A pairing of another purpose, otherwise as any. */
  private record Of(Purpose purpose, Pairing to) implements Pairing {
    @Override
    public X25519KeyPair ownKeys() {
      return to.ownKeys();
    }

    @Override
    public Verdict check(byte[] otherStaticKey) {
      return to.check(otherStaticKey);
    }

    @Override
    public String acceptToken(byte[] otherStaticKey, Hello otherHello) {
      return to.acceptToken(otherStaticKey, otherHello);
    }

    @Override
    public String refuseUnknown(byte[] otherStaticKey, Hello otherHello) {
      return to.refuseUnknown(otherStaticKey, otherHello);
    }

    @Override
    public void paired(byte[] otherStaticKey, Hello otherHello) {
      to.paired(otherStaticKey, otherHello);
    }
  }

  @Test
  void aBridgesPurposeIsWhatEveryReleasedVersionSpeaks() {
    assertThat(Purpose.MESSAGES.codePrefix()).isEqualTo("mcb1:");
    assertThat(Purpose.MESSAGES.prologueBytes()).isEqualTo("modcron-bridge".getBytes(StandardCharsets.US_ASCII))
        .isEqualTo(Session.PROLOGUE);
    assertThat(new MemoryPairing("a").purpose()).isEqualTo(Purpose.MESSAGES);
    assertThat(PairingWords.notPaired(null)).isEqualTo(PairingWords.NOT_PAIRED);
    assertThat(PairingWords.usedOrExpired("m")).isEqualTo("This pairing code was already used or has expired (a code "
        + "is valid for 10 minutes, once): make a new one on 'm' and paste it again.");
    assertThat(PairingWords.notIssuedHere("m")).isEqualTo("This pairing code is not one 'm' knows (it may have been "
        + "made on another side, or 'm' was reset): make a new one on 'm' and paste it again.");
  }

  @Test
  void aCodeReadsBackForItsOwnPurposeOnly() {
    PairingCode bridge = code(Purpose.MESSAGES);
    PairingCode other = code(OTHER);
    assertThat(other.text()).startsWith("tst1:");
    assertThat(PairingCode.parse(other.text(), OTHER)).isEqualTo(other);
    assertThat(PairingCode.parse(bridge.text())).isEqualTo(bridge);
    assertThatThrownBy(() -> PairingCode.parse(other.text())).hasMessage(
        "this is not a Modcron Bridge pairing code (it should start with \"mcb1:\")");
    assertThatThrownBy(() -> PairingCode.parse(bridge.text(), OTHER)).hasMessage(
        "this is a Modcron Bridge pairing code, not a Test Purpose code (which starts with \"tst1:\")");
    assertThatThrownBy(() -> PairingCode.parse("hello", OTHER)).hasMessage(
        "this is not a Test Purpose code (it should start with \"tst1:\")");
    assertThatThrownBy(() -> PairingCode.parse("tst1:!!!", OTHER)).hasMessage(
        "this test code is damaged: copy it again");
  }

  @Test
  void refusalsUseThePurposesWords() {
    assertThat(PairingWords.notPaired(OTHER, "b")).isEqualTo(
        "This side is not joined with 'b' (or with this one): join again with a new code.");
    String used = PairingWords.usedOrExpired(OTHER, "b");
    assertThat(used).startsWith("This test code was already used");
    assertThat(PairingWords.brief(OTHER, used)).isEqualTo(
        "Test code already used or expired: make a new one on 'b' and paste it again");
  }

  @Test
  void aConnectionToAnotherPurposeFailsInTheHandshakeAndSaysToCheckTheAddress() throws Exception {
    MemoryPairing listening = new MemoryPairing("modcron-2");
    MemoryPairing dialling = new MemoryPairing("modcron-1");
    dialling.paste(listening.make(null));
    MemoryLink[] links = MemoryLink.pair();
    SessionTest.Recorder listeningSide = new SessionTest.Recorder();
    SessionTest.Recorder diallingSide = new SessionTest.Recorder();
    links[0].deliverTo(Session.listening(links[1], new Of(OTHER, listening), listeningSide,
        SessionTest.hello("modcron-2", Kind.SERVER, 1), PATIENT, scheduler, RANDOM));
    links[1].deliverTo(Session.connecting(links[0], dialling, diallingSide,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, RANDOM));
    assertThat(diallingSide.closed.get(10, TimeUnit.SECONDS)).contains("did not decrypt")
        .endsWith(". Check the address: what listens there may be for something else");
    listeningSide.closed.get(10, TimeUnit.SECONDS);
    assertThat(diallingSide.opened).isNotDone();
    assertThat(listeningSide.opened).isNotDone();
    assertThat(listening.isPaired()).isFalse();
    assertThat(dialling.isPaired()).isFalse();
  }

  @Test
  void aVersionMismatchIsSaidInThePurposesWords() throws Exception {
    MemoryPairing listening = new MemoryPairing("modcron-2");
    MemoryPairing dialling = new MemoryPairing("modcron-1");
    dialling.paste(listening.make(null));
    MemoryLink[] links = MemoryLink.pair();
    SessionTest.Recorder diallingSide = new SessionTest.Recorder();
    links[0].deliverTo(Session.listening(links[1], new Of(OTHER, listening), new SessionTest.Recorder(),
        SessionTest.hello("modcron-2", Kind.SERVER, 1), PATIENT, scheduler, RANDOM));
    links[1].deliverTo(Session.connecting(links[0], new Of(OTHER, dialling), diallingSide,
        SessionTest.hello("modcron-1", Kind.SERVER, 2), PATIENT, scheduler, RANDOM));
    assertThat(diallingSide.closed.get(10, TimeUnit.SECONDS)).isEqualTo(
        "modcron-1 speaks test protocol 2; modcron-2 speaks 1: update modcron-2");
  }
}
