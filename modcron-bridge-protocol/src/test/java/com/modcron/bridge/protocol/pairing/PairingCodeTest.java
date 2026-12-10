package com.modcron.bridge.protocol.pairing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.noise.X25519KeyPair;
import java.net.URI;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

class PairingCodeTest {
  private static final Instant NOW = Instant.parse("2026-12-10T23:00:00Z");

  @Test
  void aFingerprintIsTheFirst16BytesOfSha256InBase32() {
    byte[] key = HexFormat.of().parseHex("4a3acbfdb163dec651dfa3194dece676d437029c62a408b4c5ea9114246e4893");
    assertThat(Fingerprint.of(key)).hasSize(26).matches("[A-Z2-7]{26}");
    assertThat(Fingerprint.of(new byte[32])).isEqualTo("MZUHVLPYMK6XO3EPYGFY5H4OEA");
  }

  @Test
  void aCodeReadsBackAsMade() {
    SecureRandom random = new SecureRandom();
    X25519KeyPair keys = X25519KeyPair.generate(random);
    PairingCode code = PairingCode.make(URI.create("wss://example.com/modcron-bridge"), keys.publicKey(),
        "investor-site", NOW, random);
    PairingCode read = PairingCode.parse(" " + code.text().substring(0, 20) + "\n" + code.text().substring(20));
    assertThat(read).isEqualTo(code);
    assertThat(read.fingerprint()).isEqualTo(Fingerprint.of(keys.publicKey()));
    assertThat(read.expires()).isEqualTo(NOW.plusSeconds(600));
    assertThat(read.isExpired(NOW.plusSeconds(600))).isFalse();
    assertThat(read.isExpired(NOW.plusSeconds(601))).isTrue();
    assertThat(read.tokenMatches(code.token())).isTrue();
    assertThat(read.tokenMatches(code.token() + "x")).isFalse();
  }

  @Test
  void aCodeWithoutAddressIsForAMakerThatConnects() {
    SecureRandom random = new SecureRandom();
    PairingCode code = PairingCode.make(null, X25519KeyPair.generate(random).publicKey(), "modcron", NOW, random);
    assertThat(PairingCode.parse(code.text()).address()).isNull();
  }

  @Test
  void wrongTextIsRefusedInWords() {
    assertThatThrownBy(() -> PairingCode.parse("hello")).hasMessageContaining("not a Modcron Bridge pairing code");
    assertThatThrownBy(() -> PairingCode.parse("mcb1:!!!")).hasMessageContaining("damaged");
    assertThatThrownBy(() -> PairingCode.parse("mcb1:eyJ2IjoyfQ")).hasMessageContaining("version 2");
  }
}
