package com.modcron.bridge.internal;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.PairingCode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

class PairingFileTest {
  private static final Hello NAMELESS =
      new Hello(1, Kind.SERVER, "side-1", null, "modcron/1", 1L << 20, 1L << 20, null);

  @TempDir Path dir;

  private PairingFile open(Path file) {
    return PairingFile.open(file, "investor-site", Clock.systemUTC(), new SecureRandom());
  }

  @Test
  void aSideWhoseHelloHasNoNameIsSavedWithoutOneAndReadBackWithNone() throws Exception {
    Path file = dir.resolve("pairing.json");
    PairingFile pairing = open(file);

    byte[] makersKey = X25519KeyPair.generate(new SecureRandom()).publicKey();
    pairing.paste(PairingCode.make(null, makersKey, "modcron-1", Instant.now(), new SecureRandom()));

    pairing.paired(makersKey, NAMELESS);

    assertThat(pairing.otherName()).isNull();
    JsonNode json = FrameCodec.mapper().readTree(Files.readString(file));
    assertThat(json.has("pinned")).isTrue();
    assertThat(json.has("otherName")).isFalse();
    PairingFile again = open(file);
    assertThat(again.isPaired()).isTrue();
    assertThat(again.otherName()).isNull();
  }

  @Test
  void aFileWithNullForItsOptionalWordsReadsThemAsNone() throws Exception {
    Path file = dir.resolve("pairing.json");
    open(file);
    // as earlier versions wrote it for a side whose hello had no name: on Jackson 3.0.0 a JSON null read as text is ""
    ObjectNode json = (ObjectNode) FrameCodec.mapper().readTree(Files.readString(file));
    json.put("pinned", Base64.getEncoder().encodeToString(new byte[32]));
    json.putNull("otherName");
    json.putNull("lastPastedToken");
    Files.writeString(file, FrameCodec.mapper().writeValueAsString(json));

    PairingFile again = open(file);

    assertThat(again.isPaired()).isTrue();
    assertThat(again.otherName()).isNull();
  }
}
