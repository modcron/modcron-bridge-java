package com.modcron.bridge.protocol.noise;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class NoiseVectorsTest {
  private static final HexFormat HEX = HexFormat.of();

  static Stream<JsonNode> vectors() throws IOException {
    List<JsonNode> all = new ArrayList<>();
    for (String file : List.of("xx-cacophony.json", "xx-snow.json")) {
      try (InputStream in = NoiseVectorsTest.class.getResourceAsStream("/noise/" + file)) {
        JsonNode root = JsonMapper.builder().build().readTree(in);
        root.get("vectors").forEach(all::add);
      }
    }
    assertThat(all).hasSize(2);
    return all.stream();
  }

  @ParameterizedTest
  @MethodSource("vectors")
  void matchesThePublishedVector(JsonNode vector) {
    assertThat(vector.get("protocol_name").asString()).isEqualTo(NoiseHandshake.PROTOCOL_NAME);
    NoiseHandshake initiator = NoiseHandshake.withEphemeral(true, bytes(vector, "init_prologue"),
        keys(vector, "init_static"), keys(vector, "init_ephemeral"));
    NoiseHandshake responder = NoiseHandshake.withEphemeral(false, bytes(vector, "resp_prologue"),
        keys(vector, "resp_static"), keys(vector, "resp_ephemeral"));

    JsonNode messages = vector.get("messages");
    NoiseTransport initiatorTransport = null;
    NoiseTransport responderTransport = null;
    for (int i = 0; i < messages.size(); i++) {
      byte[] payload = HEX.parseHex(messages.get(i).get("payload").asString());
      byte[] expected = HEX.parseHex(messages.get(i).get("ciphertext").asString());
      boolean fromInitiator = i % 2 == 0;
      if (i < 3) {
        NoiseHandshake writer = fromInitiator ? initiator : responder;
        NoiseHandshake reader = fromInitiator ? responder : initiator;
        byte[] sent = writer.writeMessage(payload);
        assertThat(HEX.formatHex(sent)).as("handshake message %d", i).isEqualTo(HEX.formatHex(expected));
        assertThat(reader.readMessage(sent)).isEqualTo(payload);
        if (i == 2) {
          assertThat(initiator.isComplete()).isTrue();
          assertThat(responder.isComplete()).isTrue();
          if (vector.has("handshake_hash")) {
            assertThat(HEX.formatHex(initiator.handshakeHash())).isEqualTo(vector.get("handshake_hash").asString());
          }
          assertThat(initiator.handshakeHash()).isEqualTo(responder.handshakeHash());
          assertThat(initiator.remoteStaticKey()).isEqualTo(keys(vector, "resp_static").publicKey());
          assertThat(responder.remoteStaticKey()).isEqualTo(keys(vector, "init_static").publicKey());
          initiatorTransport = initiator.split();
          responderTransport = responder.split();
        }
      } else {
        NoiseTransport writer = fromInitiator ? initiatorTransport : responderTransport;
        NoiseTransport reader = fromInitiator ? responderTransport : initiatorTransport;
        byte[] sent = writer.encrypt(payload);
        assertThat(HEX.formatHex(sent)).as("transport message %d", i).isEqualTo(HEX.formatHex(expected));
        assertThat(reader.decrypt(sent)).isEqualTo(payload);
      }
    }
  }

  @Test
  void aChangedTransportMessageIsRefused() {
    SecureRandom random = new SecureRandom();
    byte[] prologue = "modcron-bridge".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    NoiseHandshake initiator = NoiseHandshake.initiator(prologue, X25519KeyPair.generate(random), random);
    NoiseHandshake responder = NoiseHandshake.responder(prologue, X25519KeyPair.generate(random), random);
    responder.readMessage(initiator.writeMessage(new byte[0]));
    initiator.readMessage(responder.writeMessage(new byte[0]));
    responder.readMessage(initiator.writeMessage(new byte[0]));
    NoiseTransport a = initiator.split();
    NoiseTransport b = responder.split();
    byte[] sent = a.encrypt(new byte[] {1, 2, 3});
    sent[0] ^= 1;
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> b.decrypt(sent))
        .isInstanceOf(com.modcron.bridge.protocol.ProtocolViolation.class);
  }

  private static byte[] bytes(JsonNode vector, String field) {
    return HEX.parseHex(vector.get(field).asString());
  }

  private static X25519KeyPair keys(JsonNode vector, String field) {
    return X25519KeyPair.fromPrivateKey(bytes(vector, field));
  }
}
