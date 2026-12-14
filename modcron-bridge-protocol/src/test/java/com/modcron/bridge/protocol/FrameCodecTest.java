package com.modcron.bridge.protocol;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Frame.Ack;
import com.modcron.bridge.protocol.Frame.Bye;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.Frame.Msg;
import com.modcron.bridge.protocol.Frame.Result;
import java.lang.reflect.RecordComponent;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

class FrameCodecTest {
  private static final UUID ID = UUID.fromString("0189c6e2-5d1f-7a3b-9c4d-5e6f708192a3");

  @Test
  void aHelloIsWrittenAsTheProtocolSays() {
    Hello hello = new Hello(1, Kind.APP, "app-1", "investor-site", "modcron-bridge-java/0.1.0", 64L << 20, 4L << 20,
        null);
    byte[] plaintext = FrameCodec.encode(hello).parts().getFirst();
    assertThat(plaintext[0]).isEqualTo(FrameCodec.JSON);
    assertThat(new String(plaintext, 1, plaintext.length - 1, StandardCharsets.UTF_8)).isEqualTo(
        "{\"t\":\"hello\",\"protocol\":1,\"kind\":\"app\",\"id\":\"app-1\",\"name\":\"investor-site\","
            + "\"software\":\"modcron-bridge-java/0.1.0\",\"maxMessageBytes\":67108864,\"windowBytes\":4194304}");
    assertThat(new FrameCodec.Reader(1 << 20).read(plaintext)).isEqualTo(hello);
  }

  @Test
  void aByeSaysUnpairedOnlyWhenItUnpairs() {
    assertThat(json(new Bye("unpaired by modcron-1", true)))
        .isEqualTo("{\"t\":\"bye\",\"reason\":\"unpaired by modcron-1\",\"unpaired\":true}");
    assertThat(json(new Bye("the app is stopping"))).isEqualTo("{\"t\":\"bye\",\"reason\":\"the app is stopping\"}");
    FrameCodec.Reader reader = new FrameCodec.Reader(1000);
    assertThat(reader.read("J{\"t\":\"bye\",\"reason\":\"x\"}".getBytes(StandardCharsets.UTF_8)))
        .isEqualTo(new Bye("x", false));
    assertThat(reader.read("J{\"t\":\"bye\",\"reason\":\"x\",\"unpaired\":true}".getBytes(StandardCharsets.UTF_8)))
        .isEqualTo(new Bye("x", true));
  }

  /**
   * {@code unpaired} is a compatible addition: the released 0.1.0 protocol code, loaded on its own, reads such a
   * {@code bye} as the plain one it knows, with the same words.
   */
  @Test
  void aReleased010SideReadsAByeThatSaysUnpairedAsAPlainBye() throws Exception {
    Path jar = Path.of(System.getProperty("released.protocol.jar",
        "target/released/modcron-bridge-protocol-0.1.0.jar"));
    assertThat(jar).exists();
    byte[] plaintext = FrameCodec.encode(new Bye("unpaired by modcron-1: make a new pairing code to pair again", true))
        .parts().getFirst();
    try (Released released = new Released(jar.toUri().toURL(), FrameCodecTest.class.getClassLoader())) {
      Class<?> readerType = released.loadClass("com.modcron.bridge.protocol.FrameCodec$Reader");
      assertThat(readerType.getClassLoader()).isSameAs(released);
      Object reader = readerType.getConstructor(long.class).newInstance(1000L);
      Object read = readerType.getMethod("read", byte[].class).invoke(reader, (Object) plaintext);
      assertThat(read.getClass().getName()).isEqualTo("com.modcron.bridge.protocol.Frame$Bye");
      assertThat(read.getClass().getRecordComponents()).extracting(RecordComponent::getName)
          .containsExactly("reason");
      assertThat(read.getClass().getMethod("reason").invoke(read))
          .isEqualTo("unpaired by modcron-1: make a new pairing code to pair again");
    }
  }

  /** Loads the protocol's classes from a released jar only; everything else (Jackson, the JDK) as usual. */
  private static final class Released extends URLClassLoader {
    Released(URL jar, ClassLoader parent) {
      super(new URL[] {jar}, parent);
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      if (!name.startsWith("com.modcron.")) {
        return super.loadClass(name, resolve);
      }
      synchronized (getClassLoadingLock(name)) {
        Class<?> loaded = findLoadedClass(name);
        if (loaded == null) {
          loaded = findClass(name);
        }
        if (resolve) {
          resolveClass(loaded);
        }
        return loaded;
      }
    }
  }

  private static String json(Frame frame) {
    byte[] plaintext = FrameCodec.encode(frame).parts().getFirst();
    return new String(plaintext, 1, plaintext.length - 1, StandardCharsets.UTF_8);
  }

  @Test
  void anAckUsesTheWireNames() {
    byte[] plaintext = FrameCodec.encode(new Ack(ID, Result.UNKNOWN_NAME, "nothing takes 'x'")).parts().getFirst();
    String json = new String(plaintext, 1, plaintext.length - 1, StandardCharsets.UTF_8);
    assertThat(json).isEqualTo("{\"t\":\"ack\",\"id\":\"" + ID + "\",\"result\":\"unknown-name\","
        + "\"words\":\"nothing takes 'x'\"}");
  }

  @Test
  void aLongMessageTravelsInPartsAndReadsBack() {
    ObjectNode payload = FrameCodec.mapper().createObjectNode();
    payload.put("text", "x".repeat(200_000));
    Msg msg = new Msg(ID, "signup", false, null, payload, Map.of("a", "b"), 0, "trace-1",
        List.of(new Frame.Hop("app-1", "investor-site", Kind.APP, "event signup", Instant.parse("2026-12-10T23:00:00Z"))),
        List.of(new Frame.AttachmentInfo("cv.pdf", "application/pdf", 10, "ab")));
    FrameCodec.Encoded encoded = FrameCodec.encode(msg);
    assertThat(encoded.parts()).hasSize(4);
    assertThat(encoded.parts()).allSatisfy(p -> assertThat(p.length).isLessThanOrEqualTo(65_519));
    FrameCodec.Reader reader = new FrameCodec.Reader(1 << 20);
    for (int i = 0; i < 3; i++) {
      assertThat(encoded.parts().get(i)[0]).isEqualTo(FrameCodec.JSON_PART);
      assertThat(reader.read(encoded.parts().get(i))).isNull();
    }
    assertThat(reader.read(encoded.parts().get(3))).isEqualTo(msg);
  }

  @Test
  void aTooLongFrameIsAViolation() {
    ObjectNode payload = FrameCodec.mapper().createObjectNode();
    payload.put("text", "x".repeat(200_000));
    FrameCodec.Encoded encoded = FrameCodec.encode(new Msg(ID, "a", false, null, payload, null, 0, null, null, null));
    FrameCodec.Reader reader = new FrameCodec.Reader(100_000);
    reader.read(encoded.parts().get(0));
    assertThatThrownBy(() -> reader.read(encoded.parts().get(1))).isInstanceOf(ProtocolViolation.class);
  }

  @Test
  void aChunkReadsBack() {
    byte[] data = {1, 2, 3, 4};
    byte[] plaintext = FrameCodec.encode(new Chunk(ID, 2, 0xFFFF_0000L, ByteBuffer.wrap(data)));
    Chunk read = (Chunk) new FrameCodec.Reader(100).read(plaintext);
    assertThat(read.messageId()).isEqualTo(ID);
    assertThat(read.attachment()).isEqualTo(2);
    assertThat(read.offset()).isEqualTo(0xFFFF_0000L);
    byte[] got = new byte[read.data().remaining()];
    read.data().get(got);
    assertThat(got).isEqualTo(data);
  }

  @Test
  void unknownFieldsAreIgnoredAndUnknownFramesRefused() {
    FrameCodec.Reader reader = new FrameCodec.Reader(1000);
    byte[] withExtra = "J{\"t\":\"ping\",\"at\":\"2026-12-10T23:00:00Z\",\"new\":1}".getBytes(StandardCharsets.UTF_8);
    assertThat(reader.read(withExtra)).isEqualTo(new Frame.Ping(Instant.parse("2026-12-10T23:00:00Z")));
    byte[] unknown = "J{\"t\":\"dance\"}".getBytes(StandardCharsets.UTF_8);
    assertThatThrownBy(() -> reader.read(unknown)).isInstanceOf(ProtocolViolation.class);
  }

  @Test
  void priorityIsZeroToNineAndFiveWhenLeftOutAndATagWithoutAValueIsEmpty() {
    FrameCodec.Reader reader = new FrameCodec.Reader(1000);
    String base = "J{\"t\":\"msg\",\"id\":\"" + ID + "\",\"to\":\"signup\",\"call\":false,\"payload\":{}";
    Msg plain = (Msg) reader.read((base + ",\"tags\":{\"vip\":null,\"region\":\"eu\"}}")
        .getBytes(StandardCharsets.UTF_8));
    assertThat(plain.priority()).isEqualTo(Frame.DEFAULT_PRIORITY).isEqualTo(5);
    assertThat(plain.tags()).containsEntry("vip", "").containsEntry("region", "eu");
    Msg urgent = (Msg) reader.read((base + ",\"priority\":0}").getBytes(StandardCharsets.UTF_8));
    assertThat(urgent.priority()).isZero();
    // off the scale still reads (the receiving side refuses that message alone, in words)
    Msg offScale = (Msg) reader.read((base + ",\"priority\":10}").getBytes(StandardCharsets.UTF_8));
    assertThat(offScale.priority()).isEqualTo(10);
    assertThat(Frame.validPriority(offScale.priority())).isFalse();
    assertThat(Frame.validPriority(0)).isTrue();
    assertThat(Frame.validPriority(9)).isTrue();
  }

  @Test
  void theJsonPartIsAtMost16MibCountedAsReceived() {
    ObjectNode small = FrameCodec.mapper().createObjectNode().put("text", "x".repeat(100_000));
    FrameCodec.Encoded fits = FrameCodec.encode(new Msg(ID, "a", false, null, small, null, null, null, null, null));
    FrameCodec.Reader reader = new FrameCodec.Reader(FrameCodec.MAX_JSON_BYTES);
    Object read = null;
    for (byte[] part : fits.parts()) {
      read = reader.read(part);
    }
    assertThat(read).isInstanceOf(Msg.class);
    assertThat(reader.lastJsonBytes()).isEqualTo(fits.jsonBytes());

    ObjectNode big = FrameCodec.mapper().createObjectNode().put("text", "x".repeat(FrameCodec.MAX_JSON_BYTES));
    Msg overMsg = new Msg(ID, "a", false, null, big, null, null, null, null, null);
    FrameCodec.Encoded over = FrameCodec.encode(overMsg);
    assertThat(FrameCodec.jsonBytes(overMsg)).isEqualTo(over.jsonBytes());
    assertThatThrownBy(() -> FrameCodec.requireJsonWithinLimit(overMsg, "the event"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("the event is " + Sizes.exact(over.jsonBytes())
            + " of JSON (16 MB); the JSON part is at most 16 MB: put large data in an attachment");
    FrameCodec.Reader receiving = new FrameCodec.Reader(FrameCodec.MAX_JSON_BYTES);
    assertThatThrownBy(() -> {
      for (byte[] part : over.parts()) {
        receiving.read(part);
      }
    }).isInstanceOf(ProtocolViolation.class).hasMessage("JSON part over 16 MB");
  }
}
