package com.modcron.bridge.protocol;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Reading a JSON frame's kind and id without building it, and the bytes a frame is read from. */
class PeekTest {
  private static final UUID ID = UUID.fromString("0189c6e2-5d1f-7a3b-9c4d-5e6f708192a3");

  private static byte[] utf8(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  /** A message whose payload is about this many bytes of tiny records, its id last. */
  private static byte[] tinyRecords(int bytes) {
    byte[] record = utf8("{\"i\":1,\"v\":\"ab\"},");
    ByteArrayOutputStream out = new ByteArrayOutputStream(bytes + 200);
    out.writeBytes(utf8("{\"t\":\"msg\",\"to\":\"signup\",\"payload\":["));
    while (out.size() < bytes - record.length - 100) {
      out.writeBytes(record);
    }
    out.writeBytes(utf8("{\"i\":1,\"v\":\"ab\"}],\"tags\":{\"id\":\"not-the-id\"},\"id\":\"" + ID + "\"}"));
    return out.toByteArray();
  }

  @Test
  void peekFindsTheKindAndIdOf16MbOfTinyRecordsAndAllocatesUnder1Mb() {
    byte[] json = tinyRecords(16 << 20);
    com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
    // once to load its classes, so the count below is the scan's own
    FrameCodec.peek(tinyRecords(1 << 10));
    long before = threads.getCurrentThreadAllocatedBytes();
    FrameCodec.Peek peek = FrameCodec.peek(json);
    long allocated = threads.getCurrentThreadAllocatedBytes() - before;
    assertThat(peek).isEqualTo(new FrameCodec.Peek("msg", ID));
    assertThat(peek.isMessage()).isTrue();
    assertThat(allocated).as("bytes allocated by peek on %,d bytes of JSON", json.length).isLessThan(1L << 20);
  }

  @Test
  void peekReadsTheKindAndIdInAnyOrderAndNothingElse() {
    assertThat(FrameCodec.peek(utf8("{\"id\":\"" + ID + "\",\"payload\":{\"t\":\"hello\"},\"t\":\"answer\"}")))
        .isEqualTo(new FrameCodec.Peek("answer", ID));
    assertThat(FrameCodec.peek(utf8("{\"t\":\"withdraw\",\"id\":\"not a uuid\"}")))
        .isEqualTo(new FrameCodec.Peek("withdraw", null));
    assertThat(FrameCodec.peek(utf8("{\"t\":\"hello\",\"id\":\"app-1\"}")).isMessage()).isFalse();
    assertThat(FrameCodec.peek(utf8("{}"))).isEqualTo(new FrameCodec.Peek(null, null));
    assertThatThrownBy(() -> FrameCodec.peek(utf8("[1,2]"))).isInstanceOf(ProtocolViolation.class)
        .hasMessage("a frame that is not a JSON object");
    assertThatThrownBy(() -> FrameCodec.peek(utf8("{\"t\":"))).isInstanceOf(ProtocolViolation.class)
        .hasMessageStartingWith("a frame that does not read");
  }

  /**
   * Where a key comes twice, peek takes what the parse takes, so the two never name different frames or ids for the
   * same bytes. A second {@code "id"} is read as the last one (Jackson 3.3) or not read at all (Jackson 3.0.0): never
   * as the first.
   */
  @Test
  void peekAndTheParseAgreeOnAKeyThatComesTwice() {
    UUID other = UUID.fromString("0189c6e2-5d1f-7a3b-9c4d-5e6f708192a4");
    byte[] twoIds = utf8("{\"t\":\"withdraw\",\"id\":\"" + ID + "\",\"id\":\"" + other + "\"}");
    assertThat(FrameCodec.peek(twoIds)).isEqualTo(new FrameCodec.Peek("withdraw", other));
    try {
      assertThat(FrameCodec.parse(twoIds)).isEqualTo(new Frame.Withdraw(other));
    } catch (ProtocolViolation e) {
      assertThat(e).hasMessageStartingWith("a frame that does not read");
    }
    byte[] twoKinds = utf8("{\"t\":\"withdraw\",\"t\":\"ack\",\"id\":\"" + ID + "\",\"result\":\"taken\"}");
    assertThat(FrameCodec.parse(twoKinds)).isEqualTo(new Frame.Withdraw(ID));
    assertThat(FrameCodec.peek(twoKinds)).isEqualTo(new FrameCodec.Peek("withdraw", ID));
    byte[] laterIdNotAUuid = utf8("{\"t\":\"msg\",\"id\":\"" + ID + "\",\"id\":7}");
    assertThat(FrameCodec.peek(laterIdNotAUuid)).isEqualTo(new FrameCodec.Peek("msg", null));
  }

  /**
   * What a side looks at before a frame is read is exactly what it is read from: leading characters the reader takes
   * (white space, a byte order mark) are in both, so a side that counts the bytes counts all of them.
   */
  @Test
  void aFrameIsReadFromExactlyTheBytesItsSideLookedAt() {
    String frame = "{\"t\":\"withdraw\",\"id\":\"" + ID + "\"}";
    byte[] bom = {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF};
    byte[] leading = utf8(" \t\r\n ");
    byte[] body = utf8(frame);
    byte[] json = new byte[bom.length + leading.length + body.length];
    System.arraycopy(bom, 0, json, 0, bom.length);
    System.arraycopy(leading, 0, json, bom.length, leading.length);
    System.arraycopy(body, 0, json, bom.length + leading.length, body.length);
    byte[] plaintext = new byte[json.length + 1];
    plaintext[0] = FrameCodec.JSON;
    System.arraycopy(json, 0, plaintext, 1, json.length);

    FrameCodec.Reader reader = new FrameCodec.Reader(FrameCodec.MAX_JSON_BYTES);
    Object unread = reader.readUnparsed(plaintext);
    assertThat(unread).isInstanceOf(byte[].class).isEqualTo(json);
    assertThat(reader.lastJsonBytes()).isEqualTo(json.length);
    assertThat(FrameCodec.parse((byte[]) unread)).isEqualTo(new Frame.Withdraw(ID));
    assertThat(FrameCodec.peek((byte[]) unread)).isEqualTo(new FrameCodec.Peek("withdraw", ID));
    assertThat(new FrameCodec.Reader(FrameCodec.MAX_JSON_BYTES).read(plaintext)).isEqualTo(new Frame.Withdraw(ID));
  }

  @Test
  void aFrameInPartsIsHandedOnJoinedAsItWasWritten() {
    Frame.Withdraw withdraw = new Frame.Withdraw(ID);
    byte[] whole = utf8("{\"t\":\"withdraw\",\"id\":\"" + ID + "\"}");
    FrameCodec.Reader reader = new FrameCodec.Reader(FrameCodec.MAX_JSON_BYTES);
    int cut = 10;
    byte[] first = new byte[cut + 1];
    first[0] = FrameCodec.JSON_PART;
    System.arraycopy(whole, 0, first, 1, cut);
    byte[] last = new byte[whole.length - cut + 1];
    last[0] = FrameCodec.JSON;
    System.arraycopy(whole, cut, last, 1, whole.length - cut);
    assertThat(reader.readUnparsed(first)).isNull();
    assertThat(reader.readUnparsed(last)).isEqualTo(whole);
    assertThat(FrameCodec.parse(whole)).isEqualTo(withdraw);
    // the reader is ready for the next frame
    assertThat(reader.read(FrameCodec.encode(withdraw).parts().getFirst())).isEqualTo(withdraw);
  }
}
