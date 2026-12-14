package com.modcron.bridge.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.FrameCodec;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OutboxTest {
  private static final Instant NOW = Instant.parse("2026-12-10T23:00:00Z");

  @TempDir Path dir;

  static Frame.Msg event(String to, int n) {
    return new Frame.Msg(UUID.randomUUID(), to, false, null,
        FrameCodec.mapper().createObjectNode().put("n", n).put("text", "x".repeat(100)), null, null, "t" + n, null,
        null);
  }

  @Test
  void whatWasPutInReadsBackAfterAReopenInOrderLessWhatIsDone() throws Exception {
    List<Frame.Msg> sent;
    try (Outbox outbox = Outbox.open(dir, 1000, 1 << 20, 1 << 20)) {
      sent = java.util.stream.IntStream.range(0, 10).mapToObj(i -> event(i % 2 == 0 ? "a" : "b", i)).toList();
      for (Frame.Msg msg : sent) {
        outbox.append(msg, List.of(), NOW);
      }
      outbox.markSent(sent.get(0).id(), NOW.plusSeconds(1));
      outbox.markDone(sent.get(1).id(), "taken");
      assertThat(outbox.read(sent.get(2).id())).isEqualTo(sent.get(2));
    }
    try (Outbox outbox = Outbox.open(dir, 1000, 1 << 20, 1 << 20)) {
      assertThat(outbox.waiting()).extracting(Outbox.Entry::id)
          .containsExactlyElementsOf(sent.stream().map(Frame.Msg::id).filter(id -> !id.equals(sent.get(1).id()))
              .toList());
      assertThat(outbox.firstSent(sent.get(0).id())).isEqualTo(NOW.plusSeconds(1));
      assertThat(outbox.read(sent.get(9).id())).isEqualTo(sent.get(9));
      assertThat(outbox.waitingMessages()).isEqualTo(9);
    }
  }

  @Test
  void aTornTailIsCutOff() throws Exception {
    Frame.Msg first = event("a", 1);
    try (Outbox outbox = Outbox.open(dir, 1000, 1 << 20, 1 << 20)) {
      outbox.append(first, List.of(), NOW);
      outbox.append(event("a", 2), List.of(), NOW);
    }
    Path segment = dir.resolve("00000001.seg");
    try (FileChannel channel = FileChannel.open(segment, StandardOpenOption.WRITE)) {
      channel.truncate(channel.size() - 5);
    }
    try (Outbox outbox = Outbox.open(dir, 1000, 1 << 20, 1 << 20)) {
      assertThat(outbox.waiting()).extracting(Outbox.Entry::id).containsExactly(first.id());
      Frame.Msg third = event("a", 3);
      outbox.append(third, List.of(), NOW);
      assertThat(outbox.read(third.id())).isEqualTo(third);
    }
    try (Outbox outbox = Outbox.open(dir, 1000, 1 << 20, 1 << 20)) {
      assertThat(outbox.waiting()).hasSize(2);
    }
  }

  @Test
  void aFullOutboxRefusesEventsInWordsButTakesAnswers() throws Exception {
    try (Outbox outbox = Outbox.open(dir, 3, 1 << 20, 1 << 20)) {
      for (int i = 0; i < 3; i++) {
        outbox.append(event("a", i), List.of(), NOW);
      }
      assertThatThrownBy(() -> outbox.append(event("a", 3), List.of(), NOW))
          .isInstanceOf(Outbox.Full.class).hasMessage("outbox full: 3 messages waiting");
      outbox.append(new Frame.Answer(UUID.randomUUID(), UUID.randomUUID(), null, null, null, null), List.of(), NOW);
      assertThat(outbox.waiting()).hasSize(4);
    }
  }

  @Test
  void anOutboxFullByBytesSaysHowFullInMegabytes() throws Exception {
    try (Outbox outbox = Outbox.open(dir, 1000, 3 << 20, 1 << 20)) {
      outbox.append(large(), List.of(), NOW);
      assertThatThrownBy(() -> outbox.append(large(), List.of(), NOW))
          .isInstanceOf(Outbox.Full.class).hasMessage("outbox full: 1.5 MB waiting, 3 MB at most");
    }
  }

  private static Frame.Msg large() {
    return new Frame.Msg(UUID.randomUUID(), "a", false, null,
        FrameCodec.mapper().createObjectNode().put("text", "x".repeat(3 << 19)), null, null, null, null, null);
  }

  @Test
  void oldSegmentsAreDeletedOrCompactedAndOrderAndFirstSentSurvive() throws Exception {
    Frame.Msg stuck = event("nobody-takes-this", 0);
    try (Outbox outbox = Outbox.open(dir, 100_000, 1L << 30, 16 * 1024)) {
      outbox.append(stuck, List.of(), NOW);
      outbox.markSent(stuck.id(), NOW);
      for (int i = 1; i < 3000; i++) {
        Frame.Msg msg = event("a", i);
        outbox.append(msg, List.of(), NOW);
        outbox.markDone(msg.id(), "taken");
      }
      assertThat(outbox.segmentCount()).isLessThanOrEqualTo(4);
      Frame.Msg last = event("a", 9999);
      outbox.append(last, List.of(), NOW);
      assertThat(outbox.waiting()).extracting(Outbox.Entry::id).containsExactly(stuck.id(), last.id());
    }
    try (Outbox outbox = Outbox.open(dir, 100_000, 1L << 30, 16 * 1024)) {
      assertThat(outbox.waiting()).hasSize(2);
      assertThat(outbox.waiting().getFirst().id()).isEqualTo(stuck.id());
      assertThat(outbox.read(stuck.id())).isEqualTo(stuck);
      assertThat(outbox.firstSent(stuck.id())).isEqualTo(NOW);
    }
  }

  @Test
  void anInterruptedSenderDoesNotCloseTheOutboxForOthers() throws Exception {
    try (Outbox outbox = Outbox.open(dir, 1000, 1 << 20, 1 << 20)) {
      Frame.Msg first = event("a", 1);
      Thread sender = new Thread(() -> {
        Thread.currentThread().interrupt();
        try {
          outbox.append(first, List.of(), NOW);
          outbox.markDone(first.id(), "taken");
        } catch (Outbox.Full e) {
          throw new IllegalStateException(e);
        }
      });
      sender.start();
      sender.join();
      Frame.Msg second = event("a", 2);
      outbox.append(second, List.of(), NOW);
      assertThat(outbox.read(second.id())).isEqualTo(second);
      assertThat(outbox.waiting()).extracting(Outbox.Entry::id).containsExactly(second.id());
    }
  }

  @Test
  void attachmentsAreCopiedInWithTheirChecksumAndDeletedWhenDone() throws IOException, Outbox.Full {
    Path source = dir.resolve("source.bin");
    byte[] data = new byte[100_000];
    new Random(1).nextBytes(data);
    Files.write(source, data);
    Path outboxDir = dir.resolve("outbox");
    try (Outbox outbox = Outbox.open(outboxDir, 10, 1 << 20, 1 << 20)) {
      Frame.Msg msg = event("a", 1);
      Outbox.Entry entry = outbox.append(msg,
          List.of(new Outbox.AttachmentSource("data.bin", "application/octet-stream", source)), NOW);
      Frame.Msg header = (Frame.Msg) entry.header();
      assertThat(header.attachments()).hasSize(1);
      assertThat(header.attachments().getFirst().size()).isEqualTo(100_000);
      assertThat(header.attachments().getFirst().sha256()).hasSize(64);
      assertThat(entry.bytes()).isGreaterThan(100_000);
      assertThat(Files.readAllBytes(outbox.attachmentFile(msg.id(), 0))).isEqualTo(data);
      outbox.markDone(msg.id(), "taken");
      assertThat(outbox.attachmentFile(msg.id(), 0)).doesNotExist();
    }
  }
}
