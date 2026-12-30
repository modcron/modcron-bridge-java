package com.modcron.bridge;

import static com.modcron.bridge.BridgeTest.awaitTrue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.protocol.session.SessionListener;
import com.modcron.bridge.protocol.session.Timing;
import com.modcron.bridge.standin.MemoryWire;
import com.modcron.bridge.standin.StandInModcron;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/** The library's proofs besides the 100,000-message run: each behaviour the design promises, shown once. */
class ProofTest {
  private static final String USED_BY_APP = "This pairing code was already used or has expired (a code is valid for 10 minutes, "
      + "once): make a new one on 'test-app' and paste it again.";
  private static final String USED_BY_MODCRON = "This pairing code was already used or has expired (a code is valid for "
      + "10 minutes, once): make a new one on 'modcron-1' and paste it again.";

  @BridgeEvent(name = "signup", description = "A visitor signed up")
  record Signup(int seq, String email) {}

  @BridgeEvent(name = "document", description = "A document was uploaded")
  record Document(String title) {}

  record Check(int seq) {}

  record Text(String text) {}

  /** An answer whose getter throws, so it cannot be written as JSON. */
  record Unwritable(int seq) {
    @Override
    public int seq() {
      throw new IllegalStateException("this value cannot be read");
    }
  }

  /** A clock the test moves forward. */
  static final class TestClock extends Clock {
    private volatile Instant now = Instant.parse("2026-12-10T12:00:00Z");

    void advance(Duration duration) {
      now = now.plus(duration);
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneOffset getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(java.time.ZoneId zone) {
      return this;
    }
  }

  /** Stand-in flows: a slow call taker, a document taker, a signup taker that can be held. */
  public static final class Flows {
    final List<Integer> checksHandedOn = new CopyOnWriteArrayList<>();
    final List<JsonNode> signups = new CopyOnWriteArrayList<>();
    final List<String> documents = new CopyOnWriteArrayList<>();
    volatile CountDownLatch holdSignups = new CountDownLatch(0);
    volatile long signupMillis;
    final java.util.concurrent.atomic.AtomicInteger signupsStarted = new java.util.concurrent.atomic.AtomicInteger();

    @BridgeHandler(name = "slow-check", description = "Checks slowly")
    public Check slowCheck(Check check) throws InterruptedException {
      checksHandedOn.add(check.seq());
      Thread.sleep(check.seq() == 0 ? 2_000 : 0);
      return check;
    }

    @BridgeHandler(name = "signup", description = "Takes signups")
    public void signup(JsonNode payload) throws InterruptedException {
      signupsStarted.incrementAndGet();
      holdSignups.await();
      if (signupMillis > 0) {
        Thread.sleep(signupMillis);
      }
      signups.add(payload);
    }

    @BridgeHandler(name = "echo-file", description = "Answers with the file it was sent, and a receipt")
    public BridgeAnswer echoFile(Check check, BridgeContext context) throws Exception {
      ReceivedAttachment sent = context.attachments().getFirst();
      Path receipt = Files.createTempFile("receipt", ".txt");
      Files.writeString(receipt, "got " + sent.size() + " bytes for " + check.seq());
      return BridgeAnswer.of(check, new Attachment("back-" + sent.name(), sent.contentType(), sent.file()),
          new Attachment("receipt.txt", "text/plain", receipt));
    }

    @BridgeHandler(name = "document", description = "Takes documents")
    public void document(JsonNode payload, BridgeContext context) throws Exception {
      ReceivedAttachment attachment = context.attachments().getFirst();
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      try (InputStream in = new DigestInputStream(Files.newInputStream(attachment.file()), digest)) {
        in.transferTo(java.io.OutputStream.nullOutputStream());
      }
      documents.add(attachment.name() + " " + attachment.size() + " " + HexFormat.of().formatHex(digest.digest()));
    }
  }

  /** The app's slow handler, and one that answers with files. */
  public static final class AppHandlers {
    final List<Integer> handedOn = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "app-echo-file", description = "Answers with the file it was sent")
    public BridgeAnswer appEchoFile(Check check, BridgeContext context) {
      ReceivedAttachment sent = context.attachments().getFirst();
      return BridgeAnswer.of(new Check(check.seq() + 1), new Attachment("back.bin", sent.contentType(), sent.file()));
    }

    final java.util.concurrent.atomic.AtomicInteger badAnswers = new java.util.concurrent.atomic.AtomicInteger();

    @BridgeHandler(name = "app-bad-answer", description = "Answers with something that cannot be written")
    public Unwritable appBadAnswer(Check check) {
      badAnswers.incrementAndGet();
      return new Unwritable(check.seq());
    }

    final List<Integer> counted = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "app-count", description = "Counts what it is sent")
    public void appCount(Check check) {
      counted.add(check.seq());
    }

    final List<Integer> heldHandedOn = new CopyOnWriteArrayList<>();
    final CountDownLatch holdHeld = new CountDownLatch(1);

    @BridgeHandler(name = "app-held", description = "Takes what it is sent once the test lets it")
    public void appHeld(Check check) throws InterruptedException {
      heldHandedOn.add(check.seq());
      holdHeld.await();
    }

    final List<Integer> textLengths = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "app-text", description = "Takes long texts")
    public void appText(Text text) {
      textLengths.add(text.text().length());
    }

    @BridgeHandler(name = "app-text-echo", description = "Answers with the long text it was sent")
    public Text appTextEcho(Text text) {
      return text;
    }

    @BridgeHandler(name = "app-check", description = "Checks slowly")
    public Check appCheck(Check check) throws InterruptedException {
      handedOn.add(check.seq());
      Thread.sleep(check.seq() == 0 ? 2_000 : 0);
      return check;
    }
  }

  @TempDir Path dir;
  private Bridge app;
  private StandInModcron modcron;
  private MemoryWire wire;
  private final Flows flows = new Flows();
  private final AppHandlers appHandlers = new AppHandlers();
  private final TestClock clock = new TestClock();

  @AfterEach
  void stop() {
    flows.holdSignups.countDown();
    appHandlers.holdHeld.countDown();
    if (modcron != null) {
      modcron.close();
    }
    if (app != null) {
      app.close();
    }
  }

  private Bridge.Builder appBuilder() {
    return Bridge.builder().name("test-app").dataDir(dir.resolve("app")).events(Signup.class, Document.class)
        .handlers(appHandlers).clock(clock);
  }

  private StandInModcron standIn(StandInModcron.Settings settings) {
    wire = new MemoryWire(() -> app, 20);
    return new StandInModcron(settings, wire, flows);
  }

  private StandInModcron.Settings settings() {
    return StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")).clock(clock);
  }

  private void pairAndStart(StandInModcron.Settings settings) throws Exception {
    app = appBuilder().build();
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    modcron = standIn(settings);
    modcron.paste(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> app.status().isUp() && !app.status().otherSideTakes().isEmpty());
  }

  @Test
  void aCallWhoseTimeRunsOutBeforeItsAcknowledgementIsWithdrawnAndNeverHandedOn() throws Exception {
    pairAndStart(settings());
    Thread first = Thread.ofVirtual().start(() -> app.call("slow-check", new Check(0), Duration.ofSeconds(5),
        Check.class));
    awaitTrue(() -> flows.checksHandedOn.contains(0));
    BridgeTimedOut timedOut = (BridgeTimedOut) catchThrowable(() -> app.call("slow-check", new Check(1),
        Duration.ofMillis(300), Check.class));
    assertThat(timedOut.taken()).isFalse();
    assertThat(timedOut.getMessage()).isEqualTo("no answer within 300 milliseconds: withdrawn, never handed on");
    first.join();
    Thread.sleep(300);
    assertThat(flows.checksHandedOn).containsExactly(0);

    // and the other way: the stand-in calls the app
    var slow = modcron.call("app-check", new Check(0), Duration.ofSeconds(5));
    awaitTrue(() -> appHandlers.handedOn.contains(0));
    var late = modcron.call("app-check", new Check(1), Duration.ofMillis(300));
    assertThatThrownBy(() -> late.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
        .hasMessageContaining("withdrawn, never handed on");
    assertThat(slow.get(5, TimeUnit.SECONDS).payload().get("seq").asInt()).isZero();
    Thread.sleep(300);
    assertThat(appHandlers.handedOn).containsExactly(0);

    // a call made while the other side is away fails at once, in words
    modcron.close();
    modcron = null;
    awaitTrue(() -> !app.status().isUp());
    assertThatThrownBy(() -> app.call("slow-check", new Check(2), Duration.ofSeconds(1), Check.class))
        .isInstanceOf(BridgeOffline.class).hasMessageStartingWith("modcron-1 is offline");
  }

  @Test
  void callsAndAnswersCarryAttachmentsBothWays() throws Exception {
    pairAndStart(settings());
    Path file = dir.resolve("three.bin");
    byte[] data = new byte[3 << 20];
    new Random(3).nextBytes(data);
    Files.write(file, data);
    String sha = sha256(file);

    ReceivedAnswer<Check> answer = app.callForAnswer("echo-file", new Check(5), Duration.ofSeconds(20), Check.class,
        new Attachment("three.bin", "application/octet-stream", file));
    assertThat(answer.value()).isEqualTo(new Check(5));
    assertThat(answer.attachments()).extracting(ReceivedAttachment::name)
        .containsExactly("back-three.bin", "receipt.txt");
    assertThat(answer.attachments().get(0).size()).isEqualTo(3 << 20);
    assertThat(sha256(answer.attachments().get(0).file())).isEqualTo(sha).isEqualTo(answer.attachments().get(0)
        .sha256());
    assertThat(Files.readString(answer.attachments().get(1).file())).isEqualTo("got 3145728 bytes for 5");

    // a plain call keeps the value and says it did not keep the files
    Check plain = app.call("echo-file", new Check(6), Duration.ofSeconds(20), Check.class,
        new Attachment("three.bin", "application/octet-stream", file));
    assertThat(plain).isEqualTo(new Check(6));

    // the other way: Modcron calls the app with a file, the app answers with it
    var infos = List.of(new Frame.AttachmentInfo("three.bin", "application/octet-stream", data.length, sha));
    var answered = modcron.callWithFiles("app-echo-file", new Check(1), Duration.ofSeconds(20), infos, List.of(file))
        .get(20, TimeUnit.SECONDS);
    assertThat(answered.answer().payload().get("seq").asInt()).isEqualTo(2);
    assertThat(answered.answer().attachments()).extracting(Frame.AttachmentInfo::name).containsExactly("back.bin");
    assertThat(sha256(answered.files().getFirst())).isEqualTo(sha);
  }

  @Test
  @Timeout(value = 3, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void bothSidesBackedUpAtOnceKeepTheLinkUp() throws Exception {
    // a wire that holds only two messages each way, and liveness short enough that a stuck link would show
    StandInModcron.Settings settings = settings().timing(new Timing(Duration.ofMillis(500), Duration.ofSeconds(2)));
    app = appBuilder().timing(settings.timing()).build();
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    modcron = new StandInModcron(settings, new MemoryWire(() -> app, 20, 2), flows);
    modcron.paste(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> app.status().isUp() && !app.status().otherSideTakes().isEmpty());
    int each = 3_000;
    // attachments both ways at once too: a document from the app, a call with a file from Modcron
    Path file = dir.resolve("two.bin");
    byte[] data = new byte[2 << 20];
    new Random(2).nextBytes(data);
    Files.write(file, data);
    String sha = sha256(file);
    app.send(new Document("both-ways"), new Attachment("two.bin", "application/octet-stream", file));
    var echoed = modcron.callWithFiles("app-echo-file", new Check(1), Duration.ofSeconds(60),
        List.of(new Frame.AttachmentInfo("two.bin", "application/octet-stream", data.length, sha)), List.of(file));
    Thread fromModcron = Thread.ofPlatform().name("modcron-sends").start(() -> {
      for (int i = 0; i < each; i++) {
        modcron.send("app-count", new Check(i));
      }
    });
    // calls both ways at once: every answer that arrives is acknowledged by the side that reads it, which is what
    // backs both readers up when acknowledgements are written on the reading thread
    int callers = 4;
    int callsEach = 250;
    java.util.concurrent.atomic.AtomicInteger appAnswered = new java.util.concurrent.atomic.AtomicInteger();
    java.util.concurrent.atomic.AtomicInteger modcronAnswered = new java.util.concurrent.atomic.AtomicInteger();
    List<Thread> calling = new java.util.ArrayList<>();
    for (int c = 0; c < callers; c++) {
      calling.add(Thread.ofPlatform().daemon().name("app-calls-" + c).start(() -> {
        for (int i = 1; i <= callsEach; i++) {
          try {
            app.call("slow-check", new Check(i), Duration.ofSeconds(30), Check.class);
            appAnswered.incrementAndGet();
          } catch (BridgeException e) {
            // counted as not answered
          }
        }
      }));
      calling.add(Thread.ofPlatform().daemon().name("modcron-calls-" + c).start(() -> {
        for (int i = 1; i <= callsEach; i++) {
          try {
            modcron.call("app-check", new Check(i), Duration.ofSeconds(30)).get(40, TimeUnit.SECONDS);
            modcronAnswered.incrementAndGet();
          } catch (Exception e) {
            // counted as not answered
          }
        }
      }));
    }
    for (int i = 0; i < each; i++) {
      app.send(new Signup(i, "x"));
    }
    fromModcron.join();
    for (Thread thread : calling) {
      thread.join(TimeUnit.SECONDS.toMillis(90));
    }
    assertThat(appAnswered.get()).as("app's calls answered").isEqualTo(callers * callsEach);
    assertThat(modcronAnswered.get()).as("Modcron's calls answered").isEqualTo(callers * callsEach);
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (System.nanoTime() < end && (flows.signups.size() < each || appHandlers.counted.size() < each)) {
      Thread.sleep(20);
    }
    assertThat(flows.signups).hasSize(each);
    assertThat(appHandlers.counted).hasSize(each);
    assertThat(sha256(echoed.get(30, TimeUnit.SECONDS).files().getFirst())).isEqualTo(sha);
    awaitTrue(() -> flows.documents.size() == 1);
    // both readers kept reading: the link never had to be dropped for silence
    assertThat(modcron.closeReasons()).as("connections closed").isEmpty();
  }

  @Test
  void anAnswerThatCannotBeWrittenReachesTheCallerInWordsAndTheHandlerRunsOnce() throws Exception {
    pairAndStart(settings());
    var answer = modcron.call("app-bad-answer", new Check(1), Duration.ofSeconds(10));
    // in words, at once: not "timed out" ten seconds later
    assertThatThrownBy(() -> answer.get(3, TimeUnit.SECONDS)).hasMessageContaining("cannot be written");
    modcron.cut();
    modcron.awaitUp(Duration.ofSeconds(5));
    Thread.sleep(300);
    assertThat(appHandlers.badAnswers.get()).as("handler runs").isEqualTo(1);
    awaitTrue(() -> modcron.waiting() == 0);
  }

  @Test
  void aWithdrawOfACallNeverSeenIsAnsweredExpired() throws Exception {
    pairAndStart(settings());
    UUID never = UUID.randomUUID();
    modcron.withdraw(never);
    awaitTrue(() -> modcron.acksSeen().stream().anyMatch(a -> a.id().equals(never)));
    assertThat(modcron.acksSeen().stream().filter(a -> a.id().equals(never)).findFirst().orElseThrow().result())
        .isEqualTo(Frame.Result.EXPIRED);
  }

  @Test
  void aBadSha256OnTheFirstOfTwoAttachmentsRefusesThatMessageOnly() throws Exception {
    pairAndStart(settings());
    Path file = dir.resolve("one.bin");
    byte[] data = new byte[200_000];
    new Random(5).nextBytes(data);
    Files.write(file, data);
    String sha = sha256(file);
    var stale = new Frame.AttachmentInfo("one.bin", "application/octet-stream", data.length, "00".repeat(32));
    var good = new Frame.AttachmentInfo("two.bin", "application/octet-stream", data.length, sha);
    var refused = modcron.callWithFiles("app-echo-file", new Check(1), Duration.ofSeconds(10), List.of(stale, good),
        List.of(file, file));
    assertThatThrownBy(() -> refused.get(5, TimeUnit.SECONDS)).hasMessageContaining("does not match its sha256");
    // the connection stayed: the next call goes through on it
    var fine = modcron.callWithFiles("app-echo-file", new Check(2), Duration.ofSeconds(10), List.of(good),
        List.of(file)).get(10, TimeUnit.SECONDS);
    assertThat(fine.answer().payload().get("seq").asInt()).isEqualTo(3);
    assertThat(modcron.closeReasons()).noneMatch(r -> r.contains("out of order"));
  }

  @Test
  void aPriorityOffTheScaleRefusesThatMessageAloneInWords() throws Exception {
    pairAndStart(settings());
    UUID bad = modcron.send("app-count", new Check(1), 10);
    UUID good = modcron.send("app-count", new Check(2), 0);
    awaitTrue(() -> appHandlers.counted.contains(2));
    assertThat(appHandlers.counted).doesNotContain(1);
    awaitTrue(() -> modcron.closeReasons().stream().anyMatch(r -> r.contains(bad.toString())));
    assertThat(modcron.closeReasons()).anyMatch(r -> r.contains("priority 10 is outside 0–9"))
        .noneMatch(r -> r.contains("protocol broken")).noneMatch(r -> r.contains(good.toString()));
  }

  /** The outbox's copy disappears before its message is sent (a disk tidied by hand, say). */
  @Test
  void aMessageWhoseAttachmentIsGoneFailsAloneInWordsAndTheConnectionCarriesOn() throws Exception {
    failsAloneBeforeAnyOfItIsSent(Files::delete, "not sent: its attachment spoilt.bin is gone");
  }

  @Test
  void aMessageWhoseAttachmentIsCutShortBeforeItIsSentFailsAloneInWordsAndTheConnectionCarriesOn() throws Exception {
    failsAloneBeforeAnyOfItIsSent(ProofTest::cutShort,
        "not sent: its attachment spoilt.bin is shorter than when it was attached");
  }

  /** Something done to a file. */
  private interface Spoiling {
    void spoil(Path file) throws java.io.IOException;
  }

  /** Spoils the outbox's copy of an attachment while the other side is away, and looks at what is sent after that. */
  private void failsAloneBeforeAnyOfItIsSent(Spoiling spoiling, String words) throws Exception {
    pairAndStart(settings());
    List<String> givenUp = new CopyOnWriteArrayList<>();
    app.addListener(new BridgeListener() {
      @Override
      public void givenUp(UUID messageId, String name, String why) {
        givenUp.add(messageId + " " + name + ": " + why);
      }
    });
    modcron.close();
    awaitTrue(() -> !app.status().isUp());
    Path file = dir.resolve("doc.bin");
    Files.write(file, new byte[50_000]);
    UUID spoilt = app.send(new Document("spoilt"), new Attachment("spoilt.bin", "application/octet-stream", file));
    UUID fine = app.send(new Document("fine"), new Attachment("fine.bin", "application/octet-stream", file));
    spoiling.spoil(dir.resolve("app").resolve("outbox").resolve("att").resolve(spoilt + "-0"));
    modcron = standIn(settings());
    List<String> frames = new CopyOnWriteArrayList<>();
    modcron.refuseBeforeReading(json -> {
      frames.add(new String(json, java.nio.charset.StandardCharsets.UTF_8));
      return null;
    });
    modcron.start();
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(givenUp).containsExactly(spoilt + " document: " + words);
    assertThat(flows.documents).containsExactly("fine.bin 50000 " + sha256(file));
    assertThat(frames).anyMatch(f -> f.contains(fine.toString())).noneMatch(f -> f.contains(spoilt.toString()));
    assertThat(modcron.chunksOf(spoilt)).isZero();
    assertThat(app.status().counts().failed()).isEqualTo(1);
    assertThat(modcron.closeReasons()).isEmpty();
    assertThat(app.status().isUp()).isTrue();
  }

  /**
   * A message whose second attachment is gone fails with its first one opened already: none of these files stays open,
   * or an app would run out of them. Open files are read from {@code /proc}, so only where there is one.
   */
  @Test
  void filesOpenedForMessagesThatFailAreClosedAgain() throws Exception {
    org.assertj.core.api.Assumptions.assumeThat(Path.of("/proc/self/fd")).isDirectory();
    pairAndStart(settings());
    modcron.close();
    awaitTrue(() -> !app.status().isUp());
    Path kept = dir.resolve("app").resolve("outbox").resolve("att").toRealPath();
    Path file = dir.resolve("doc.bin");
    Files.write(file, new byte[1_000]);
    int messages = 50;
    for (int i = 0; i < messages; i++) {
      UUID id = app.send(new Document("spoilt"), new Attachment("one.bin", "application/octet-stream", file),
          new Attachment("two.bin", "application/octet-stream", file));
      Files.delete(kept.resolve(id + "-1"));
    }
    app.send(new Document("fine"), new Attachment("fine.bin", "application/octet-stream", file));
    modcron = standIn(settings());
    // looked at while the last message is being sent: its own file is open then, and must be the only one
    java.util.concurrent.atomic.AtomicInteger mostOpen = new java.util.concurrent.atomic.AtomicInteger();
    wire.holdAppMessagesUntil(() -> {
      mostOpen.accumulateAndGet(openFilesIn(kept), Math::max);
      return true;
    });
    modcron.start();
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(app.status().counts().failed()).isEqualTo(messages);
    assertThat(flows.documents).containsExactly("fine.bin 1000 " + sha256(file));
    assertThat(mostOpen.get()).as("files of the outbox open at once").isEqualTo(1);
  }

  /**
   * The files of a message are closed once it is sent: with many messages going out one after the other, only those of
   * the one being sent are open. Waiting for none to be open afterwards would not show it, as the garbage collector
   * closes forgotten files in the end.
   */
  @Test
  void filesOpenedForMessagesThatAreSentAreClosedAgain() throws Exception {
    org.assertj.core.api.Assumptions.assumeThat(Path.of("/proc/self/fd")).isDirectory();
    pairAndStart(settings());
    modcron.close();
    awaitTrue(() -> !app.status().isUp());
    Path kept = dir.resolve("app").resolve("outbox").resolve("att").toRealPath();
    Path file = dir.resolve("doc.bin");
    Files.write(file, new byte[1_000]);
    int messages = 50;
    for (int i = 0; i < messages; i++) {
      app.send(new Document("sent"), new Attachment("one.bin", "application/octet-stream", file),
          new Attachment("two.bin", "application/octet-stream", file));
    }
    modcron = standIn(settings());
    java.util.concurrent.atomic.AtomicInteger mostOpen = new java.util.concurrent.atomic.AtomicInteger();
    wire.holdAppMessagesUntil(() -> {
      mostOpen.accumulateAndGet(openFilesIn(kept), Math::max);
      return true;
    });
    modcron.start();
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(app.status().counts().failed()).isZero();
    assertThat(flows.documents).hasSize(messages);
    assertThat(mostOpen.get()).as("files of the outbox open at once").isEqualTo(2);
  }

  /** {@return how many files of a folder this process has open, deleted ones included} */
  private static int openFilesIn(Path folder) {
    int open = 0;
    for (Path descriptor : filesIn(Path.of("/proc/self/fd"))) {
      try {
        if (Files.readSymbolicLink(descriptor).toString().startsWith(folder + "/")) {
          open++;
        }
      } catch (java.io.IOException e) {
        // closed since it was listed
      }
    }
    return open;
  }

  private static void cutShort(Path file) throws java.io.IOException {
    try (var channel = java.nio.channels.FileChannel.open(file, java.nio.file.StandardOpenOption.WRITE)) {
      channel.truncate(100);
    }
  }

  /**
   * A caller may delete its files once its call has timed out, though the app is still sending it: every chunk goes, so
   * the other side is left with nothing half received, the connection stays, and the next message arrives once.
   */
  @Test
  void filesDeletedOnceTheirCallHasTimedOutLeaveTheConnectionUp() throws Exception {
    pairAndStart(settings());
    Path one = dir.resolve("one.bin");
    Path two = dir.resolve("two.bin");
    Files.write(one, new byte[300_000]);
    Files.write(two, new byte[300_000]);
    // the call's frame goes, and its send completes only once the caller has deleted the files
    wire.holdAppMessagesUntil(() -> !Files.exists(one) && !Files.exists(two));
    assertThatThrownBy(() -> app.call("document", new Document("late"), Duration.ofMillis(300), Void.class,
        new Attachment("one.bin", "application/octet-stream", one),
        new Attachment("two.bin", "application/octet-stream", two))).isInstanceOf(BridgeTimedOut.class);
    Files.delete(one);
    Files.delete(two);
    Path file = dir.resolve("doc.bin");
    Files.write(file, new byte[50_000]);
    app.send(new Document("fine"), new Attachment("fine.bin", "application/octet-stream", file));
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(flows.documents).containsExactly("fine.bin 50000 " + sha256(file));
    assertThat(modcron.closeReasons()).isEmpty();
    Path incoming = dir.resolve("modcron").resolve("incoming");
    awaitTrue(() -> filesIn(incoming).isEmpty());
  }

  /** A call withdrawn while it waits behind a message in its handler's hand leaves no file on the side that had it. */
  @Test
  void theFilesOfACallWithdrawnWhileItWaitsItsTurnAreDeleted() throws Exception {
    pairAndStart(settings());
    flows.holdSignups = new CountDownLatch(1);
    app.send(new Signup(0, "a@example.com"));
    awaitTrue(() -> flows.signupsStarted.get() == 1);
    Path file = dir.resolve("call.bin");
    Files.write(file, new byte[1_000]);
    // these words come only from the other side's answer to the withdrawal, given while the handler is still held
    assertThatThrownBy(() -> app.call("signup", new Signup(1, "b@example.com"), Duration.ofSeconds(1), Void.class,
        new Attachment("call.bin", "application/octet-stream", file))).isInstanceOf(BridgeTimedOut.class)
        .hasMessage("no answer within 1 second: withdrawn, never handed on");
    assertThat(filesIn(dir.resolve("modcron").resolve("incoming"))).isEmpty();
    assertThat(flows.signupsStarted.get()).isEqualTo(1);
    assertThat(modcron.closeReasons()).isEmpty();
  }

  /**
   * Modcron withdraws a call that waits its turn in the app: the app keeps no file of it, and once the handler is free
   * the call is not handed on, nor answered a second time.
   */
  @Test
  void aCallWithdrawnWhileItWaitsItsTurnIsAnsweredOnceAndNeverHandedOn() throws Exception {
    pairAndStart(settings());
    modcron.send("app-held", new Check(0));
    awaitTrue(() -> appHandlers.heldHandedOn.contains(0));
    Path file = dir.resolve("call.bin");
    Files.write(file, new byte[1_000]);
    var infos = List.of(new Frame.AttachmentInfo("call.bin", "application/octet-stream", 1_000, sha256(file)));
    var call = modcron.callWithFiles("app-held", new Check(1), Duration.ofSeconds(1), infos, List.of(file));
    assertThatThrownBy(() -> call.get(10, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
        .hasMessageContaining("withdrawn, never handed on");
    assertThat(filesIn(dir.resolve("app").resolve("incoming"))).isEmpty();
    // sent after the call to the same name: once this one is acknowledged, the call's turn has passed
    UUID later = modcron.send("app-held", new Check(2));
    appHandlers.holdHeld.countDown();
    awaitTrue(() -> modcron.acksSeen().stream().anyMatch(ack -> ack.id().equals(later)));
    assertThat(appHandlers.heldHandedOn).containsExactly(0, 2);
    assertThat(modcron.acksSeen()).filteredOn(ack -> ack.result() == Frame.Result.EXPIRED).hasSize(1);
    assertThat(modcron.closeReasons()).isEmpty();
  }

  /** The outbox's copy of an attachment, deleted once its message's frame was sent, still arrives whole. */
  @Test
  void anAttachmentDeletedAfterItsMessageWasSentStillArrivesWhole() throws Exception {
    pairAndStart(settings());
    Path kept = dir.resolve("app").resolve("outbox").resolve("att");
    java.util.concurrent.atomic.AtomicInteger deleted = new java.util.concurrent.atomic.AtomicInteger();
    // the frame's send completes only once the outbox's copy is gone
    wire.holdAppMessagesUntil(() -> {
      for (Path copy : filesIn(kept)) {
        try {
          Files.delete(copy);
        } catch (java.io.IOException e) {
          throw new java.io.UncheckedIOException(e);
        }
        deleted.incrementAndGet();
      }
      return true;
    });
    Path file = dir.resolve("doc.bin");
    Files.write(file, new byte[50_000]);
    app.send(new Document("deleted"), new Attachment("deleted.bin", "application/octet-stream", file));
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(deleted.get()).isEqualTo(1);
    assertThat(flows.documents).containsExactly("deleted.bin 50000 " + sha256(file));
    assertThat(app.status().counts().failed()).isZero();
    assertThat(modcron.closeReasons()).isEmpty();
  }

  /**
   * An attachment that can no longer be read whole once its message's frame was sent: the message is given up and the
   * connection ends, both in words that name the attachment, as the other side waits for the chunks; the next message
   * arrives.
   */
  @Test
  void anAttachmentCutShortAfterItsMessageWasSentEndsTheConnectionInWordsThatNameIt() throws Exception {
    pairAndStart(settings());
    List<String> givenUp = new CopyOnWriteArrayList<>();
    app.addListener(new BridgeListener() {
      @Override
      public void givenUp(UUID messageId, String name, String words) {
        givenUp.add(messageId + " " + name + ": " + words);
      }
    });
    Path kept = dir.resolve("app").resolve("outbox").resolve("att");
    java.util.concurrent.atomic.AtomicBoolean cut = new java.util.concurrent.atomic.AtomicBoolean();
    // the frame's send completes only once the outbox's copy is cut short
    wire.holdAppMessagesUntil(() -> {
      if (!cut.getAndSet(true)) {
        for (Path copy : filesIn(kept)) {
          try {
            cutShort(copy);
          } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        }
      }
      return true;
    });
    Path file = dir.resolve("doc.bin");
    Files.write(file, new byte[50_000]);
    UUID shorter = app.send(new Document("cut"), new Attachment("cut.bin", "application/octet-stream", file));
    awaitTrue(() -> !givenUp.isEmpty());
    String why = "cannot read the attachment cut.bin of " + shorter + ": the file is shorter than when it was attached";
    assertThat(givenUp).containsExactly(shorter + " document: this side failed while sending it: " + why);
    awaitTrue(() -> !modcron.closeReasons().isEmpty());
    assertThat(modcron.closeReasons()).containsExactly("this side failed while sending: " + why);
    app.send(new Document("fine"), new Attachment("fine.bin", "application/octet-stream", file));
    awaitTrue(() -> flows.documents.stream().anyMatch(d -> d.startsWith("fine.bin")));
    assertThat(flows.documents).noneMatch(d -> d.startsWith("cut.bin"));
    assertThat(app.status().counts().failed()).isEqualTo(1);
  }

  private static List<Path> filesIn(Path folder) {
    try (java.util.stream.Stream<Path> files = Files.list(folder)) {
      return files.toList();
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  @Test
  void anAttachmentOf4GibOrMoreIsRefusedInWordsBeforeItIsSent() throws Exception {
    app = appBuilder().build();
    Path huge = dir.resolve("huge.bin");
    try (java.io.RandomAccessFile file = new java.io.RandomAccessFile(huge.toFile(), "rw")) {
      file.setLength(Frame.AttachmentInfo.MAX_SIZE + 1); // sparse: no 4 GB written
    }
    try {
      assertThatThrownBy(() -> app.send(new Document("huge"), new Attachment("huge.bin", "application/octet-stream",
          huge))).isInstanceOf(IllegalArgumentException.class)
          .hasMessage("the attachment huge.bin is 4,294,967,296 bytes; an attachment is at most 4 GB less one byte "
          + "(4,294,967,295 bytes)");
      assertThatThrownBy(() -> app.call("echo-file", new Check(1), Duration.ofSeconds(1), Check.class,
          new Attachment("huge.bin", "application/octet-stream", huge)))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("an attachment is at most 4 GB less one byte "
          + "(4,294,967,295 bytes)");
      assertThat(app.status().counts().waiting()).isZero();
    } finally {
      Files.delete(huge);
    }
  }

  @Test
  void aCallLargerThanTheOtherSideTakesIsRefusedInWordsWithItsSizeInMegabytes() throws Exception {
    pairAndStart(settings().maxMessage(1L << 20));
    Path file = dir.resolve("big.bin");
    Files.write(file, new byte[2 << 20]);
    assertThatThrownBy(() -> app.call("echo-file", new Check(1), Duration.ofSeconds(5), Check.class,
        new Attachment("big.bin", "application/octet-stream", file)))
        .isInstanceOf(BridgeRefused.class)
        .hasMessageMatching("too large: 2,09\\d,\\d{3} bytes \\(2.0 MB\\); modcron-1 takes at most 1 MB");
  }

  @Test
  void anEventWhoseJsonIsOver16MibIsRefusedInWordsBeforeItIsSent() throws Exception {
    app = appBuilder().build();
    String huge = "x".repeat(16 << 20);
    assertThatThrownBy(() -> app.send(new Signup(1, huge))).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("the JSON part is at most 16 MB");
    assertThat(app.status().counts().waiting()).isZero();
  }

  private static String sha256(Path file) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
  }

  @Test
  void a16MibAttachmentCrossesWhole() throws Exception {
    pairAndStart(settings());
    Path file = dir.resolve("big.bin");
    byte[] data = new byte[16 << 20];
    new Random(16).nextBytes(data);
    Files.write(file, data);
    String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    app.send(new Document("big"), new Attachment("big.bin", "application/octet-stream", file));
    awaitTrue(() -> flows.documents.size() == 1);
    assertThat(flows.documents).containsExactly("big.bin " + (16 << 20) + " " + sha);
    awaitTrue(() -> app.status().counts().waiting() == 0);
  }

  @Test
  void aSlowReceiverHoldsTheSenderBackWithinTheWindow() throws Exception {
    long window = 64 * 1024;
    pairAndStart(settings().window(window));
    flows.signupMillis = 2;
    String padding = "x".repeat(900);
    for (int i = 0; i < 1000; i++) {
      app.send(new Signup(i, padding));
    }
    // the handler alone needs 2 s for them, and a loaded build machine several times that: the ceiling only ends a hang
    awaitTrue(() -> flows.signups.size() == 1000, () -> flows.signups.size() + " of 1000 arrived",
        Duration.ofSeconds(60));
    assertThat(app.highestInFlightBytes()).isGreaterThan(window / 2).isLessThanOrEqualTo(window);
    for (int i = 0; i < 1000; i++) {
      assertThat(flows.signups.get(i).get("seq").asInt()).isEqualTo(i);
    }
  }

  @Test
  void theOutboxKeepsEventsThroughADayOfflineAndRefusesWhenFullInWords() throws Exception {
    pairAndStart(settings());
    modcron.close();
    awaitTrue(() -> !app.status().isUp());
    app.close();
    app = appBuilder().outboxLimits(5_000, 100L << 20).build();
    Instant wentAway = clock.instant();
    for (int i = 0; i < 5_000; i++) {
      app.send(new Signup(i, "a@example.com"));
      if (i % 100 == 0) {
        clock.advance(Duration.ofMinutes(30));
      }
    }
    assertThat(Duration.between(wentAway, clock.instant())).isGreaterThan(Duration.ofDays(1));
    BridgeOutboxFull full = (BridgeOutboxFull) catchThrowable(() -> app.send(new Signup(5_000, "b@example.com")));
    assertThat(full.getMessage()).isEqualTo("outbox full: 5000 messages waiting; modcron-1 away since " + wentAway);
    app.close();
    app = appBuilder().outboxLimits(5_000, 100L << 20).build();
    assertThat(app.status().counts().waiting()).isEqualTo(5_000);

    modcron = standIn(settings());
    modcron.start();
    java.util.function.Supplier<String> seen = () -> flows.signups.size() + " of 5000 arrived; app waiting "
        + app.status().counts().waiting() + "; link " + (app.status().isUp() ? "up" : "down");
    // a busy build machine replays about 400 events a second, so 5,000 need about 13 s
    Duration within = Duration.ofSeconds(30);
    awaitTrue(() -> flows.signups.size() == 5_000, seen, within);
    for (int i = 0; i < 5_000; i++) {
      assertThat(flows.signups.get(i).get("seq").asInt()).isEqualTo(i);
    }
    awaitTrue(() -> app.status().counts().waiting() == 0, seen, within);
    assertThat(app.status().counts().failed()).isZero();
  }

  /**
   * The app reads what it is sent without looking at it first (the default): an event and a call of about 1 MB of JSON
   * each go through whole, and so does the call's answer and an event the other way.
   */
  @Test
  void eventsAndCallsOfAbout1MbOfJsonGoThroughWhole() throws Exception {
    pairAndStart(settings());
    String text = "x".repeat(1 << 20);
    modcron.send("app-text", new Text(text));
    awaitTrue(() -> appHandlers.textLengths.contains(1 << 20));
    Frame.Answer answer = modcron.call("app-text-echo", new Text(text), Duration.ofSeconds(20))
        .get(20, TimeUnit.SECONDS);
    assertThat(answer.error()).isNull();
    assertThat(answer.payload().get("text").asString()).isEqualTo(text);
    app.send(new Signup(1, text));
    awaitTrue(() -> flows.signups.size() == 1);
    assertThat(flows.signups.getFirst().get("email").asString()).isEqualTo(text);
    assertThat(app.status().counts().failed()).isZero();
    assertThat(modcron.closeReasons()).isEmpty();
  }

  /**
   * A side that counts each frame before reading it, as a Modcron does, refuses one: the app gives it up in words and
   * never sends it again, its attachment's chunks are dropped on the way in, and the messages after it are taken.
   */
  @Test
  void aMessageRefusedBeforeItIsReadIsGivenUpInWordsAndTheNextIsTaken() throws Exception {
    pairAndStart(settings());
    List<String> givenUp = new CopyOnWriteArrayList<>();
    app.addListener(new BridgeListener() {
      @Override
      public void givenUp(UUID messageId, String name, String words) {
        givenUp.add(messageId + " " + name + ": " + words);
      }
    });
    String never = "never: the value built from it would need more working memory than this server can hold";
    modcron.refuseBeforeReading(json -> new String(json, java.nio.charset.StandardCharsets.UTF_8).contains("counted")
        ? new SessionListener.Refusal(Frame.Result.TOO_LARGE, never) : null);
    Path file = dir.resolve("doc.bin");
    Files.write(file, new byte[300_000]);
    UUID refused = app.send(new Document("counted"), new Attachment("counted.bin", "application/octet-stream", file));
    app.send(new Document("fine"), new Attachment("fine.bin", "application/octet-stream", file));
    java.util.function.Supplier<String> seen = () -> "arrived " + flows.documents + "; given up " + givenUp
        + "; app waiting " + app.status().counts().waiting() + ", failed " + app.status().counts().failed()
        + "; link " + (app.status().isUp() ? "up" : "down: " + app.status().reason())
        + "; closed because " + modcron.closeReasons();
    awaitTrue(() -> flows.documents.stream().anyMatch(d -> d.startsWith("fine.bin")), seen, Duration.ofSeconds(10));
    awaitTrue(() -> givenUp.size() == 1, seen, Duration.ofSeconds(10));
    assertThat(givenUp).containsExactly(refused + " document: " + never);
    assertThat(flows.documents).noneMatch(d -> d.startsWith("counted.bin"));
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(app.status().counts().failed()).isEqualTo(1);
    assertThat(app.status().isUp()).isTrue();
    assertThat(modcron.closeReasons()).isEmpty();
  }

  /**
   * The refusal comes back before the app has read the attachment to send it, and the outbox has deleted the file by
   * then: the message is given up once, in the other side's words, and the connection stays.
   */
  @Test
  void aMessageRefusedBeforeItsAttachmentIsSentIsGivenUpOnceAndTheConnectionStays() throws Exception {
    pairAndStart(settings());
    List<String> givenUp = new CopyOnWriteArrayList<>();
    app.addListener(new BridgeListener() {
      @Override
      public void givenUp(UUID messageId, String name, String words) {
        givenUp.add(messageId + " " + name + ": " + words);
      }
    });
    modcron.refuseBeforeReading(json -> new String(json, java.nio.charset.StandardCharsets.UTF_8).contains("counted")
        ? new SessionListener.Refusal(Frame.Result.TOO_LARGE, "never: no room") : null);
    wire.holdAppMessagesUntil(() -> !givenUp.isEmpty());
    Path file = dir.resolve("doc.bin");
    Files.write(file, new byte[300_000]);
    UUID refused = app.send(new Document("counted"), new Attachment("counted.bin", "application/octet-stream", file));
    app.send(new Document("fine"), new Attachment("fine.bin", "application/octet-stream", file));
    awaitTrue(() -> flows.documents.stream().anyMatch(d -> d.startsWith("fine.bin")));
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(givenUp).containsExactly(refused + " document: never: no room");
    assertThat(app.status().counts().failed()).isEqualTo(1);
    assertThat(modcron.closeReasons()).isEmpty();
  }

  /** Refused while its first attachment is on its way, a message's other chunks are not sent. */
  @Test
  void theRestOfAMessageRefusedWhileItsAttachmentsAreSentIsLeftOut() throws Exception {
    pairAndStart(settings());
    List<String> givenUp = new CopyOnWriteArrayList<>();
    app.addListener(new BridgeListener() {
      @Override
      public void givenUp(UUID messageId, String name, String words) {
        givenUp.add(messageId + " " + name + ": " + words);
      }
    });
    // the frame and its first chunk go; the refusal is said while the second chunk is being sent, and that send
    // completes once the app has given the message up
    java.util.concurrent.atomic.AtomicInteger asked = new java.util.concurrent.atomic.AtomicInteger();
    CountDownLatch secondChunk = new CountDownLatch(1);
    modcron.refuseBeforeReading(json -> {
      if (!new String(json, java.nio.charset.StandardCharsets.UTF_8).contains("counted")) {
        return null;
      }
      try {
        assertThat(secondChunk.await(10, TimeUnit.SECONDS)).isTrue();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return new SessionListener.Refusal(Frame.Result.TOO_LARGE, "never: no room");
    });
    wire.holdAppMessagesUntil(() -> {
      if (asked.incrementAndGet() <= 2) {
        return true;
      }
      secondChunk.countDown();
      return !givenUp.isEmpty();
    });
    Path file = dir.resolve("doc.bin");
    Files.write(file, new byte[300_000]);
    UUID refused = app.send(new Document("counted"), new Attachment("one.bin", "application/octet-stream", file),
        new Attachment("two.bin", "application/octet-stream", file));
    app.send(new Document("fine"), new Attachment("fine.bin", "application/octet-stream", file));
    awaitTrue(() -> flows.documents.stream().anyMatch(d -> d.startsWith("fine.bin")));
    assertThat(modcron.chunksOf(refused)).isEqualTo(2);
    assertThat(givenUp).containsExactly(refused + " document: never: no room");
    assertThat(modcron.closeReasons()).isEmpty();
  }

  /**
   * A call answered {@code expired} while its attachment is still to be sent: every chunk goes all the same. A withdraw
   * can overtake its call, and the other side then waits for all of them.
   */
  @Test
  void aCallAnsweredExpiredBeforeItsAttachmentIsSentStillSendsAllOfIt() throws Exception {
    pairAndStart(settings());
    List<UUID> expired = new CopyOnWriteArrayList<>();
    modcron.refuseBeforeReading(json -> {
      if (!new String(json, java.nio.charset.StandardCharsets.UTF_8).contains("call.bin")) {
        return null;
      }
      expired.add(FrameCodec.peek(json).id());
      return new SessionListener.Refusal(Frame.Result.EXPIRED, "its time ran out");
    });
    // the frame's send completes only once the caller has its answer
    CountDownLatch answered = new CountDownLatch(1);
    wire.holdAppMessagesUntil(() -> answered.getCount() == 0);
    Path file = dir.resolve("call.bin");
    Files.write(file, new byte[300_000]);
    assertThatThrownBy(() -> app.call("echo-file", new Check(1), Duration.ofSeconds(5), Check.class,
        new Attachment("call.bin", "application/octet-stream", file))).isInstanceOf(BridgeTimedOut.class);
    answered.countDown();
    // sent after it and read in turn: once this one is answered, the chunks have come
    assertThat(app.call("slow-check", new Check(2), Duration.ofSeconds(5), Check.class)).isEqualTo(new Check(2));
    int chunks = Math.ceilDiv(300_000, FrameCodec.MAX_CHUNK_DATA_BYTES);
    assertThat(expired).hasSize(1);
    assertThat(modcron.chunksOf(expired.getFirst())).isEqualTo(chunks);
    assertThat(modcron.closeReasons()).isEmpty();
  }

  /** A caller may delete its file as soon as its call is refused, though the app has not read it to send it yet. */
  @Test
  void aCallersFileDeletedOnceItsCallIsRefusedLeavesTheConnectionUp() throws Exception {
    pairAndStart(settings());
    modcron.refuseBeforeReading(json -> new String(json, java.nio.charset.StandardCharsets.UTF_8).contains("call.bin")
        ? new SessionListener.Refusal(Frame.Result.TOO_LARGE, "never: no room") : null);
    Path file = dir.resolve("call.bin");
    Files.write(file, new byte[300_000]);
    wire.holdAppMessagesUntil(() -> !Files.exists(file));
    assertThatThrownBy(() -> app.call("echo-file", new Check(1), Duration.ofSeconds(5), Check.class,
        new Attachment("call.bin", "application/octet-stream", file))).isInstanceOf(BridgeRefused.class)
        .hasMessage("never: no room");
    Files.delete(file);
    assertThat(app.call("slow-check", new Check(2), Duration.ofSeconds(5), Check.class)).isEqualTo(new Check(2));
    assertThat(modcron.closeReasons()).isEmpty();
  }

  /**
   * Refused busy before it was read, a message with an attachment is sent again with the same id: its attachment is
   * taken whole that time, not dropped as the first send's was.
   */
  @Test
  void aMessageRefusedBusyBeforeItIsReadIsTakenWithItsAttachmentWhenItIsSentAgain() throws Exception {
    pairAndStart(settings());
    java.util.concurrent.atomic.AtomicInteger refusals = new java.util.concurrent.atomic.AtomicInteger();
    modcron.refuseBeforeReading(json -> new String(json, java.nio.charset.StandardCharsets.UTF_8).contains("later")
        && refusals.getAndIncrement() == 0 ? new SessionListener.Refusal(Frame.Result.BUSY, "not now: no room") : null);
    Path file = dir.resolve("doc.bin");
    byte[] data = new byte[300_000];
    new Random(30).nextBytes(data);
    Files.write(file, data);
    app.send(new Document("later"), new Attachment("later.bin", "application/octet-stream", file));
    awaitTrue(() -> flows.documents.stream().anyMatch(d -> d.startsWith("later.bin")));
    assertThat(flows.documents).containsExactly("later.bin 300000 " + sha256(file));
    assertThat(refusals.get()).isEqualTo(2);
    awaitTrue(() -> app.status().counts().waiting() == 0);
    assertThat(app.status().counts().failed()).isZero();
    assertThat(modcron.closeReasons()).isEmpty();
  }

  @Test
  void aMessageUnacknowledged24HoursAfterItWasFirstSentIsGivenUpInWords() throws Exception {
    pairAndStart(settings());
    List<String> givenUp = new CopyOnWriteArrayList<>();
    app.addListener(new BridgeListener() {
      @Override
      public void givenUp(UUID messageId, String name, String words) {
        givenUp.add(name + ": " + words);
      }
    });
    flows.holdSignups = new CountDownLatch(1);
    app.send(new Signup(0, "a@example.com"));
    // its first send is noted before it arrives: the 25 hours count from before the clock moves
    awaitTrue(() -> flows.signupsStarted.get() == 1);
    clock.advance(Duration.ofHours(25));
    modcron.cut();
    awaitTrue(() -> givenUp.size() == 1);
    assertThat(givenUp).containsExactly(
        "signup: not acknowledged 24 hours after it was first sent: given up; it may have been delivered");
    assertThat(app.status().counts().failed()).isEqualTo(1);
    assertThat(app.status().counts().waiting()).isZero();
  }

  @Test
  void aVersionMismatchIsRefusedInWordsBothWays() throws Exception {
    for (int version : new int[] {2, 0}) {
      app = appBuilder().build();
      String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
      modcron = standIn(settings().protocol(version));
      modcron.paste(code);
      modcron.start();
      String expected = version == 2
          ? "modcron-1 speaks bridge protocol 2; test-app speaks 1: update test-app"
          : "test-app speaks bridge protocol 1; modcron-1 speaks 0: update modcron-1";
      awaitTrue(() -> modcron.closeReasons().contains(expected));
      awaitTrue(() -> expected.equals(app.status().reason()));
      assertThat(app.status().isUp()).isFalse();
      modcron.close();
      app.close();
    }
    modcron = null;
    app = null;
  }

  @Test
  void aUsedCodePastedInAnotherModcronIsRefusedInWordsAndTheTrustStays() throws Exception {
    app = appBuilder().build();
    String code = app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text();
    modcron = standIn(settings());
    modcron.paste(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> app.status().isUp());
    StandInModcron second = new StandInModcron(
        StandInModcron.Settings.of("modcron-2", dir.resolve("modcron2")).clock(clock), new MemoryWire(() -> app, 20),
        flows);
    try {
      second.paste(code);
      second.start();
      awaitTrue(() -> second.closeReasons().contains(USED_BY_APP));
      assertThat(app.status().isUp()).isTrue();
    } finally {
      second.close();
    }
  }

  @Test
  void aCodeMadeInModcronThatRanOutIsRefusedInWordsAndShownAsTheAppsReason() throws Exception {
    app = appBuilder().build();
    modcron = standIn(settings());
    String code = modcron.makeCode().text();
    app.pairWith(code);
    clock.advance(Duration.ofMinutes(11));
    modcron.start();
    awaitTrue(() -> USED_BY_MODCRON.equals(app.status().reason()));
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.PAIRING);
  }

  @Test
  void anUnpairedKeyIsRefusedInWordsAndACodeMadeInModcronPairsToo() throws Exception {
    pairAndStart(settings());
    app.unpair();
    awaitTrue(() -> modcron.closeReasons().contains(PairingWords.NOT_PAIRED));
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.UNPAIRED);

    app.pairWith(modcron.makeCode().text());
    assertThat(app.status().state()).isEqualTo(BridgeStatus.State.PAIRING);
    modcron.awaitUp(Duration.ofSeconds(5));
    awaitTrue(() -> app.status().isUp());
    app.send(new Signup(1, "a@example.com"));
    awaitTrue(() -> flows.signups.size() == 1);
    assertThatThrownBy(() -> app.pairWith("mcb1:nonsense")).isInstanceOf(IllegalArgumentException.class)
        .hasMessage("this pairing code is damaged: copy it again");
  }

  @Test
  void anOfferedExampleIsBuiltFromTheRecord() throws Exception {
    pairAndStart(settings());
    Frame.Offers offers = com.modcron.bridge.internal.Declarations.class.getDeclaredConstructor().newInstance()
        .offers();
    assertThat(offers.takes()).isEmpty();
    var declarations = new com.modcron.bridge.internal.Declarations();
    declarations.addEvent(Signup.class);
    assertThat(declarations.offers().sends().getFirst().example().toString())
        .isEqualTo("{\"seq\":0,\"email\":\"text\"}");
  }

  private static Throwable catchThrowable(Runnable action) {
    try {
      action.run();
    } catch (RuntimeException e) {
      return e;
    }
    throw new AssertionError("nothing was thrown");
  }
}
