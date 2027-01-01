package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.pairing.PairingSecrets;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.protocol.pairing.Purpose;
import java.net.URI;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** A pairing's keys over a host's secrets, on their own and across sessions. */
class PairingKeysTest {
  private static final Purpose OTHER = new Purpose("tsk1:", "test-keys", Purpose.Carries.BYTES,
      Purpose.CodeTime.MAKER,
      new Purpose.Words("test code", "Test Keys code", "joined", "join again", "test protocol"));
  private static final Timing PATIENT = new Timing(Duration.ofSeconds(10), Duration.ofSeconds(30));
  private final SecureRandom random = new SecureRandom();
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final MovableClock clock = new MovableClock();
  private final X25519KeyPair maker = X25519KeyPair.generate(random);
  private final Hello hello = new Hello(1, Kind.SERVER, "id", "alpha", "test", 1, 1, null);

  @AfterEach
  void stop() {
    scheduler.shutdownNow();
  }

  private static final class MovableClock extends Clock {
    volatile Instant now = Instant.parse("2026-12-30T12:00:00Z");

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }

  /** A host's secrets, in memory; they can refuse to be written. */
  private static final class Secrets implements PairingSecrets {
    final Map<String, String> values = new TreeMap<>();
    volatile String refusing;

    @Override
    public synchronized Optional<String> get(String name) {
      return Optional.ofNullable(values.get(name));
    }

    @Override
    public synchronized void put(String name, String value) throws Refused {
      requireWritable();
      values.put(name, value);
    }

    @Override
    public synchronized void delete(String name) throws Refused {
      requireWritable();
      values.remove(name);
    }

    private void requireWritable() throws Refused {
      if (refusing != null) {
        throw new Refused(refusing);
      }
    }
  }

  private PairingKeys keys(Secrets secrets, String code) throws Exception {
    return new PairingKeys(Purpose.MESSAGES, secrets, code, clock, random, () -> "beta");
  }

  private String code() {
    return PairingCode.make(URI.create("ws://127.0.0.1:1/bridge/x"), maker.publicKey(), "alpha", clock.instant(),
        random).text();
  }

  /** Keys made with a pasted code, its maker's key already checked. */
  private PairingKeys pasting(Secrets secrets, String code) throws Exception {
    PairingKeys keys = keys(secrets, code);
    assertThat(keys.check(maker.publicKey())).isInstanceOf(Pairing.Verdict.Paste.class);
    return keys;
  }

  @Test
  void aKeyWrittenLateDoesNotBringAnEndedPairingBack() throws Exception {
    Secrets unpaired = new Secrets();
    PairingKeys first = pasting(unpaired, code());
    first.unpair();
    first.paired(maker.publicKey(), hello);
    assertThat(first.isPaired()).isFalse();
    assertThat(first.unpaired()).isPresent();

    PairingKeys second = pasting(new Secrets(), code());
    second.make(null, "beta");
    second.paired(maker.publicKey(), hello);
    assertThat(second.isPaired()).isFalse();

    Secrets shared = new Secrets();
    PairingKeys earlier = pasting(shared, code());
    PairingKeys later = pasting(shared, code());
    earlier.paired(maker.publicKey(), hello);
    assertThat(later.isPaired()).isFalse();
  }

  @Test
  void anUnpairingCountsOnlyFromThePinnedKey() throws Exception {
    Secrets secrets = new Secrets();
    PairingKeys keys = keys(secrets, null);
    keys.paired(maker.publicKey(), hello);
    Map<String, String> before = Map.copyOf(secrets.values);
    assertThat(keys.unpairIfPinned(X25519KeyPair.generate(random).publicKey(), "earlier")).isFalse();
    assertThat(secrets.values).isEqualTo(before);
    assertThat(keys.isPinned(maker.publicKey())).isTrue();

    assertThat(keys.unpairIfPinned(maker.publicKey(), "alpha")).isTrue();
    assertThat(keys.isPaired()).isFalse();
    assertThat(keys.unpaired()).contains(new PairingKeys.Unpaired("alpha", clock.instant()));
  }

  @Test
  void aCodeIsTakenOnceAndTheSameCodeAgainChangesNothing() throws Exception {
    Secrets secrets = new Secrets();
    String code = code();
    pasting(secrets, code).paired(maker.publicKey(), hello);
    Map<String, String> paired = Map.copyOf(secrets.values);
    clock.now = clock.now.plus(Duration.ofDays(3));
    PairingKeys again = keys(secrets, "  " + code + "\n");
    assertThat(again.isPaired()).isTrue();
    assertThat(again.refusedPaste()).isEmpty();
    assertThat(secrets.values).isEqualTo(paired);
  }

  @Test
  void aNewCodeThatHasExpiredSaysSoAndEndsNoPairing() throws Exception {
    Secrets secrets = new Secrets();
    pasting(secrets, code()).paired(maker.publicKey(), hello);
    String late = code();
    clock.now = clock.now.plus(Duration.ofMinutes(11));
    PairingKeys keys = keys(secrets, late);
    assertThat(keys.isPaired()).isTrue();
    assertThat(keys.refusedPaste()).contains("This pairing code expired at 12:10 UTC by this server's clock (now "
        + "12:11 UTC); make a new code on 'alpha', or check this server's clock.");
    assertThat(PairingKeys.brief(Purpose.MESSAGES, keys.refusedPaste().orElseThrow())).isEqualTo(
        "Pairing code expired at 12:10 UTC by this server's clock (now 12:11 UTC): new code, or check the clock");
    clock.now = clock.now.plus(Duration.ofDays(1));
    assertThat(PairingKeys.brief(Purpose.MESSAGES, keys(new Secrets(), late).refusedPaste().orElseThrow())).isEqualTo(
        "Pairing code expired at 2026-12-30 12:10 UTC (now 2026-12-31 12:11 UTC): new code, or check the clock");
  }

  @Test
  void aCodeThatCannotBeReadIsRefusedInWords() {
    assertThatThrownBy(() -> keys(new Secrets(), "hello")).isInstanceOf(IllegalArgumentException.class).hasMessage(
        "The pairing code cannot be read: this is not a Modcron Bridge pairing code (it should start with \"mcb1:\"). "
            + "Paste it again, whole.");
    Secrets secrets = new Secrets();
    String bridge = code();
    assertThatThrownBy(() -> new PairingKeys(OTHER, secrets, bridge, clock, random, () -> "beta")).hasMessage(
        "The test code cannot be read: this is a Modcron Bridge pairing code, not a Test Keys code (which starts with "
            + "\"tsk1:\"). Paste it again, whole.");
    assertThat(secrets.values).as("nothing ended").isEmpty();
  }

  @Test
  void aSpentCodeIsToldFromAnUnknownOneForADayOnly() throws Exception {
    Secrets secrets = new Secrets();
    PairingKeys keys = keys(secrets, null);
    PairingCode code = keys.make(null, "beta");
    Hello withToken = new Hello(1, Kind.SERVER, "id", "alpha", "test", 1, 1, code.token());
    assertThat(keys.acceptToken(maker.publicKey(), withToken)).isNull();
    byte[] stranger = X25519KeyPair.generate(random).publicKey();
    assertThat(keys.check(stranger)).isInstanceOf(Pairing.Verdict.Ask.class);
    assertThat(keys.refuseUnknown(stranger, withToken)).isEqualTo(PairingWords.usedOrExpired("beta"));
    assertThat(secrets.values.values()).as("the token is not kept").noneMatch(v -> v.contains(code.token()));
    clock.now = clock.now.plus(Duration.ofHours(25));
    assertThat(keys.refuseUnknown(stranger, withToken)).isEqualTo(PairingWords.notIssuedHere("beta"));
    // nothing to tell apart any more: a stranger is refused at once, and not waited for
    assertThat(keys.check(stranger)).isEqualTo(new Pairing.Verdict.Refuse(PairingWords.NOT_PAIRED));
    assertThat(keys.isPaired()).isTrue();
  }

  /** What answers at the address is another server than the one that made the code. */
  @Test
  void aCodeIsNotUsedWithAServerThatDidNotMakeIt() throws Exception {
    PairingKeys b = keys(new Secrets(), null);
    PairingKeys another = keys(new Secrets(), null);
    another.make(null, "modcron-c");
    PairingKeys a = keys(new Secrets(), b.make(null, "modcron-b").text());
    Pair wrong = connect(a, another, 1);
    String words = "the other side's key does not match the pairing code: was the code pasted for another side?";
    assertThat(wrong.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo(words);
    assertThat(wrong.atB().closed.get(10, TimeUnit.SECONDS)).isEqualTo(words);
    assertThat(wrong.a().refusedOtherKey()).isTrue();
    assertThat(wrong.atA().opened).isNotDone();
    assertThat(wrong.atB().opened).isNotDone();
    assertThat(a.isPaired() || another.isPaired()).isFalse();
    // the code was not spent on it: the right server still takes it
    Pair right = connect(a, b, 1);
    right.atA().opened.get(10, TimeUnit.SECONDS);
    right.atB().opened.get(10, TimeUnit.SECONDS);
    assertThat(a.isPaired() && b.isPaired()).isTrue();
    right.a().close("done");
  }

  /** A side that says "ended" to every key that comes, as only the pinned one may. */
  private record SayingEnded(X25519KeyPair ownKeys) implements Pairing {
    @Override
    public Verdict check(byte[] otherStaticKey) {
      return new Verdict.Refuse("not paired");
    }

    @Override
    public String endedWords(byte[] otherStaticKey) {
      return "Ended on 'modcron-x'";
    }

    @Override
    public String acceptToken(byte[] otherStaticKey, Hello otherHello) {
      throw new AssertionError("no codes here");
    }

    @Override
    public String refuseUnknown(byte[] otherStaticKey, Hello otherHello) {
      throw new AssertionError("no codes here");
    }

    @Override
    public void paired(byte[] otherStaticKey, Hello otherHello) {
      throw new AssertionError("no codes here");
    }
  }

  @Test
  void aStrangersWordThatThePairingHasEndedIsNotTakenForThePinnedSides() throws Exception {
    PairingKeys paired = keys(new Secrets(), null);
    Hello withToken = new Hello(1, Kind.SERVER, "id", "alpha", "test", 1, 1, paired.make(null, "beta").token());
    assertThat(paired.acceptToken(maker.publicKey(), withToken)).isNull();
    PairingKeys waiting = keys(new Secrets(), null);
    waiting.make(null, "beta");
    for (PairingKeys keys : List.of(paired, waiting)) {
      boolean before = keys.isPaired();
      Pair pair = connect(keys, new SayingEnded(X25519KeyPair.generate(random)), 1);
      assertThat(pair.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo("Ended on 'modcron-x'");
      assertThat(pair.a().otherSideSaidBye()).isTrue();
      assertThat(pair.a().unpairedByPinnedKey()).as("said by a stranger, paired: %s", before).isFalse();
      assertThat(pair.b().unpairingAnswered().get(10, TimeUnit.SECONDS)).as("nor is it answered").isFalse();
      assertThat(keys.isPaired()).isEqualTo(before);
    }
  }

  @Test
  void secretsThatCannotBeWrittenChangeNothingAndSaySoInWords() throws Exception {
    Secrets secrets = new Secrets();
    PairingKeys keys = keys(secrets, null);
    PairingCode code = keys.make(null, "beta");
    secrets.refusing = "the disk is full";
    Hello withToken = new Hello(1, Kind.SERVER, "id", "alpha", "test", 1, 1, code.token());
    assertThat(keys.acceptToken(maker.publicKey(), withToken)).isEqualTo(
        "the other side cannot keep the pairing now: the disk is full");
    assertThat(keys.isPaired()).isFalse();
    secrets.refusing = null;
    assertThat(keys.acceptToken(maker.publicKey(), withToken)).isNull();
    secrets.refusing = "the disk is full";
    assertThatThrownBy(() -> keys.endHere("ended")).isInstanceOf(PairingSecrets.Refused.class)
        .hasMessage("the disk is full");
    assertThatThrownBy(keys::unpair).isInstanceOf(PairingSecrets.Refused.class);
    assertThat(keys.isPaired()).isTrue();
  }

  /** The names and forms that servers in the field have kept: read as they are, and written so again. */
  @Test
  void whatEarlierServersKeptIsReadAndWrittenInTheSameForm() throws Exception {
    Secrets kept = new Secrets();
    X25519KeyPair own = X25519KeyPair.generate(random);
    kept.values.put("own-key", Base64.getEncoder().encodeToString(own.privateKey()));
    kept.values.put("other-key", Base64.getEncoder().encodeToString(maker.publicKey()));
    kept.values.put("spent-code", clock.instant().toEpochMilli() + " c29tZSBkaWdlc3Q=");
    PairingKeys keys = keys(kept, null);
    assertThat(keys.ownKeys().publicKey()).isEqualTo(own.publicKey());
    assertThat(keys.isPinned(maker.publicKey())).isTrue();
    kept.values.put("unpaired", "1767000000000 the other one");
    assertThat(keys.isPaired()).isFalse();
    assertThat(keys.unpaired()).contains(
        new PairingKeys.Unpaired("the other one", Instant.ofEpochMilli(1_767_000_000_000L)));

    Secrets written = new Secrets();
    PairingKeys maker2 = keys(written, null);
    PairingCode code = maker2.make(null, "beta");
    assertThat(written.values).containsOnlyKeys("own-key", "open-code");
    assertThat(written.values.get("open-code")).matches(code.expires().toEpochMilli() + " [A-Za-z0-9_-]{43}");
    maker2.acceptToken(maker.publicKey(), new Hello(1, Kind.SERVER, "id", "alpha", "test", 1, 1, code.token()));
    assertThat(written.values).containsOnlyKeys("own-key", "other-key", "spent-code");
    assertThat(written.values.get("spent-code")).matches("[0-9]{13} [A-Za-z0-9+/]{43}=");
    maker2.unpair();
    assertThat(written.values).containsOnlyKeys("spent-code", "unpaired");
    assertThat(written.values.get("unpaired")).isEqualTo(String.valueOf(clock.instant().toEpochMilli()));
  }

  /** The side it is pasted into has a clock that is days wrong, as a machine without one at its first start. */
  @Test
  void onlyTheMakersClockJudgesACodeWhenThePurposeSaysSo() throws Exception {
    MovableClock wrong = new MovableClock();
    for (Duration off : List.of(Duration.ofDays(9), Duration.ofDays(-9))) {
      wrong.now = clock.now.plus(off);
      PairingKeys b = new PairingKeys(OTHER, new Secrets(), null, clock, random, () -> "modcron-b");
      PairingKeys a = new PairingKeys(OTHER, new Secrets(), b.make(null, "modcron-b").text(), wrong, random,
          () -> "modcron-a");
      assertThat(a.refusedPaste()).isEmpty();
      Pair pair = connect(a, b, 1);
      pair.atA().opened.get(10, TimeUnit.SECONDS);
      pair.atB().opened.get(10, TimeUnit.SECONDS);
      assertThat(a.isPaired() && b.isPaired()).isTrue();
      pair.a().close("done");
    }
    // the maker's own clock still ends it
    PairingKeys b = new PairingKeys(OTHER, new Secrets(), null, clock, random, () -> "modcron-b");
    String late = b.make(null, "modcron-b").text();
    clock.now = clock.now.plus(Duration.ofMinutes(11));
    Pair refused = connect(new PairingKeys(OTHER, new Secrets(), late, wrong, random, () -> "modcron-a"), b, 1);
    assertThat(refused.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo(
        PairingWords.usedOrExpired(OTHER, "modcron-b"));
    assertThat(b.isPaired()).isFalse();
    // a bridge's code is judged where it is pasted too, as ever
    wrong.now = clock.now.plus(Duration.ofDays(9));
    PairingKeys bridge = new PairingKeys(Purpose.MESSAGES, new Secrets(), code(), wrong, random, () -> "beta");
    assertThat(bridge.refusedPaste().orElseThrow()).startsWith("This pairing code expired at ");
  }

  /** Sends pass to the other until the given one, counted over both ends: that one and all after it are lost. */
  private static final class Cut {
    private final java.util.concurrent.atomic.AtomicInteger left;
    private final MemoryLink[] links;

    Cut(int after, MemoryLink[] links) {
      this.left = new java.util.concurrent.atomic.AtomicInteger(after);
      this.links = links;
    }

    Link end(int which) {
      return new Link() {
        @Override
        public java.util.concurrent.CompletableFuture<Void> send(java.nio.ByteBuffer message) {
          if (left.getAndDecrement() > 0) {
            return links[which].send(message);
          }
          links[0].close("cut");
          links[1].close("cut");
          return java.util.concurrent.CompletableFuture.failedFuture(new java.io.IOException("cut"));
        }

        @Override
        public void close(String reason) {
          links[which].close(reason);
        }
      };
    }
  }

  /**
   * The first connection, with the code, is cut after each of its messages in turn, and both sides start again from
   * what they kept: the next connection pairs them, with the same code and nothing done by hand.
   */
  @Test
  void aFirstConnectionCutAtAnyStepIsHealedByTheNext() throws Exception {
    int pairedByTheCut = 0;
    for (boolean makerConnects : new boolean[] {false, true}) {
      for (int after = 0; after <= 5; after++) {
        String step = "cut after " + after + " messages, the maker connecting: " + makerConnects;
        Secrets keptByMaker = new Secrets();
        Secrets keptByPaster = new Secrets();
        PairingKeys maker1 = new PairingKeys(OTHER, keptByMaker, null, clock, random, () -> "modcron-b");
        String code = maker1.make(null, "modcron-b").text();
        PairingKeys paster1 = new PairingKeys(OTHER, keptByPaster, code, clock, random, () -> "modcron-a");
        MemoryLink[] links = MemoryLink.pair();
        Cut cut = new Cut(after, links);
        SessionTest.Recorder atConnecting = new SessionTest.Recorder();
        SessionTest.Recorder atListening = new SessionTest.Recorder();
        links[0].deliverTo(Session.listening(cut.end(1), makerConnects ? paster1 : maker1, atListening,
            SessionTest.hello("listening", Kind.SERVER, 1), PATIENT, scheduler, random));
        try {
          links[1].deliverTo(Session.connecting(cut.end(0), makerConnects ? maker1 : paster1, atConnecting,
              SessionTest.hello("connecting", Kind.SERVER, 1), PATIENT, scheduler, random));
          atConnecting.closed.completeOnTimeout("still open", 2, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);
        } catch (SessionClosed e) {
          assertThat(after).as("only the very first message is sent as the session starts").isZero();
        }
        links[0].close("cut");
        links[1].close("cut");
        atListening.closed.get(10, TimeUnit.SECONDS);
        pairedByTheCut += maker1.isPaired() != paster1.isPaired() ? 1 : 0;

        PairingKeys maker2 = new PairingKeys(OTHER, keptByMaker, null, clock, random, () -> "modcron-b");
        PairingKeys paster2 = new PairingKeys(OTHER, keptByPaster, code, clock, random, () -> "modcron-a");
        Pair next = makerConnects ? connect(maker2, paster2, 1) : connect(paster2, maker2, 1);
        next.atA().opened.get(10, TimeUnit.SECONDS);
        next.atB().opened.get(10, TimeUnit.SECONDS);
        assertThat(maker2.isPinned(paster2.ownKeys().publicKey())).as(step).isTrue();
        assertThat(paster2.isPinned(maker2.ownKeys().publicKey())).as(step).isTrue();
        next.a().close("done");
      }
    }
    assertThat(pairedByTheCut).as("cuts that left one side paired and the other not").isPositive();
  }

  private record Pair(Session a, SessionTest.Recorder atA, Session b, SessionTest.Recorder atB) {}

  private Pair connect(Pairing a, Pairing b, int versionOfB) {
    MemoryLink[] links = MemoryLink.pair();
    SessionTest.Recorder atA = new SessionTest.Recorder();
    SessionTest.Recorder atB = new SessionTest.Recorder();
    Session listening = Session.listening(links[1], b, atB, SessionTest.hello("modcron-b", Kind.SERVER, versionOfB),
        PATIENT, scheduler, random);
    links[0].deliverTo(listening);
    Session connecting = Session.connecting(links[0], a, atA, SessionTest.hello("modcron-a", Kind.SERVER, 1), PATIENT,
        scheduler, random);
    links[1].deliverTo(connecting);
    return new Pair(connecting, atA, listening, atB);
  }

  @Test
  void severalSessionsOfOnePairingAreOpenAtOnceAndTheCodeServesTheFirstOnly() throws Exception {
    PairingKeys b = new PairingKeys(OTHER, new Secrets(), null, clock, random, () -> "modcron-b");
    String code = b.make(null, "modcron-b").text();
    PairingKeys a = new PairingKeys(OTHER, new Secrets(), code, clock, random, () -> "modcron-a");
    PairingKeys third = new PairingKeys(OTHER, new Secrets(), code, clock, random, () -> "modcron-c");
    List<Pair> pipes = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      Pair pipe = connect(a, b, 1);
      pipe.atA().opened.get(10, TimeUnit.SECONDS);
      pipe.atB().opened.get(10, TimeUnit.SECONDS);
      pipes.add(pipe);
    }
    assertThat(pipes).allMatch(pipe -> pipe.a().isOpen() && pipe.b().isOpen());
    Pair late = connect(third, b, 1);
    assertThat(late.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo(PairingWords.usedOrExpired(OTHER, "modcron-b"));
    late.atB().closed.get(10, TimeUnit.SECONDS);
    assertThat(late.b().refusedOtherKey()).isTrue();
    assertThat(late.a().unpairedByPinnedKey()).isFalse();
    assertThat(pipes).allMatch(pipe -> pipe.a().isOpen() && pipe.b().isOpen());
    pipes.forEach(pipe -> pipe.a().close("done"));
  }

  /** The ending side answers the key it had pinned, whichever of the two connects, and nobody else. */
  @Test
  void aSideThatWasAwayLearnsWhoEndedThePairingAndAStrangerDoesNot() throws Exception {
    for (boolean endingSideConnects : new boolean[] {false, true}) {
      Secrets secretsOfB = new Secrets();
      PairingKeys b = new PairingKeys(OTHER, secretsOfB, null, clock, random, () -> "modcron-b");
      String code = b.make(null, "modcron-b").text();
      PairingKeys a = new PairingKeys(OTHER, new Secrets(), code, clock, random, () -> "modcron-a");
      Pair first = connect(a, b, 1);
      first.atA().opened.get(10, TimeUnit.SECONDS);
      first.atB().opened.get(10, TimeUnit.SECONDS);
      first.a().close("away");
      first.atB().closed.get(10, TimeUnit.SECONDS);
      assertThat(first.b().unpairedByPinnedKey()).isFalse();

      String words = "Ended on 'modcron-b' by ann, 30 Dec 14:02";
      b.endHere(words);
      assertThat(b.isPaired()).isFalse();
      // also after a restart of that side
      PairingKeys restarted = new PairingKeys(OTHER, secretsOfB, null, clock, random, () -> "modcron-b");
      Pair next = endingSideConnects ? connect(restarted, a, 1) : connect(a, restarted, 1);
      Session away = endingSideConnects ? next.b() : next.a();
      Session ending = endingSideConnects ? next.a() : next.b();
      SessionTest.Recorder atAway = endingSideConnects ? next.atB() : next.atA();
      SessionTest.Recorder atEnding = endingSideConnects ? next.atA() : next.atB();
      assertThat(atAway.closed.get(10, TimeUnit.SECONDS)).isEqualTo(words);
      atEnding.closed.get(10, TimeUnit.SECONDS);
      assertThat(away.unpairedByPinnedKey()).isTrue();
      assertThat(away.otherSideUnpaired()).as("what a bridge looks at").isFalse();
      assertThat(ending.saidUnpaired()).isTrue();
      assertThat(ending.unpairingAnswered()).as("before its hello too").isCompletedWithValue(true);
      assertThat(ending.refusedOtherKey()).isFalse();
      assertThat(atAway.opened).isNotDone();
      assertThat(a.isPaired()).as("the host decides").isTrue();
      assertThat(a.unpairIfPinned(away.otherStaticKey(), "modcron-b")).isTrue();

      PairingKeys stranger = new PairingKeys(OTHER, new Secrets(), null, clock, random, () -> "modcron-x");
      stranger.paired(b.ownKeys().publicKey(), hello);
      Pair knock = connect(stranger, restarted, 1);
      assertThat(knock.atA().closed.get(10, TimeUnit.SECONDS)).startsWith("This side is not joined")
          .doesNotContain("ann");
      assertThat(knock.a().unpairedByPinnedKey()).isFalse();

      restarted.unpair();
      assertThat(secretsOfB.values).containsOnlyKeys("spent-code", "unpaired");
    }
  }

  @Test
  void anotherRefusalByThePinnedKeyIsNotTakenForAnEndedPairing() throws Exception {
    PairingKeys b = keys(new Secrets(), null);
    PairingKeys a = keys(new Secrets(), b.make(null, "modcron-b").text());
    Pair first = connect(a, b, 1);
    first.atA().opened.get(10, TimeUnit.SECONDS);
    // the pinned side says goodbye, and not that it is over
    first.b().close("stopping");
    assertThat(first.atA().closed.get(10, TimeUnit.SECONDS)).isEqualTo("stopping");
    assertThat(first.a().otherSideSaidBye()).isTrue();
    assertThat(first.a().unpairedByPinnedKey()).isFalse();
    first.atB().closed.get(10, TimeUnit.SECONDS);
    Pair newer = connect(a, b, 2);
    assertThat(newer.atA().closed.get(10, TimeUnit.SECONDS)).contains("update modcron-a");
    assertThat(newer.a().unpairedByPinnedKey()).isFalse();
  }
}
