package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Ack;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.Frame.Msg;
import com.modcron.bridge.protocol.Frame.Result;
import com.modcron.bridge.protocol.Frame.Withdraw;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.session.SessionListener.Refusal;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.JsonNodeFactory;

/** A side looks at each whole JSON frame before it is read, and may refuse it. */
class BeforeReadTest {
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final String NEVER = "never: it would need more working memory than this side can hold";
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  // pings now and then, but no liveness timeout on a busy two-processor build host
  private final Timing timing = new Timing(Duration.ofSeconds(1), Duration.ofSeconds(10));
  private static final long WAIT_SECONDS = 20;

  @AfterEach
  void stop() {
    scheduler.shutdownNow();
  }

  /** Records what a session tells its side, and judges each JSON frame with {@link #judge}. */
  static final class Side implements SessionListener {
    final CompletableFuture<Hello> opened = new CompletableFuture<>();
    final CompletableFuture<String> closed = new CompletableFuture<>();
    final List<Object> received = new CopyOnWriteArrayList<>();
    final List<byte[]> looked = new CopyOnWriteArrayList<>();
    final List<UUID> refusedIds = new CopyOnWriteArrayList<>();
    volatile Function<byte[], Refusal> judge = json -> null;

    @Override
    public void opened(Session session, Hello other) {
      opened.complete(other);
    }

    @Override
    public Refusal beforeRead(Session session, byte[] json) {
      looked.add(json);
      return judge.apply(json);
    }

    @Override
    public void refused(Session session, UUID id, Refusal refusal) {
      refusedIds.add(id);
      SessionListener.super.refused(session, id, refusal);
    }

    @Override
    public void frame(Session session, Frame frame) {
      received.add(frame);
    }

    @Override
    public void chunk(Session session, Chunk chunk) {
      received.add(chunk);
    }

    @Override
    public void closed(Session session, String reason) {
      closed.complete(reason);
    }
  }

  private record Pair(Session server, Side serverSide, Session app, Side appSide) {}

  /** A server connected and paired to an app; the app is the side that judges. */
  private Pair connect() throws Exception {
    MemoryPairing app = new MemoryPairing("investor-site");
    MemoryPairing server = new MemoryPairing("modcron-1");
    server.paste(app.make(URI.create("ws://localhost/modcron-bridge")));
    MemoryLink[] links = MemoryLink.pair();
    Side serverSide = new Side();
    Side appSide = new Side();
    Session appSession = Session.listening(links[1], app, appSide, hello("investor-site", Kind.APP), timing,
        scheduler, RANDOM);
    links[0].deliverTo(appSession);
    Session serverSession = Session.connecting(links[0], server, serverSide, hello("modcron-1", Kind.SERVER), timing,
        scheduler, RANDOM);
    links[1].deliverTo(serverSession);
    serverSide.opened.get(WAIT_SECONDS, TimeUnit.SECONDS);
    appSide.opened.get(WAIT_SECONDS, TimeUnit.SECONDS);
    return new Pair(serverSession, serverSide, appSession, appSide);
  }

  private static Hello hello(String name, Kind kind) {
    return new Hello(1, kind, name + "-id", name, "test/1", 64L << 20, 1L << 20, null);
  }

  private static Msg msg(UUID id, String text) {
    return new Msg(id, "signup", false, null, JsonNodeFactory.instance.stringNode(text), null, null, null, null,
        List.of());
  }

  private static boolean says(byte[] json, String text) {
    return new String(json, StandardCharsets.UTF_8).contains(text);
  }

  @Test
  void aRefusedMessageIsAcknowledgedInWordsWithItsIdAndTheSessionGoesOnWithTheNext() throws Exception {
    Pair pair = connect();
    pair.appSide().judge = json -> says(json, "too much") ? new Refusal(Result.TOO_LARGE, NEVER) : null;
    UUID refused = UUID.randomUUID();
    UUID next = UUID.randomUUID();
    pair.server().send(msg(refused, "too much"));
    pair.server().send(new Chunk(refused, 0, 0, ByteBuffer.wrap(new byte[] {7})));
    pair.server().send(msg(next, "fine"));

    awaitSize(pair.serverSide().received, 1);
    assertThat(pair.serverSide().received).containsExactly(new Ack(refused, Result.TOO_LARGE, NEVER));
    assertThat(pair.appSide().refusedIds).containsExactly(refused);
    awaitSize(pair.appSide().received, 2);
    // never read: only its chunk (for its side to drop) and the next message came to the app's side
    assertThat(pair.appSide().received).hasSize(2);
    assertThat(pair.appSide().received.get(0)).isInstanceOf(Chunk.class);
    assertThat(pair.appSide().received.get(1)).isEqualTo(msg(next, "fine"));
    assertThat(pair.app().isClosed()).isFalse();
    assertThat(pair.server().isClosed()).isFalse();
  }

  @Test
  void aRefusedAnswerIsAcknowledgedToo() throws Exception {
    Pair pair = connect();
    pair.appSide().judge = json -> says(json, "\"answer\"") ? new Refusal(Result.BUSY, "not now: try it later") : null;
    UUID id = UUID.randomUUID();
    pair.server().send(new Frame.Answer(id, UUID.randomUUID(), JsonNodeFactory.instance.numberNode(1), null, null,
        null));
    awaitSize(pair.serverSide().received, 1);
    assertThat(pair.serverSide().received).containsExactly(new Ack(id, Result.BUSY, "not now: try it later"));
    assertThat(pair.app().isClosed()).isFalse();
  }

  @Test
  void aRefusedFrameThatIsNotAMessageEndsTheSessionInWords() throws Exception {
    Pair pair = connect();
    pair.appSide().judge = json -> says(json, "withdraw") ? new Refusal(Result.TOO_LARGE, NEVER) : null;
    pair.server().send(new Withdraw(UUID.randomUUID()));
    String words = "a frame refused before it was read: " + NEVER;
    assertThat(pair.appSide().closed.get(WAIT_SECONDS, TimeUnit.SECONDS)).isEqualTo(words);
    assertThat(pair.serverSide().closed.get(WAIT_SECONDS, TimeUnit.SECONDS)).isEqualTo(words);
    assertThat(pair.appSide().received).isEmpty();
  }

  @Test
  void theSideLooksAtExactlyTheBytesOfEachFrameAsTheySentThemAcrossParts() throws Exception {
    Pair pair = connect();
    // over one transport message, so it comes in parts
    Msg big = msg(UUID.randomUUID(), "x".repeat(200_000));
    pair.server().send(big);
    awaitSize(pair.appSide().received, 1);
    assertThat(pair.appSide().received).containsExactly(big);
    byte[] sent = FrameCodec.mapper().writeValueAsBytes(big);
    // pings and pongs are looked at too: pick the message
    assertThat(lookedAt(pair.appSide(), big.id().toString())).containsExactly(sent);
  }

  /**
   * Through a real session pair, a frame with a byte order mark and white space before its JSON: the side looks at
   * exactly the bytes the frame is then read from, those characters and all, so a side that counts them counts all.
   */
  @Test
  void theSideLooksAtTheVeryBytesAFrameIsReadFromLeadingCharactersAndAll() throws Exception {
    Pair pair = connect();
    UUID id = UUID.randomUUID();
    byte[] bom = {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF};
    byte[] json = ("  \t{\"t\":\"withdraw\",\"id\":\"" + id + "\"}").getBytes(StandardCharsets.UTF_8);
    byte[] whole = new byte[bom.length + json.length];
    System.arraycopy(bom, 0, whole, 0, bom.length);
    System.arraycopy(json, 0, whole, bom.length, json.length);
    sendPlaintext(pair.server(), whole);
    awaitSize(pair.appSide().received, 1);
    assertThat(pair.appSide().received).containsExactly(new Withdraw(id));
    assertThat(lookedAt(pair.appSide(), id.toString())).containsExactly(whole);
    assertThat(pair.app().lastFrameJsonBytes()).isEqualTo(whole.length);
  }

  /** What the side looked at that holds this text. */
  private static List<byte[]> lookedAt(Side side, String text) {
    return side.looked.stream().filter(json -> says(json, text)).toList();
  }

  /**
   * Sends one JSON frame as these very bytes, as a side whose writer puts characters before the JSON would: this
   * library's own writer never does.
   */
  private static void sendPlaintext(Session session, byte[] json) throws Exception {
    sendPlaintext(session, FrameCodec.JSON, json);
  }

  /** Sends one transport message with any kind byte and body, as a side that breaks the protocol would. */
  static void sendPlaintext(Session session, byte kind, byte[] body) throws Exception {
    byte[] plaintext = new byte[body.length + 1];
    plaintext[0] = kind;
    System.arraycopy(body, 0, plaintext, 1, body.length);
    java.lang.reflect.Field lock = Session.class.getDeclaredField("sendLock");
    lock.setAccessible(true);
    java.lang.reflect.Method send = Session.class.getDeclaredMethod("sendEncrypted", byte[].class);
    send.setAccessible(true);
    java.util.concurrent.locks.Lock sendLock = (java.util.concurrent.locks.Lock) lock.get(session);
    sendLock.lock();
    try {
      send.invoke(session, (Object) plaintext);
    } finally {
      sendLock.unlock();
    }
  }

  private static void awaitSize(List<?> list, int size) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
    while (list.size() < size && System.nanoTime() < end) {
      Thread.sleep(10);
    }
    assertThat(list).hasSizeGreaterThanOrEqualTo(size);
  }
}
