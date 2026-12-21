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
  private final Timing timing = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));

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
    serverSide.opened.get(5, TimeUnit.SECONDS);
    appSide.opened.get(5, TimeUnit.SECONDS);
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
    assertThat(pair.appSide().closed.get(5, TimeUnit.SECONDS)).isEqualTo(words);
    assertThat(pair.serverSide().closed.get(5, TimeUnit.SECONDS)).isEqualTo(words);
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
    assertThat(pair.appSide().looked.getLast()).isEqualTo(sent);
    assertThat(pair.app().lastFrameJsonBytes()).isEqualTo(sent.length);
  }

  private static void awaitSize(List<?> list, int size) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (list.size() < size && System.nanoTime() < end) {
      Thread.sleep(10);
    }
    assertThat(list).hasSizeGreaterThanOrEqualTo(size);
  }
}
