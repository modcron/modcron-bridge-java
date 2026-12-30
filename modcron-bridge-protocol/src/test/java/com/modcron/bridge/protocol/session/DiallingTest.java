package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** What a host learns from dialling: why an opening failed, and one dial that is not tried again. */
class DiallingTest {
  private static final URI ADDRESS = URI.create("wss://example.invalid/modcron-bridge");
  private static final Timing PATIENT = new Timing(Duration.ofSeconds(10), Duration.ofSeconds(30));
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final HostDialler dialler = new HostDialler();

  @AfterEach
  void stop() {
    scheduler.shutdownNow();
  }

  /** A host's dialler, settled by the test. */
  private static final class HostDialler implements Dialler {
    final List<CompletableFuture<Link>> dials = new CopyOnWriteArrayList<>();
    final List<Inbound> inbounds = new CopyOnWriteArrayList<>();
    final AtomicBoolean closed = new AtomicBoolean();

    @Override
    public CompletableFuture<Link> dial(URI address, Duration openTimeout, Inbound inbound) {
      CompletableFuture<Link> dial = new CompletableFuture<>();
      inbounds.add(inbound);
      dials.add(dial);
      return dial;
    }

    @Override
    public void close() {
      closed.set(true);
    }
  }

  private static final class OpenLink implements Link {
    final List<ByteBuffer> sent = new CopyOnWriteArrayList<>();
    final List<String> closes = new CopyOnWriteArrayList<>();

    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      sent.add(message);
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public void close(String reason) {
      closes.add(reason);
    }
  }

  private static final class Quiet implements SessionListener {
    final CompletableFuture<String> closed = new CompletableFuture<>();

    @Override
    public void opened(Session session, Hello other) {}

    @Override
    public void frame(Session session, Frame frame) {}

    @Override
    public void chunk(Session session, Chunk chunk) {}

    @Override
    public void closed(Session session, String reason) {
      closed.complete(reason);
    }
  }

  private Session start(Link link, SessionListener listener) {
    return Session.connecting(link, new MemoryPairing("modcron-1"), listener,
        SessionTest.hello("modcron-1", Kind.SERVER, 1), PATIENT, scheduler, new SecureRandom());
  }

  @Test
  void aConnectorSaysWhyEachOpeningFailedAndTriesAgain() throws Exception {
    List<Throwable> causes = new CopyOnWriteArrayList<>();
    Connector connector = new Connector(ADDRESS, link -> start(link, new Quiet()), scheduler, new Random(1), dialler,
        Duration.ofMillis(10), Duration.ofMillis(20), Duration.ofSeconds(5)).onDialFailed(causes::add);
    connector.start();
    IOException first = new IOException("refused");
    awaitCount(dialler.dials, 1);
    dialler.dials.getFirst().completeExceptionally(first);
    awaitCount(dialler.dials, 2);
    IOException second = new IOException("no such host");
    dialler.dials.get(1).completeExceptionally(second);
    awaitCount(dialler.dials, 3);
    assertThat(causes).containsExactly(first, second);
    connector.close();
    assertThat(dialler.dials.get(2)).isCancelled();
    assertThat(causes).as("a dial given up by close() is no failure").hasSize(2);
  }

  @Test
  void theJdkDiallersFailureIsHandedOnWithItsCause() throws Exception {
    int nobody;
    try (ServerSocket free = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      nobody = free.getLocalPort();
    }
    try (Dialler jdk = Dialler.jdk()) {
      CompletableFuture<Session> dial = Connector.once(URI.create("ws://127.0.0.1:" + nobody + "/x"),
          link -> start(link, new Quiet()), scheduler, jdk);
      assertThatThrownBy(() -> dial.get(20, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
          .hasCauseInstanceOf(IOException.class);
    }
  }

  @Test
  void aCloseWhileTheSessionStartsClosesThatSessionToo() throws Exception {
    CountDownLatch starting = new CountDownLatch(1);
    CountDownLatch goOn = new CountDownLatch(1);
    CompletableFuture<Session> started = new CompletableFuture<>();
    Quiet told = new Quiet();
    Connector connector = new Connector(ADDRESS, link -> {
      starting.countDown();
      await(goOn);
      Session session = start(link, told);
      started.complete(session);
      return session;
    }, scheduler, new Random(1), dialler);
    connector.start();
    awaitCount(dialler.dials, 1);
    OpenLink link = new OpenLink();
    Thread.ofPlatform().daemon().start(() -> dialler.dials.getFirst().complete(link));
    await(starting);
    connector.close();
    goOn.countDown();
    Session session = started.get(10, TimeUnit.SECONDS);
    assertThat(told.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the other side stopped");
    assertThat(session.isClosed()).isTrue();
    assertThat(link.closes).containsExactly("the other side stopped");
  }

  @Test
  void oneDialThatFailsSaysWhyAndIsNotTriedAgain() throws Exception {
    IOException refused = new IOException("refused");
    CompletableFuture<Session> dial = Connector.once(ADDRESS, link -> start(link, new Quiet()), scheduler, dialler);
    dialler.dials.getFirst().completeExceptionally(refused);
    assertThatThrownBy(() -> dial.get(10, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class).cause()
        .isSameAs(refused);
    // longer than a connector's first wait with its jitter
    Thread.sleep(1_500);
    assertThat(dialler.dials).hasSize(1);
    assertThat(dialler.closed).as("the dialler serves other dials").isFalse();
  }

  @Test
  void oneDialGivesItsSessionAndItsEndIsNotDialledAgain() throws Exception {
    OpenLink link = new OpenLink();
    Quiet told = new Quiet();
    CompletableFuture<Session> dial = Connector.once(ADDRESS, l -> start(l, told), scheduler, dialler);
    dialler.dials.getFirst().complete(link);
    Session session = dial.get(10, TimeUnit.SECONDS);
    assertThat(link.sent).as("the first handshake message").hasSize(1);
    dialler.inbounds.getFirst().ended("gone");
    assertThat(told.closed.get(10, TimeUnit.SECONDS)).isEqualTo("the connection closed: gone");
    assertThat(session.isClosed()).isTrue();
    Thread.sleep(1_500);
    assertThat(dialler.dials).hasSize(1);
  }

  @Test
  void oneDialThatIsCancelledGivesTheOpeningUp() {
    CompletableFuture<Session> dial = Connector.once(ADDRESS, link -> start(link, new Quiet()), scheduler, dialler);
    dial.cancel(true);
    assertThat(dialler.dials.getFirst()).isCancelled();
  }

  private static void await(CountDownLatch latch) {
    try {
      assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void awaitCount(List<?> list, int count) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (list.size() < count && System.nanoTime() < end) {
      Thread.sleep(5);
    }
    assertThat(list).hasSizeGreaterThanOrEqualTo(count);
  }
}
