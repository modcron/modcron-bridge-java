package com.modcron.bridge.protocol.session;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.pairing.PairingCode;
import java.net.URI;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * A side of a bridge that can be loaded with this protocol module or with a released, older one: outside it shows only
 * the JDK's types, and inside it uses nothing that the oldest release it is loaded with does not have.
 */
public final class CompatSide implements AutoCloseable {
  private static final Timing PATIENT = new Timing(Duration.ofSeconds(10), Duration.ofSeconds(30));
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
  private final MemoryPairing pairing;
  private final Hello hello;
  private Connection connection;

  /**
   * Makes a side that is not paired.
   *
   * @param name its name
   * @param server whether it is a server, or else an app
   */
  public CompatSide(String name, boolean server) {
    this.pairing = new MemoryPairing(name);
    this.hello = new Hello(1, server ? Frame.Kind.SERVER : Frame.Kind.APP, name + "-id", name, "test/1", 1L << 20,
        1L << 20, null);
  }

  /** One connection of this side. */
  private static final class Connection implements SessionListener, Link {
    final CountDownLatch started = new CountDownLatch(1);
    final CompletableFuture<String> opened = new CompletableFuture<>();
    final CompletableFuture<String> closed = new CompletableFuture<>();
    final List<String> got = new CopyOnWriteArrayList<>();
    final Consumer<byte[]> out;
    final Consumer<String> closeOut;
    volatile Session session;

    Connection(Consumer<byte[]> out, Consumer<String> closeOut) {
      this.out = out;
      this.closeOut = closeOut;
    }

    @Override
    public CompletableFuture<Void> send(ByteBuffer message) {
      byte[] bytes = new byte[message.remaining()];
      message.get(bytes);
      out.accept(bytes);
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public void close(String reason) {
      closeOut.accept(reason);
    }

    @Override
    public void opened(Session openedSession, Hello other) {
      opened.complete(other.name());
    }

    @Override
    public void frame(Session from, Frame frame) {
      if (frame instanceof Frame.Msg msg) {
        got.add("msg " + msg.to() + " " + msg.payload().get("text").asString() + " " + msg.attachments().size());
      } else if (frame instanceof Frame.Offers offers) {
        got.add("offers " + offers.takes().size());
      } else if (frame instanceof Frame.Ack ack) {
        got.add("ack " + ack.result().wire());
      }
    }

    @Override
    public void chunk(Session from, Chunk chunk) {
      got.add("chunk @" + chunk.offset() + " " + chunk.data().remaining() + " bytes, first " + chunk.data().get(0));
    }

    @Override
    public void closed(Session closedSession, String reason) {
      closed.complete(reason);
    }
  }

  /** {@return a new code of this side, as text} */
  public String makeCode() {
    // the pairing's own clock is fixed: so are the code's 10 minutes
    return pairing.make(URI.create("ws://localhost/modcron-bridge")).text();
  }

  /**
   * Takes a code.
   *
   * @param text the code
   */
  public void paste(String text) {
    pairing.paste(PairingCode.parse(text));
  }

  /**
   * Starts a connection.
   *
   * @param connecting whether this side connects, or else listens
   * @param out gets each WebSocket message
   * @param closeOut told when this side closes the connection
   */
  public void start(boolean connecting, Consumer<byte[]> out, Consumer<String> closeOut) {
    Connection next = new Connection(out, closeOut);
    connection = next;
    SecureRandom random = new SecureRandom();
    next.session = connecting ? Session.connecting(next, pairing, next, hello, PATIENT, scheduler, random)
        : Session.listening(next, pairing, next, hello, PATIENT, scheduler, random);
    next.started.countDown();
  }

  /**
   * A WebSocket message came.
   *
   * @param message the message
   * @throws InterruptedException if interrupted
   */
  public void received(byte[] message) throws InterruptedException {
    Connection now = connection;
    now.started.await();
    now.session.received(ByteBuffer.wrap(message));
  }

  /**
   * The connection closed.
   *
   * @param reason why
   * @throws InterruptedException if interrupted
   */
  public void linkClosed(String reason) throws InterruptedException {
    Connection now = connection;
    now.started.await();
    now.session.linkClosed(reason);
  }

  /**
   * {@return the other side's name, once the session is open}
   *
   * @throws Exception if it does not open
   */
  public String awaitOpened() throws Exception {
    return connection.opened.get(20, TimeUnit.SECONDS);
  }

  /**
   * {@return why the session closed, once it has}
   *
   * @throws Exception if it does not close
   */
  public String awaitClosed() throws Exception {
    return connection.closed.get(20, TimeUnit.SECONDS);
  }

  /** {@return what came on this connection} */
  public List<String> got() {
    return List.copyOf(connection.got);
  }

  /**
   * Sends a message with one attachment in two chunks.
   *
   * @param text what it says; long texts go in several parts
   */
  public void send(String text) {
    UUID id = UUID.randomUUID();
    var payload = FrameCodec.mapper().createObjectNode();
    payload.put("text", text);
    connection.session.send(new Frame.Msg(id, "signup", false, null, payload, Map.of("a", "b"), 3, "trace-1", List.of(),
        List.of(new Frame.AttachmentInfo("cv.pdf", "application/pdf", 70_000, "ab"))));
    connection.session.send(new Chunk(id, 0, 0, ByteBuffer.wrap(filled(40_000, 7))));
    connection.session.send(new Chunk(id, 0, 40_000, ByteBuffer.wrap(filled(30_000, 9))));
  }

  /**
   * Says that this side takes a name.
   *
   * @param name the name
   */
  public void offer(String name) {
    connection.session.send(new Frame.Offers(List.of(new Frame.Take(name, "", false, null)), List.of()));
  }

  /**
   * Sends a message without attachments.
   *
   * @param to the name it is for
   * @param text what it says
   */
  public void sendPlain(String to, String text) {
    var payload = FrameCodec.mapper().createObjectNode();
    payload.put("text", text);
    connection.session.send(new Frame.Msg(UUID.randomUUID(), to, false, null, payload, Map.of(), null, "trace-2",
        List.of(), List.of()));
  }

  private static byte[] filled(int length, int with) {
    byte[] bytes = new byte[length];
    java.util.Arrays.fill(bytes, (byte) with);
    return bytes;
  }

  /**
   * Closes the connection.
   *
   * @param reason why
   */
  public void closeSession(String reason) {
    connection.session.close(reason);
  }

  /**
   * Unpairs, saying so.
   *
   * @param reason why
   */
  public void unpair(String reason) {
    connection.session.closeUnpaired(reason);
    pairing.unpair();
  }

  /** {@return whether the other side answered the unpairing; only for a side of this build} */
  public boolean awaitUnpairingAnswered() throws Exception {
    return connection.session.unpairingAnswered().get(20, TimeUnit.SECONDS);
  }

  /** {@return whether the other side said that it unpaired} */
  public boolean otherSideUnpaired() {
    return connection.session.otherSideUnpaired();
  }

  @Override
  public void close() {
    scheduler.shutdownNow();
  }
}
