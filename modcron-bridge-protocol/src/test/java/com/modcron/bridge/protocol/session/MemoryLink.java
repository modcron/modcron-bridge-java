package com.modcron.bridge.protocol.session;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

/** Two ends of an in-memory connection; each end delivers to the other in order on its own thread. */
final class MemoryLink implements Link {
  private final ExecutorService delivery = Executors.newSingleThreadExecutor();
  private volatile Session far;
  private volatile MemoryLink other;
  private volatile boolean closed;
  volatile Consumer<ByteBuffer> tap = b -> {};
  volatile boolean muted;
  /** When set, sends never complete: a peer that has stopped reading, with every buffer full. */
  volatile boolean stuck;

  static MemoryLink[] pair() {
    MemoryLink a = new MemoryLink();
    MemoryLink b = new MemoryLink();
    a.other = b;
    b.other = a;
    return new MemoryLink[] {a, b};
  }

  /** The session at the far end of this link: what this end sends goes to it. */
  void deliverTo(Session session) {
    this.far = session;
  }

  @Override
  public CompletableFuture<Void> send(ByteBuffer message) {
    if (closed) {
      return CompletableFuture.failedFuture(new IllegalStateException("closed"));
    }
    if (stuck) {
      return new CompletableFuture<>();
    }
    ByteBuffer copy = ByteBuffer.allocate(message.remaining()).put(message).flip();
    tap.accept(copy.duplicate());
    delivery.execute(() -> {
      Session target = far;
      if (target != null && !other.closed && !muted) {
        target.received(copy);
      }
    });
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public void close(String reason) {
    if (closed) {
      return;
    }
    closed = true;
    delivery.execute(() -> {
      Session target = far;
      if (target != null) {
        target.linkClosed(reason);
      }
    });
    delivery.shutdown();
  }
}
