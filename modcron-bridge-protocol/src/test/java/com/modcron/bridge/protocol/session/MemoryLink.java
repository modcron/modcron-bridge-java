package com.modcron.bridge.protocol.session;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Two ends of an in-memory connection; each end delivers to the other in order on its own thread. */
final class MemoryLink implements Link {
  private final ExecutorService delivery = Executors.newSingleThreadExecutor();
  private final CountDownLatch farKnown = new CountDownLatch(1);
  private volatile Session far;
  private volatile MemoryLink other;
  private volatile boolean closed;
  volatile Consumer<ByteBuffer> tap = b -> {};
  volatile boolean muted;
  /** When set, sends never complete: a peer that has stopped reading, with every buffer full. */
  volatile boolean stuck;
  /** Told when a send gets stuck. */
  volatile Runnable onStuckSend = () -> {};
  /** When set, the far end hears nothing more from this end, its close neither: a machine that is gone. */
  volatile boolean gone;
  /**
   * How many messages may wait for the far reader before a send waits too, as on a network whose buffers are full; the
   * send completes once the far reader has begun one more.
   */
  volatile int room = Integer.MAX_VALUE;
  private int waiting;
  private final java.util.ArrayDeque<CompletableFuture<Void>> held = new java.util.ArrayDeque<>();

  static MemoryLink[] pair() {
    MemoryLink a = new MemoryLink();
    MemoryLink b = new MemoryLink();
    a.other = b;
    b.other = a;
    return new MemoryLink[] {a, b};
  }

  private MemoryLink() {
    // a connecting session sends its first message while it is being made, so the answer can come back before the test
    // can name that session here: what is sent waits until it is known, as Connector keeps what arrives early
    delivery.execute(this::awaitFar);
  }

  /** The session at the far end of this link: what this end sends goes to it, also what was sent before this call. */
  void deliverTo(Session session) {
    this.far = session;
    farKnown.countDown();
  }

  /** What this end has sent and sends arrives this much later, as on a network that stalls. */
  void stall(java.time.Duration forThisLong) {
    delivery.execute(() -> {
      try {
        Thread.sleep(forThisLong.toMillis());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
  }

  private void awaitFar() {
    try {
      if (!farKnown.await(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("no far session within 10 s");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public CompletableFuture<Void> send(ByteBuffer message) {
    if (closed) {
      return CompletableFuture.failedFuture(new IllegalStateException("closed"));
    }
    if (stuck) {
      onStuckSend.run();
      return new CompletableFuture<>();
    }
    ByteBuffer copy = ByteBuffer.allocate(message.remaining()).put(message).flip();
    tap.accept(copy.duplicate());
    CompletableFuture<Void> sent = new CompletableFuture<>();
    boolean roomLeft;
    synchronized (held) {
      waiting++;
      roomLeft = waiting <= room;
      if (!roomLeft) {
        held.add(sent);
      }
    }
    if (roomLeft) {
      sent.complete(null);
    }
    try {
      delivery.execute(() -> {
        CompletableFuture<Void> next;
        synchronized (held) {
          waiting--;
          next = held.poll();
        }
        if (next != null) {
          next.complete(null);
        }
        Session target = far;
        if (target != null && !other.closed && !muted && !gone) {
          target.received(copy);
        }
      });
    } catch (java.util.concurrent.RejectedExecutionException e) {
      return CompletableFuture.failedFuture(new IllegalStateException("closed", e));
    }
    return sent;
  }

  @Override
  public void close(String reason) {
    if (closed) {
      return;
    }
    closed = true;
    delivery.execute(() -> {
      Session target = far;
      if (target != null && !gone) {
        target.linkClosed(reason);
      }
    });
    delivery.shutdown();
  }
}
