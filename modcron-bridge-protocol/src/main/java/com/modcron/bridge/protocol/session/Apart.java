package com.modcron.bridge.protocol.session;

import java.util.concurrent.Executor;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Runs apart from the thread that asks what may wait for a connection: pings, pongs, closes and dials. A host gives an
 * executor for it, or each task gets an ordinary thread of its own. Not a virtual one: those share a few carrier
 * threads with everything else in the process, and when busy work holds them a ping would wait, and the other side
 * would take this one for gone.
 */
final class Apart {
  private static final Logger LOG = Logger.getLogger(Apart.class.getName());

  /** An ordinary thread for each task. */
  static final Executor EACH_ITS_THREAD =
      task -> Thread.ofPlatform().daemon().name("modcron-bridge").start(task);

  private Apart() {}

  /**
   * Starts a task that may be left out this time.
   *
   * @param executor runs it
   * @param task the task
   * @return false when the executor did not take it: no thread now, or it has stopped
   */
  static boolean start(Executor executor, Runnable task) {
    try {
      executor.execute(task);
      return true;
    } catch (RuntimeException | OutOfMemoryError e) {
      // the error is what Java throws when the system gives no thread
      LOG.log(Level.WARNING, "bridge: no thread for a task now", e);
      return false;
    }
  }

  /**
   * Starts a task that must run: on this thread if the executor does not take it.
   *
   * @param executor runs it
   * @param task the task
   */
  static void startOrRun(Executor executor, Runnable task) {
    if (!start(executor, task)) {
      task.run();
    }
  }
}
