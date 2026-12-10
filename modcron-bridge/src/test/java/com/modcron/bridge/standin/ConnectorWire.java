package com.modcron.bridge.standin;

import com.modcron.bridge.protocol.session.Connector;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import java.net.URI;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Function;

/** A real WebSocket connection with the protocol module's dialler. */
public final class ConnectorWire implements Wire {
  private final URI address;
  private final ScheduledExecutorService scheduler;
  private final Random jitter;
  private final Duration firstBackoff;
  private Connector connector;

  /**
   * Makes a wire.
   *
   * @param address the app's WebSocket address
   * @param scheduler runs the waits
   * @param jitter seeded jitter
   * @param firstBackoff the first wait (the protocol's 1 s, or shorter in tests)
   */
  public ConnectorWire(URI address, ScheduledExecutorService scheduler, Random jitter, Duration firstBackoff) {
    this.address = address;
    this.scheduler = scheduler;
    this.jitter = jitter;
    this.firstBackoff = firstBackoff;
  }

  @Override
  public void start(Function<Link, Session> sessions) {
    connector = new Connector(address, sessions, scheduler, jitter, firstBackoff, firstBackoff.multipliedBy(8));
    connector.start();
  }

  @Override
  public void opened() {
    connector.opened();
  }

  @Override
  public void cut() {
    connector.cut();
  }

  @Override
  public void close() {
    if (connector != null) {
      connector.close();
    }
  }
}
