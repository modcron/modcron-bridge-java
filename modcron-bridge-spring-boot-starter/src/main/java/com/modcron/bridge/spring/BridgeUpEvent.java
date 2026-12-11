package com.modcron.bridge.spring;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.BridgeStatus;
import java.io.Serial;
import org.springframework.context.ApplicationEvent;

/** Published when Modcron connects. */
public class BridgeUpEvent extends ApplicationEvent {
  @Serial private static final long serialVersionUID = 1L;

  /** The status when it happened. */
  private final transient BridgeStatus status;

  /**
   * Makes one.
   *
   * @param bridge the bridge
   * @param status the status now
   */
  public BridgeUpEvent(Bridge bridge, BridgeStatus status) {
    super(bridge);
    this.status = status;
  }

  /** {@return the status when Modcron connected} */
  public BridgeStatus status() {
    return status;
  }
}
