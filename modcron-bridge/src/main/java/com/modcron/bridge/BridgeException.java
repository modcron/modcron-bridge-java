package com.modcron.bridge;

import java.io.Serial;

/** Something the bridge could not do, in words. */
public abstract sealed class BridgeException extends RuntimeException
    permits BridgeOffline, BridgeTimedOut, BridgeRefused, BridgeOutboxFull {
  @Serial private static final long serialVersionUID = 1L;

  BridgeException(String words) {
    super(words);
  }
}
