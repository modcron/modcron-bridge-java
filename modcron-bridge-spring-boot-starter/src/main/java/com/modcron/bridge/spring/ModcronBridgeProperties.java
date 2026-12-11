package com.modcron.bridge.spring;

import com.modcron.bridge.Bridge;
import java.net.URI;
import java.nio.file.Path;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The bridge's settings, {@code modcron.bridge.*}.
 *
 * @param name the app's name, as Modcron shows it (required)
 * @param path where the app listens for Modcron's WebSocket, on its own port
 * @param dataDir the folder for the outbox, the ids seen and the keys
 * @param address the address Modcron reaches the app at, put in pairing codes (default: worked out from the admin
 *     page's request, {@code wss://<host><path>})
 * @param adminPath where the pairing page is served; the app must put it behind its admin login and declare a
 *     {@link ModcronBridgeAdmin} bean that says who may use it
 * @param pairWith a pairing code made in Modcron, to pair by setting instead of the pairing page (taken once)
 * @param maxMessageBytes the largest message the app takes
 * @param windowBytes the window the app asks for
 * @param outbox the outbox's bounds
 */
@ConfigurationProperties("modcron.bridge")
public record ModcronBridgeProperties(
    String name,
    @DefaultValue("/modcron-bridge") String path,
    @DefaultValue("data/bridge") Path dataDir,
    URI address,
    @DefaultValue("/admin/modcron-bridge") String adminPath,
    String pairWith,
    @DefaultValue("" + Bridge.DEFAULT_MAX_MESSAGE_BYTES) long maxMessageBytes,
    @DefaultValue("" + Bridge.DEFAULT_WINDOW_BYTES) long windowBytes,
    @DefaultValue Outbox outbox) {

  /**
   * The outbox's bounds.
   *
   * @param maxMessages most events waiting
   * @param maxBytes most bytes waiting
   */
  public record Outbox(
      @DefaultValue("" + Bridge.DEFAULT_OUTBOX_MESSAGES) int maxMessages,
      @DefaultValue("" + Bridge.DEFAULT_OUTBOX_BYTES) long maxBytes) {}
}
