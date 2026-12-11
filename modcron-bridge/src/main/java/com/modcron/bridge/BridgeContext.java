package com.modcron.bridge;

import com.modcron.bridge.protocol.Frame.Hop;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** What a handler may know about the message it is handling, besides its payload. */
public interface BridgeContext {
  /** {@return the message id: the same when Modcron sends the message again} */
  UUID messageId();

  /** {@return the name the message was sent to} */
  String name();

  /** {@return whether the sender waits for an answer} */
  boolean isCall();

  /** {@return for a call, when the caller stops waiting (as this side counts it)} */
  Optional<Instant> deadline();

  /** {@return the trace id, the same on every side the message passes} */
  String traceId();

  /** {@return the message's tags, as Modcron set them (a tag without a value is {@code ""})} */
  Map<String, String> tags();

  /**
   * {@return the message's priority: 0 (most urgent) to 9, 5 when none was given} Carried for the handler to use; the
   * bridge hands messages to a name in order whatever their priority.
   */
  int priority();

  /** {@return where the message has been, origin first} */
  List<Hop> history();

  /** {@return the message's attachments, on disk while the handler runs} */
  List<ReceivedAttachment> attachments();
}
