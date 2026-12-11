package com.modcron.bridge;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares a method as the handler of a name the app takes: Modcron's Bridge Out and Bridge Call nodes reach it. It
 * takes at most one request parameter (read from the message's JSON payload) and optionally a {@link BridgeContext}.
 * Its return value is the answer to a Bridge Call; {@code void} for messages that need none. If it throws, its words go
 * back to the node's error output.
 *
 * <p>The message is acknowledged once the handler returns. A handler may see a message again after a crash, with the
 * same {@link BridgeContext#messageId()}: make it safe to repeat, or check the id. (A crash during the handler, or just
 * after it returned and before its acknowledgement was on disk, makes Modcron send that one message again; at most the
 * message in hand per name.)
 *
 * <pre>{@code
 * @BridgeHandler(name = "create-invite", description = "Makes an invite link for an email address")
 * public InviteLink createInvite(InviteRequest request) { ... }
 * }</pre>
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface BridgeHandler {
  /** {@return the name Modcron addresses it by} */
  String name();

  /** {@return what it does, in words, shown in Modcron} */
  String description();
}
