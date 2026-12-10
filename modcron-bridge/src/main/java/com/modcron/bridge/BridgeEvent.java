package com.modcron.bridge;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares a record as an event the app sends: named and described once. Modcron's Bridge In nodes offer the name in
 * their drop-down, with the description and an example built from the record.
 *
 * <pre>{@code
 * @BridgeEvent(name = "signup", description = "A visitor signed up for updates")
 * public record Signup(String email, String name, Instant at) {}
 * }</pre>
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface BridgeEvent {
  /** {@return the name Modcron addresses it by} */
  String name();

  /** {@return what it is, in words, shown in Modcron} */
  String description();
}
