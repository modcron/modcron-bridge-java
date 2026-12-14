package com.modcron.bridge.protocol.pairing;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;

/**
 * What a maker keeps of the last code it spent or replaced: a digest of the token, never the token. It is kept for
 * {@link #KEPT_FOR} or until another code is spent or replaced, and lets the maker tell "this code was used" from "this
 * is not a code I issued".
 *
 * @param digest base64 of the SHA-256 of the token
 * @param at when the code was spent or replaced
 */
public record SpentCode(String digest, Instant at) {
  /** How long a spent code is remembered. */
  public static final Duration KEPT_FOR = Duration.ofHours(24);

  /**
   * Remembers a code.
   *
   * @param code the code that was spent or replaced
   * @param now when
   * @return what to keep
   */
  public static SpentCode of(PairingCode code, Instant now) {
    return ofToken(code.token(), now);
  }

  /**
   * Remembers a code by its token.
   *
   * @param token the token of the code that was spent or replaced
   * @param now when
   * @return what to keep
   */
  public static SpentCode ofToken(String token, Instant now) {
    return new SpentCode(digestOf(token), now);
  }

  /**
   * Tells whether this side still remembers the code.
   *
   * @param now the time now
   * @return whether it is within {@link #KEPT_FOR} of when it was spent
   */
  public boolean isKept(Instant now) {
    return now.isBefore(at.plus(KEPT_FOR));
  }

  /**
   * Tells whether a token is that of this code, in time that does not depend on where they differ.
   *
   * @param token the token received, or null
   * @param now the time now
   * @return whether the code is still remembered and the token is its token
   */
  public boolean matches(String token, Instant now) {
    return token != null && isKept(now) && MessageDigest.isEqual(
        digest.getBytes(StandardCharsets.US_ASCII), digestOf(token).getBytes(StandardCharsets.US_ASCII));
  }

  private static String digestOf(String token) {
    try {
      return Base64.getEncoder().encodeToString(
          MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.US_ASCII)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
