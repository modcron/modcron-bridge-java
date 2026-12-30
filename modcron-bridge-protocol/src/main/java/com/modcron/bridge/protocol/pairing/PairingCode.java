package com.modcron.bridge.protocol.pairing;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Objects;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * A pairing code: made by one side (the maker), pasted into the other (the paster) once. It carries the listening
 * side's address (when the maker listens), a one-time token and the maker's fingerprint, and is valid for 10 minutes.
 *
 * @param address where the maker listens, or {@code null} when the maker connects
 * @param token the one-time token: 32 random bytes as base64url without padding
 * @param fingerprint the maker's fingerprint
 * @param name the maker's name, for showing
 * @param expires when the code stops being valid
 * @param purpose what the pairing is for
 */
public record PairingCode(URI address, String token, String fingerprint, String name, Instant expires,
    Purpose purpose) {
  /** How long a code is valid. */
  public static final Duration VALID_FOR = Duration.ofMinutes(10);

  private static final int VERSION = 1;
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();
  private static final Base64.Decoder DECODER = Base64.getUrlDecoder();

  /**
   * Checks the parts.
   *
   * @param address where the maker listens, or {@code null}
   * @param token the one-time token
   * @param fingerprint the maker's fingerprint
   * @param name the maker's name
   * @param expires when the code stops being valid
   * @param purpose what the pairing is for
   */
  public PairingCode {
    Objects.requireNonNull(purpose, "purpose");
    if (token == null || token.isBlank() || fingerprint == null || fingerprint.isBlank() || name == null
        || expires == null) {
      throw new IllegalArgumentException("a " + purpose.words().code()
          + " needs a token, a fingerprint, a name and an expiry");
    }
  }

  /**
   * A bridge's code ({@link Purpose#MESSAGES}).
   *
   * @param address where the maker listens, or {@code null}
   * @param token the one-time token
   * @param fingerprint the maker's fingerprint
   * @param name the maker's name
   * @param expires when the code stops being valid
   */
  public PairingCode(URI address, String token, String fingerprint, String name, Instant expires) {
    this(address, token, fingerprint, name, expires, Purpose.MESSAGES);
  }

  /**
   * Makes a new code for a bridge ({@link Purpose#MESSAGES}) with a fresh token.
   *
   * @param address where the maker listens, or {@code null} when the maker connects
   * @param makerPublicKey the maker's public key for this pairing
   * @param name the maker's name
   * @param now the time now
   * @param random where the token comes from
   * @return the new code
   */
  public static PairingCode make(URI address, byte[] makerPublicKey, String name, Instant now, SecureRandom random) {
    return make(Purpose.MESSAGES, address, makerPublicKey, name, now, random);
  }

  /**
   * Makes a new code with a fresh token.
   *
   * @param purpose what the pairing is for
   * @param address where the maker listens, or {@code null} when the maker connects
   * @param makerPublicKey the maker's public key for this pairing
   * @param name the maker's name
   * @param now the time now
   * @param random where the token comes from
   * @return the new code
   */
  public static PairingCode make(Purpose purpose, URI address, byte[] makerPublicKey, String name, Instant now,
      SecureRandom random) {
    byte[] token = new byte[32];
    random.nextBytes(token);
    return new PairingCode(address, ENCODER.encodeToString(token), Fingerprint.of(makerPublicKey), name,
        now.plus(VALID_FOR), purpose);
  }

  /**
   * Reads a pasted code of a bridge ({@link Purpose#MESSAGES}). Spaces and line breaks a person may have pasted with it
   * are ignored.
   *
   * @param text the code as pasted
   * @return the code
   * @throws IllegalArgumentException with words, if it is not a pairing code this side can read
   */
  public static PairingCode parse(String text) {
    return parse(text, Purpose.MESSAGES);
  }

  /**
   * Reads a pasted code of the given purpose; one of another purpose is refused. Spaces and line breaks a person may
   * have pasted with it are ignored.
   *
   * @param text the code as pasted
   * @param purpose what the code must be for
   * @return the code
   * @throws IllegalArgumentException with words, if it is not a code this side can read
   */
  public static PairingCode parse(String text, Purpose purpose) {
    String compact = text == null ? "" : text.replaceAll("\\s+", "");
    String prefix = purpose.codePrefix();
    if (!compact.startsWith(prefix)) {
      // a bridge's code is the one other kind known here
      throw new IllegalArgumentException(compact.startsWith(Purpose.MESSAGES.codePrefix())
          ? "this is a " + Purpose.MESSAGES.words().codeInFull() + ", not a " + purpose.words().codeInFull()
              + " (which starts with \"" + prefix + "\")"
          : "this is not a " + purpose.words().codeInFull() + " (it should start with \"" + prefix + "\")");
    }
    String damaged = "this " + purpose.words().code() + " is damaged: copy it again";
    byte[] decoded;
    try {
      decoded = DECODER.decode(compact.substring(prefix.length()));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(damaged, e);
    }
    try {
      JsonNode json = JSON.readTree(decoded);
      int version = json.path("v").asInt(-1);
      if (version != VERSION) {
        throw new IllegalArgumentException("this " + purpose.words().code() + " is of version " + version + "; this side reads "
            + VERSION);
      }
      String address = json.path("address").asString(null);
      return new PairingCode(address == null ? null : URI.create(address), json.path("token").asString(null),
          json.path("fingerprint").asString(null), json.path("name").asString(""),
          Instant.parse(json.path("expires").asString("")), purpose);
    } catch (JacksonException | java.time.format.DateTimeParseException e) {
      throw new IllegalArgumentException(damaged, e);
    }
  }

  /** {@return the code as text, to show and to paste} */
  public String text() {
    ObjectNode json = JSON.createObjectNode();
    json.put("v", VERSION);
    if (address != null) {
      json.put("address", address.toString());
    }
    json.put("token", token);
    json.put("fingerprint", fingerprint);
    json.put("name", name);
    json.put("expires", expires.toString());
    return purpose.codePrefix() + ENCODER.encodeToString(JSON.writeValueAsBytes(json));
  }

  /**
   * Tells whether the code has expired.
   *
   * @param now the time now
   * @return whether {@code now} is past {@link #expires()}
   */
  public boolean isExpired(Instant now) {
    return now.isAfter(expires);
  }

  /**
   * Compares a token with this code's, in time that does not depend on where they differ.
   *
   * @param otherToken the token received
   * @return whether it is this code's token
   */
  public boolean tokenMatches(String otherToken) {
    return otherToken != null && MessageDigest.isEqual(token.getBytes(StandardCharsets.US_ASCII),
        otherToken.getBytes(StandardCharsets.US_ASCII));
  }

  @Override
  public String toString() {
    return "PairingCode[" + name + ", fingerprint " + fingerprint + ", expires " + expires + "]";
  }
}
