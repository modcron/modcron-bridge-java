package com.modcron.bridge.protocol.pairing;

import java.security.GeneralSecurityException;
import java.security.MessageDigest;

/**
 * A fingerprint: a short text naming a side's public key. The first 16 bytes of SHA-256 of the 32-byte public key, as
 * base32 (RFC 4648 alphabet, upper case) without padding: 26 characters.
 */
public final class Fingerprint {
  private static final char[] ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567".toCharArray();
  private static final int BYTES = 16;

  private Fingerprint() {}

  /**
   * Works out a public key's fingerprint.
   *
   * @param publicKey the 32-byte X25519 public key
   * @return its fingerprint
   */
  public static String of(byte[] publicKey) {
    byte[] digest;
    try {
      digest = MessageDigest.getInstance("SHA-256").digest(publicKey);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
    return base32(digest, BYTES);
  }

  private static String base32(byte[] bytes, int length) {
    StringBuilder out = new StringBuilder((length * 8 + 4) / 5);
    int buffer = 0;
    int bits = 0;
    for (int i = 0; i < length; i++) {
      buffer = (buffer << 8) | (bytes[i] & 0xff);
      bits += 8;
      while (bits >= 5) {
        out.append(ALPHABET[(buffer >>> (bits - 5)) & 31]);
        bits -= 5;
      }
    }
    if (bits > 0) {
      out.append(ALPHABET[(buffer << (5 - bits)) & 31]);
    }
    return out.toString();
  }
}
