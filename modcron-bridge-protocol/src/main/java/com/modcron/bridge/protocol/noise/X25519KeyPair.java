package com.modcron.bridge.protocol.noise;

import java.math.BigInteger;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.SecureRandom;
import java.security.spec.NamedParameterSpec;
import java.security.spec.XECPrivateKeySpec;
import java.security.spec.XECPublicKeySpec;
import java.util.Arrays;
import java.util.HexFormat;
import javax.crypto.KeyAgreement;

/**
 * An X25519 key pair as raw 32-byte values (RFC 7748), built on the JDK's own X25519. The public key is the
 * u-coordinate, little-endian.
 */
public final class X25519KeyPair {
  /** Length in bytes of keys and of a Diffie-Hellman result. */
  public static final int KEY_BYTES = 32;

  private static final byte[] BASE_POINT = basePoint();

  private final byte[] privateKey;
  private final byte[] publicKey;

  private X25519KeyPair(byte[] privateKey, byte[] publicKey) {
    this.privateKey = privateKey.clone();
    this.publicKey = publicKey;
  }

  /**
   * Makes a new key pair from a strong random source.
   *
   * @param random where the private key comes from
   * @return the new key pair
   */
  public static X25519KeyPair generate(SecureRandom random) {
    byte[] secret = new byte[KEY_BYTES];
    random.nextBytes(secret);
    return fromPrivateKey(secret);
  }

  /**
   * Rebuilds a key pair from its private key.
   *
   * @param privateKey the 32-byte private scalar
   * @return the key pair, with its public key worked out
   */
  public static X25519KeyPair fromPrivateKey(byte[] privateKey) {
    requireKeyLength(privateKey);
    return new X25519KeyPair(privateKey, agree(privateKey, BASE_POINT));
  }

  /**
   * Diffie-Hellman with another side's public key.
   *
   * @param otherPublicKey the other side's 32-byte public key
   * @return the 32-byte shared secret
   */
  public byte[] agreeWith(byte[] otherPublicKey) {
    return agree(privateKey, otherPublicKey);
  }

  /** {@return a copy of the 32-byte private scalar} */
  public byte[] privateKey() {
    return privateKey.clone();
  }

  /** {@return a copy of the 32-byte public key} */
  public byte[] publicKey() {
    return publicKey.clone();
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof X25519KeyPair that
        && Arrays.equals(privateKey, that.privateKey)
        && Arrays.equals(publicKey, that.publicKey);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(publicKey);
  }

  @Override
  public String toString() {
    return "X25519KeyPair[public " + HexFormat.of().formatHex(publicKey) + "]";
  }

  private static byte[] agree(byte[] privateKey, byte[] publicKey) {
    requireKeyLength(publicKey);
    try {
      KeyFactory factory = KeyFactory.getInstance("XDH");
      var priv = factory.generatePrivate(new XECPrivateKeySpec(NamedParameterSpec.X25519, privateKey.clone()));
      var pub = factory.generatePublic(new XECPublicKeySpec(NamedParameterSpec.X25519, decodeU(publicKey)));
      KeyAgreement agreement = KeyAgreement.getInstance("XDH");
      agreement.init(priv);
      agreement.doPhase(pub, true);
      return agreement.generateSecret();
    } catch (GeneralSecurityException e) {
      throw new IllegalArgumentException("X25519 failed: " + e.getMessage(), e);
    }
  }

  /** RFC 7748: little-endian, the top bit of the last byte masked. */
  private static BigInteger decodeU(byte[] u) {
    byte[] bigEndian = new byte[KEY_BYTES];
    for (int i = 0; i < KEY_BYTES; i++) {
      bigEndian[i] = u[KEY_BYTES - 1 - i];
    }
    bigEndian[0] &= 0x7f;
    return new BigInteger(1, bigEndian);
  }

  private static byte[] basePoint() {
    byte[] nine = new byte[KEY_BYTES];
    nine[0] = 9;
    return nine;
  }

  private static void requireKeyLength(byte[] key) {
    if (key == null || key.length != KEY_BYTES) {
      throw new IllegalArgumentException("an X25519 key has 32 bytes");
    }
  }
}
