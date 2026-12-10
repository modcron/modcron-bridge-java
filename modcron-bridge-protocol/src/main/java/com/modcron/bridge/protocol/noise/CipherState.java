package com.modcron.bridge.protocol.noise;

import com.modcron.bridge.protocol.ProtocolViolation;
import java.security.GeneralSecurityException;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * A Noise CipherState for ChaChaPoly: a key and a counting nonce. Not safe for use by several threads at once.
 */
public final class CipherState {
  /** Bytes the authentication tag adds to every encrypted message. */
  public static final int TAG_BYTES = 16;

  private final SecretKeySpec key;
  private final Cipher cipher;
  private long nonce;

  CipherState(byte[] key) {
    this.key = key == null ? null : new SecretKeySpec(key, "ChaCha20");
    try {
      this.cipher = Cipher.getInstance("ChaCha20-Poly1305");
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("this Java has no ChaCha20-Poly1305", e);
    }
  }

  /** {@return whether a key is set (before the first DH of a handshake it is not, and nothing is encrypted)} */
  public boolean hasKey() {
    return key != null;
  }

  /**
   * Encrypts and authenticates.
   *
   * @param associatedData authenticated, not encrypted
   * @param plaintext what to encrypt
   * @return the ciphertext followed by the 16-byte tag, or the plaintext itself when no key is set
   */
  public byte[] encryptWithAd(byte[] associatedData, byte[] plaintext) {
    if (key == null) {
      return plaintext.clone();
    }
    try {
      cipher.init(Cipher.ENCRYPT_MODE, key, nextNonce());
      cipher.updateAAD(associatedData);
      return cipher.doFinal(plaintext);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("encryption failed", e);
    }
  }

  /**
   * Checks and decrypts.
   *
   * @param associatedData the associated data it was encrypted with
   * @param ciphertext the ciphertext and its tag
   * @return the plaintext
   * @throws ProtocolViolation if it does not authenticate
   */
  public byte[] decryptWithAd(byte[] associatedData, byte[] ciphertext) {
    if (key == null) {
      return ciphertext.clone();
    }
    if (ciphertext.length < TAG_BYTES) {
      throw new ProtocolViolation("an encrypted message is shorter than its tag");
    }
    try {
      cipher.init(Cipher.DECRYPT_MODE, key, nextNonce());
      cipher.updateAAD(associatedData);
      return cipher.doFinal(ciphertext);
    } catch (AEADBadTagException e) {
      throw new ProtocolViolation("a message did not decrypt: it was changed, replayed or sent with another key", e);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("decryption failed", e);
    }
  }

  private IvParameterSpec nextNonce() {
    if (nonce == -1L) {
      throw new ProtocolViolation("the nonce ran out: the connection must be made again");
    }
    byte[] iv = new byte[12];
    long n = nonce++;
    for (int i = 0; i < 8; i++) {
      iv[4 + i] = (byte) (n >>> (8 * i));
    }
    return new IvParameterSpec(iv);
  }

  @Override
  public String toString() {
    return "CipherState[" + (key == null ? "no key" : "key set") + ", nonce " + Long.toUnsignedString(nonce) + "]";
  }
}
