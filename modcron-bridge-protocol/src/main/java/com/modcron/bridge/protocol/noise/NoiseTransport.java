package com.modcron.bridge.protocol.noise;

import com.modcron.bridge.protocol.ProtocolViolation;

/**
 * The two ciphers of a finished Noise handshake: one for what this side sends, one for what it receives. Each
 * direction may be used by one thread at a time; the two directions independently.
 */
public final class NoiseTransport {
  /** The largest Noise message, ciphertext and tag included. */
  public static final int MAX_MESSAGE_BYTES = 65_535;

  /** The largest plaintext one transport message can carry. */
  public static final int MAX_PLAINTEXT_BYTES = MAX_MESSAGE_BYTES - CipherState.TAG_BYTES;

  private static final byte[] NO_AD = new byte[0];

  private final CipherState sending;
  private final CipherState receiving;

  NoiseTransport(CipherState sending, CipherState receiving) {
    this.sending = sending;
    this.receiving = receiving;
  }

  /**
   * Encrypts one transport message.
   *
   * @param plaintext at most {@link #MAX_PLAINTEXT_BYTES}
   * @return the transport message
   */
  public byte[] encrypt(byte[] plaintext) {
    if (plaintext.length > MAX_PLAINTEXT_BYTES) {
      throw new IllegalArgumentException("a transport message carries at most 65,519 bytes");
    }
    synchronized (sending) {
      return sending.encryptWithAd(NO_AD, plaintext);
    }
  }

  /**
   * Decrypts one transport message.
   *
   * @param message a transport message from the other side
   * @return its plaintext
   */
  public byte[] decrypt(byte[] message) {
    if (message.length > MAX_MESSAGE_BYTES) {
      throw new ProtocolViolation("a transport message is longer than 65,535 bytes");
    }
    synchronized (receiving) {
      return receiving.decryptWithAd(NO_AD, message);
    }
  }
}
