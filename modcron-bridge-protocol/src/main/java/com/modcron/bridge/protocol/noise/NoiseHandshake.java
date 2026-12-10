package com.modcron.bridge.protocol.noise;

import com.modcron.bridge.protocol.ProtocolViolation;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.function.Supplier;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * The Noise handshake {@code Noise_XX_25519_ChaChaPoly_SHA256} (Noise Protocol Framework, revision 34): three
 * messages, after which both sides know each other's static public key and hold a {@link NoiseTransport}.
 *
 * <pre>
 *   initiator → e
 *   responder → e, ee, s, es
 *   initiator → s, se
 * </pre>
 *
 * <p>Not safe for use by several threads at once.
 */
public final class NoiseHandshake {
  /** The full Noise protocol name. */
  public static final String PROTOCOL_NAME = "Noise_XX_25519_ChaChaPoly_SHA256";

  private static final int HASH_BYTES = 32;
  private static final int KEY = X25519KeyPair.KEY_BYTES;

  private final boolean initiator;
  private final X25519KeyPair staticKeys;
  private final Supplier<X25519KeyPair> ephemeralSource;
  private X25519KeyPair ephemeral;
  private byte[] remoteEphemeral;
  private byte[] remoteStatic;
  private byte[] chainingKey;
  private byte[] hash;
  private CipherState cipher = new CipherState(null);
  private int step;

  private NoiseHandshake(
      boolean initiator, byte[] prologue, X25519KeyPair staticKeys, Supplier<X25519KeyPair> ephemeralSource) {
    this.initiator = initiator;
    this.staticKeys = staticKeys;
    this.ephemeralSource = ephemeralSource;
    byte[] name = PROTOCOL_NAME.getBytes(StandardCharsets.US_ASCII);
    this.hash = name.length <= HASH_BYTES ? Arrays.copyOf(name, HASH_BYTES) : sha256(name);
    this.chainingKey = hash.clone();
    mixHash(prologue);
  }

  /**
   * Starts a handshake as the side that connects.
   *
   * @param prologue bytes both sides must agree on
   * @param staticKeys this side's long-lived key pair
   * @param random where the ephemeral key comes from
   * @return the handshake, ready for {@link #writeMessage(byte[])}
   */
  public static NoiseHandshake initiator(byte[] prologue, X25519KeyPair staticKeys, SecureRandom random) {
    return new NoiseHandshake(true, prologue, staticKeys, () -> X25519KeyPair.generate(random));
  }

  /**
   * Starts a handshake as the side that listens.
   *
   * @param prologue bytes both sides must agree on
   * @param staticKeys this side's long-lived key pair
   * @param random where the ephemeral key comes from
   * @return the handshake, ready for {@link #readMessage(byte[])}
   */
  public static NoiseHandshake responder(byte[] prologue, X25519KeyPair staticKeys, SecureRandom random) {
    return new NoiseHandshake(false, prologue, staticKeys, () -> X25519KeyPair.generate(random));
  }

  /**
   * Starts a handshake with a given ephemeral key, as the published test vectors need. Never use a fixed ephemeral
   * key on a real connection.
   *
   * @param initiator whether this side connects
   * @param prologue bytes both sides must agree on
   * @param staticKeys this side's long-lived key pair
   * @param ephemeral the ephemeral key pair to use
   * @return the handshake
   */
  public static NoiseHandshake withEphemeral(
      boolean initiator, byte[] prologue, X25519KeyPair staticKeys, X25519KeyPair ephemeral) {
    return new NoiseHandshake(initiator, prologue, staticKeys, () -> ephemeral);
  }

  /** {@return whether it is this side's turn to write} */
  public boolean isMyTurn() {
    return step < 3 && (step % 2 == 0) == initiator;
  }

  /** {@return whether all three messages have passed} */
  public boolean isComplete() {
    return step == 3;
  }

  /**
   * Writes this side's next handshake message.
   *
   * @param payload the payload to carry (the bridge sends none)
   * @return the message to send
   */
  public byte[] writeMessage(byte[] payload) {
    if (!isMyTurn()) {
      throw new IllegalStateException("not this side's turn to write in the handshake");
    }
    Buffer out = new Buffer();
    switch (step) {
      case 0 -> writeEphemeral(out);
      case 1 -> {
        writeEphemeral(out);
        mixKey(ephemeral.agreeWith(remoteEphemeral));
        out.put(encryptAndHash(staticKeys.publicKey()));
        mixKey(staticKeys.agreeWith(remoteEphemeral));
      }
      case 2 -> {
        out.put(encryptAndHash(staticKeys.publicKey()));
        mixKey(staticKeys.agreeWith(remoteEphemeral));
      }
      default -> throw new IllegalStateException("handshake already complete");
    }
    out.put(encryptAndHash(payload));
    step++;
    return out.bytes();
  }

  /**
   * Reads the other side's next handshake message.
   *
   * @param message the message received
   * @return its payload
   * @throws ProtocolViolation if it is malformed or does not authenticate
   */
  public byte[] readMessage(byte[] message) {
    if (isMyTurn() || isComplete()) {
      throw new ProtocolViolation("a handshake message came out of turn");
    }
    int pos = 0;
    switch (step) {
      case 0 -> pos = readEphemeral(message, pos);
      case 1 -> {
        pos = readEphemeral(message, pos);
        mixKey(ephemeral.agreeWith(remoteEphemeral));
        pos = readStatic(message, pos);
        mixKey(ephemeral.agreeWith(remoteStatic));
      }
      case 2 -> {
        pos = readStatic(message, pos);
        mixKey(ephemeral.agreeWith(remoteStatic));
      }
      default -> throw new IllegalStateException("handshake already complete");
    }
    byte[] payload = decryptAndHash(Arrays.copyOfRange(message, pos, message.length));
    step++;
    return payload;
  }

  /** {@return the other side's static public key, once received (after the second message for the initiator, the third for the responder)} */
  public byte[] remoteStaticKey() {
    if (remoteStatic == null) {
      throw new IllegalStateException("the other side's static key has not arrived yet");
    }
    return remoteStatic.clone();
  }

  /** {@return the handshake hash: the same on both sides once complete} */
  public byte[] handshakeHash() {
    return hash.clone();
  }

  /**
   * Splits into the two transport ciphers.
   *
   * @return the transport for this side
   */
  public NoiseTransport split() {
    if (!isComplete()) {
      throw new IllegalStateException("the handshake is not complete");
    }
    byte[][] keys = hkdf(chainingKey, new byte[0]);
    CipherState first = new CipherState(keys[0]);
    CipherState second = new CipherState(keys[1]);
    return initiator ? new NoiseTransport(first, second) : new NoiseTransport(second, first);
  }

  private void writeEphemeral(Buffer out) {
    ephemeral = ephemeralSource.get();
    byte[] pub = ephemeral.publicKey();
    out.put(pub);
    mixHash(pub);
  }

  private int readEphemeral(byte[] message, int pos) {
    if (message.length < pos + KEY) {
      throw new ProtocolViolation("a handshake message is too short");
    }
    remoteEphemeral = Arrays.copyOfRange(message, pos, pos + KEY);
    mixHash(remoteEphemeral);
    return pos + KEY;
  }

  private int readStatic(byte[] message, int pos) {
    int length = KEY + (cipher.hasKey() ? CipherState.TAG_BYTES : 0);
    if (message.length < pos + length) {
      throw new ProtocolViolation("a handshake message is too short");
    }
    remoteStatic = decryptAndHash(Arrays.copyOfRange(message, pos, pos + length));
    return pos + length;
  }

  private void mixHash(byte[] data) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(hash);
      digest.update(data);
      hash = digest.digest();
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private void mixKey(byte[] inputKeyMaterial) {
    byte[][] out = hkdf(chainingKey, inputKeyMaterial);
    chainingKey = out[0];
    cipher = new CipherState(out[1]);
  }

  private byte[] encryptAndHash(byte[] plaintext) {
    byte[] ciphertext = cipher.encryptWithAd(hash, plaintext);
    mixHash(ciphertext);
    return ciphertext;
  }

  private byte[] decryptAndHash(byte[] ciphertext) {
    byte[] plaintext = cipher.decryptWithAd(hash, ciphertext);
    mixHash(ciphertext);
    return plaintext;
  }

  private static byte[][] hkdf(byte[] chainingKey, byte[] inputKeyMaterial) {
    byte[] tempKey = hmac(chainingKey, inputKeyMaterial);
    byte[] first = hmac(tempKey, new byte[] {1});
    byte[] secondInput = Arrays.copyOf(first, first.length + 1);
    secondInput[first.length] = 2;
    return new byte[][] {first, hmac(tempKey, secondInput)};
  }

  private static byte[] hmac(byte[] key, byte[] data) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(key, "HmacSHA256"));
      return mac.doFinal(data);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private static byte[] sha256(byte[] data) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(data);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private static final class Buffer {
    private byte[] bytes = new byte[0];

    void put(byte[] more) {
      int at = bytes.length;
      bytes = Arrays.copyOf(bytes, at + more.length);
      System.arraycopy(more, 0, bytes, at, more.length);
    }

    byte[] bytes() {
      return bytes;
    }
  }
}
