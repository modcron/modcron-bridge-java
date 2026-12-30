package com.modcron.bridge.protocol.session;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.Purpose;

/**
 * This side's pairing as a session needs it: its own key pair, and the decisions about the other side's key. The
 * library and the Modcron plugin each keep pairings their own way and implement this.
 */
public interface Pairing {
  /** {@return what this pairing is for: a bridge's messages, unless told otherwise} */
  default Purpose purpose() {
    return Purpose.MESSAGES;
  }

  /** {@return this side's key pair for this pairing} */
  X25519KeyPair ownKeys();

  /**
   * Decides about the other side's static key, once the handshake is complete.
   *
   * @param otherStaticKey the other side's 32-byte public key
   * @return what to do next
   */
  Verdict check(byte[] otherStaticKey);

  /**
   * For a key that {@link #check} refuses: the words for a side whose pairing was ended here while it was away. They go
   * out in a {@code bye} that says {@code unpaired}. Only the key that was pinned gets them. A bridge does not use
   * this.
   *
   * @param otherStaticKey the other side's public key
   * @return the words, or null to refuse it as any other
   */
  default String endedWords(byte[] otherStaticKey) {
    return null;
  }

  /**
   * As maker, on a first connection: checks the token the paster sent in its {@code hello}, and if it is right, pins
   * the paster's key and spends the token.
   *
   * @param otherStaticKey the paster's public key
   * @param otherHello the paster's {@code hello}
   * @return {@code null} if paired now, or words why not (sent to the paster in a {@code bye})
   */
  String acceptToken(byte[] otherStaticKey, Hello otherHello);

  /**
   * As a side with no open code, after an unknown key's {@code hello} ({@link Verdict.Ask}): the words for the
   * refusal. Changes nothing, so a stranger's knock never unpairs. It says a code was used or expired only when the
   * token is that of the last code this side spent or let run out; with another token it says so; with none it is a
   * side that thinks it is paired.
   *
   * @param otherStaticKey the other side's public key
   * @param otherHello the other side's {@code hello}
   * @return the words, sent in a {@code bye}
   */
  String refuseUnknown(byte[] otherStaticKey, Hello otherHello);

  /**
   * As paster, on a first connection: the maker has answered with its {@code hello}; pin its key, spend the code.
   *
   * @param otherStaticKey the maker's public key
   * @param otherHello the maker's {@code hello}
   */
  void paired(byte[] otherStaticKey, Hello otherHello);

  /** What a side decides about the other side's static key. */
  sealed interface Verdict {
    /** The key is the pinned one: a later connection. */
    record Pinned() implements Verdict {}

    /**
     * This side pasted a code, and the key matches its fingerprint: send {@code hello} with the token first.
     *
     * @param token the code's token
     */
    record Paste(String token) implements Verdict {}

    /** This side made a code and holds it open: wait for the paster's {@code hello} with the token. */
    record Make() implements Verdict {}

    /**
     * An unknown key and no open code: wait a few seconds for its {@code hello}, then refuse with
     * {@link Pairing#refuseUnknown}.
     */
    record Ask() implements Verdict {}

    /**
     * Not this key: say so and close.
     *
     * @param words why, sent in a {@code bye}
     */
    record Refuse(String words) implements Verdict {}
  }
}
