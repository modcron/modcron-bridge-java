package com.modcron.bridge.protocol.pairing;

import com.modcron.bridge.protocol.session.PairingKeys;
import java.io.Serial;
import java.util.Optional;

/**
 * Where a host keeps one pairing's keys and codes, for {@link PairingKeys}: short texts by name, one set per pairing.
 * Among them is a private key, so they are kept as the host keeps its secrets. Safe for several threads. A name it does
 * not know is kept as any other.
 */
public interface PairingSecrets {
  /**
   * Reads one.
   *
   * @param name its name
   * @return its value, or empty when there is none
   */
  Optional<String> get(String name);

  /**
   * Keeps one, in place of an earlier value; it is kept for good when this returns.
   *
   * @param name its name
   * @param value its value
   * @throws Refused if it cannot be kept, with words; the earlier value is then still there
   */
  void put(String name, String value) throws Refused;

  /**
   * Removes one, for good when this returns; does nothing when there is none.
   *
   * @param name its name
   * @throws Refused if it cannot be removed, with words; it is then still there
   */
  void delete(String name) throws Refused;

  /** A host's secrets could not be written. Its message says why, in words for a person. */
  class Refused extends Exception {
    @Serial private static final long serialVersionUID = 1L;

    /**
     * Makes one.
     *
     * @param words why, in words
     */
    public Refused(String words) {
      super(words);
    }

    /**
     * Makes one with its cause.
     *
     * @param words why, in words
     * @param cause what failed
     */
    public Refused(String words, Throwable cause) {
      super(words, cause);
    }
  }
}
