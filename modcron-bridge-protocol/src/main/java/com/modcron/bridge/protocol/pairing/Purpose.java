package com.modcron.bridge.protocol.pairing;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * What a pairing is for: it decides how its codes begin, the prologue both sides must agree on in the handshake, what
 * its sessions carry, and the words its refusals use. A code or a connection of one purpose is refused by another: the
 * code in words, the connection in the handshake itself.
 *
 * <p>A bridge's is {@link #MESSAGES}. A host that uses this protocol for something else makes its own.
 *
 * @param codePrefix how a code begins, such as {@code mcb1:}: lower-case letters and digits, then a colon
 * @param prologue the Noise prologue, in ASCII
 * @param carries what an open session carries
 * @param codeTime who judges whether a code has expired
 * @param words the words of its refusals
 */
public record Purpose(String codePrefix, String prologue, Carries carries, CodeTime codeTime, Words words) {
  /** A bridge: messages between a server and an app, or between two servers. */
  public static final Purpose MESSAGES = new Purpose("mcb1:", "modcron-bridge", Carries.MESSAGES,
      CodeTime.BOTH_SIDES,
      new Words("pairing code", "Modcron Bridge pairing code", "paired", "pair again", "bridge protocol"));

  /** What an open session carries. */
  public enum Carries {
    /** Messages with their answers, acknowledgements and attachments. */
    MESSAGES,
    /** Plain bytes, one stream each way. */
    BYTES
  }

  /** Who judges whether a code has expired. The side that made it always does, by its own clock. */
  public enum CodeTime {
    /** The side it is pasted into too, before it connects: it can say so at once. Its clock must be about right. */
    BOTH_SIDES,
    /** Only the side that made it: a side whose clock is wrong can paste a good code. */
    MAKER
  }

  /**
   * The words that differ between purposes; the sentences around them are the same.
   *
   * @param code what a code is called, such as "pairing code"
   * @param codeInFull what a code is called where another kind may have been pasted, such as "Modcron Bridge pairing
   *     code"
   * @param joined what two sides are that hold each other's keys, such as "paired"
   * @param joinAgain what to do when they no longer do, such as "pair again"
   * @param protocol what the two sides speak, such as "bridge protocol"
   */
  public record Words(String code, String codeInFull, String joined, String joinAgain, String protocol) {
    /**
     * Checks that none is blank.
     *
     * @param code what a code is called
     * @param codeInFull what a code is called in full
     * @param joined what two sides are that hold each other's keys
     * @param joinAgain what to do when they no longer do
     * @param protocol what the two sides speak
     */
    public Words {
      for (String word : new String[] {code, codeInFull, joined, joinAgain, protocol}) {
        if (word == null || word.isBlank()) {
          throw new IllegalArgumentException("a purpose has all its words");
        }
      }
    }
  }

  /**
   * Checks the parts.
   *
   * @param codePrefix how a code begins
   * @param prologue the Noise prologue
   * @param carries what an open session carries
   * @param codeTime who judges whether a code has expired
   * @param words the words of its refusals
   */
  public Purpose {
    if (codePrefix == null || !codePrefix.matches("[a-z0-9]{1,16}:")) {
      throw new IllegalArgumentException("a code prefix is lower-case letters and digits, then a colon");
    }
    if (prologue == null || !prologue.matches("[!-~]{1,64}")) {
      throw new IllegalArgumentException("a prologue is 1 to 64 ASCII characters without spaces");
    }
    Objects.requireNonNull(carries, "carries");
    Objects.requireNonNull(codeTime, "codeTime");
    Objects.requireNonNull(words, "words");
  }

  /** {@return the prologue's bytes, as the handshake takes them} */
  public byte[] prologueBytes() {
    return prologue.getBytes(StandardCharsets.US_ASCII);
  }
}
