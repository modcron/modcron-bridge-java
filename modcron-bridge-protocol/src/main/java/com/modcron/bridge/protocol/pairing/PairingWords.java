package com.modcron.bridge.protocol.pairing;

import java.util.Locale;

/** What a side says, in words, when it refuses a pairing code or a knock it cannot place. */
public final class PairingWords {
  /** Said to a key this side does not hold, when it does not know the name of the other side. */
  public static final String NOT_PAIRED =
      "This side is not paired with the side it is talking to: pair again with a new code.";

  private static final String MAKE_ON = "): make a new one on '";
  private static final String TAIL = "' and paste it again.";

  private PairingWords() {}

  /**
   * A key this side does not hold, with the name the other side gave.
   *
   * @param other the name the other side gave, or null
   * @return the words
   */
  public static String notPaired(String other) {
    return notPaired(Purpose.MESSAGES, other);
  }

  /**
   * A key this side does not hold, with the name the other side gave.
   *
   * @param purpose what the pairing is for
   * @param other the name the other side gave, or null
   * @return the words
   */
  public static String notPaired(Purpose purpose, String other) {
    String joined = purpose.words().joined();
    String tail = ": " + purpose.words().joinAgain() + " with a new code.";
    return other == null || other.isBlank()
        ? "This side is not " + joined + " with the side it is talking to" + tail
        : "This side is not " + joined + " with '" + other + "' (or with this one)" + tail;
  }

  /**
   * The code is the one this side made and spent, or it has run out.
   *
   * @param maker the code's own name for the side that made it, where a new code is made
   * @return the words
   */
  public static String usedOrExpired(String maker) {
    return usedOrExpired(Purpose.MESSAGES, maker);
  }

  /**
   * The code is the one this side made and spent, or it has run out.
   *
   * @param purpose what the pairing is for
   * @param maker the code's own name for the side that made it, where a new code is made
   * @return the words
   */
  public static String usedOrExpired(Purpose purpose, String maker) {
    return usedStart(purpose) + " (a code is valid for 10 minutes, once" + MAKE_ON + maker + TAIL;
  }

  /**
   * The code is not one this side can tell is its own, so it cannot say whether it was used.
   *
   * @param maker the name of the side that is asked for a code
   * @return the words
   */
  public static String notIssuedHere(String maker) {
    return notIssuedHere(Purpose.MESSAGES, maker);
  }

  /**
   * The code is not one this side can tell is its own, so it cannot say whether it was used.
   *
   * @param purpose what the pairing is for
   * @param maker the name of the side that is asked for a code
   * @return the words
   */
  public static String notIssuedHere(Purpose purpose, String maker) {
    return notKnownStart(purpose) + maker + "' knows (it may have been made on another side, or '" + maker
        + "' was reset" + MAKE_ON + maker + TAIL;
  }

  private static String usedStart(Purpose purpose) {
    return "This " + purpose.words().code() + " was already used or has expired";
  }

  private static String notKnownStart(Purpose purpose) {
    return "This " + purpose.words().code() + " is not one '";
  }

  /**
   * A shorter form of the two code refusals, for a status line of at most 120 characters; any other words come back as
   * they are.
   *
   * @param words what a side said
   * @return the same meaning, shortened, or {@code words}
   */
  public static String brief(String words) {
    return brief(Purpose.MESSAGES, words);
  }

  /**
   * A shorter form of the two code refusals, for a status line of at most 120 characters; any other words come back as
   * they are.
   *
   * @param purpose what the pairing is for
   * @param words what a side said
   * @return the same meaning, shortened, or {@code words}
   */
  public static String brief(Purpose purpose, String words) {
    if (words == null || !words.endsWith(TAIL)) {
      return words;
    }
    int on = words.lastIndexOf(MAKE_ON);
    if (on < 0) {
      return words;
    }
    String name = words.substring(on + MAKE_ON.length(), words.length() - TAIL.length());
    String code = purpose.words().code();
    String subject = code.substring(0, 1).toUpperCase(Locale.ROOT) + code.substring(1);
    if (words.startsWith(usedStart(purpose))) {
      return subject + " already used or expired: make a new one on '" + name + "' and paste it again";
    }
    if (words.startsWith(notKnownStart(purpose))) {
      return subject + " not known to '" + name + "': make a new one on '" + name + "' and paste it again";
    }
    return words;
  }
}
