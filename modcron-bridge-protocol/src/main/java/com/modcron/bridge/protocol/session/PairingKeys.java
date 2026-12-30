package com.modcron.bridge.protocol.session;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.Fingerprint;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.pairing.PairingSecrets;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.protocol.pairing.Purpose;
import com.modcron.bridge.protocol.pairing.SpentCode;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Locale;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A pairing's keys and codes, kept in a host's {@link PairingSecrets}: this side's key pair, the other side's pinned
 * public key, and the code this side made and holds open. A pasted code is used once: pasting a new one makes a new key
 * pair. After an unpairing it keeps a note of who unpaired and when, until a new code pairs again.
 *
 * <p>One pairing may have several sessions at once. The names and forms of what is kept are a promise: a later version
 * reads what an earlier one wrote.
 */
public final class PairingKeys implements Pairing {
  private static final String OWN_KEY = "own-key";
  private static final String OTHER_KEY = "other-key";
  private static final String OPEN_CODE = "open-code";
  private static final String PASTED = "pasted-code";
  /** What is kept of the last code spent: when, and a digest of its token (not the token). */
  private static final String SPENT_CODE = "spent-code";
  /** Who unpaired and when: "{@code <epoch millis>}", then the other side's name when it did. */
  private static final String UNPAIRED = "unpaired";
  /** What the other side is told when it connects after {@link #endHere(String)}. */
  private static final String ENDED_WORDS = "ended-words";

  private final Purpose purpose;
  private final PairingSecrets secrets;
  private final Clock clock;
  private final SecureRandom random;
  private final PairingCode pasted;
  /** Whether the pasted code is a new one that had already expired when it was read. */
  private boolean expired;
  /**
   * This side's own name, read when the words of a refused code name the side that made it (always
   * this side). Not kept as a secret: a host may blank a secret's value wherever it appears, and
   * a side's own name appears everywhere.
   */
  private final Supplier<String> ownName;
  /** Held while what is pinned is written, so that a late write cannot undo an Unpair. */
  private final Object pins;
  /** The mark of the pasted code these keys took, or null. */
  private String pastedMark;
  private X25519KeyPair cachedKeys;
  private String cachedFrom;

  /**
   * Makes one over a host's secrets. A new pasted code ends the earlier pairing, unless it has already expired
   * and this side judges that.
   *
   * @param purpose what the pairing is for
   * @param secrets this pairing's own secrets
   * @param pastedCode the code pasted into the host's settings, or null or blank; the one taken before changes nothing
   * @param clock the time
   * @param random for new keys
   * @param ownName this side's own name now, for the words of a refused code, or a null name when unknown
   * @throws IllegalArgumentException if the pasted code cannot be read, with words
   * @throws PairingSecrets.Refused if the secrets cannot be written
   */
  public PairingKeys(Purpose purpose, PairingSecrets secrets, String pastedCode, Clock clock, SecureRandom random,
      Supplier<String> ownName) throws PairingSecrets.Refused {
    this(purpose, secrets, pastedCode, clock, random, ownName, new Object());
  }

  /**
   * As above, for the keys a pairing makes one after another over the same secrets.
   *
   * @param purpose what the pairing is for
   * @param secrets this pairing's own secrets
   * @param pastedCode the code pasted into the host's settings, or null or blank
   * @param clock the time
   * @param random for new keys
   * @param ownName this side's own name now, or a null name when unknown
   * @param pins held while what is pinned is written: the same for each of this pairing's keys. A host may hold it too,
   *     to look at the pairing and act on what it saw before it can change
   * @throws IllegalArgumentException if the pasted code cannot be read, with words
   * @throws PairingSecrets.Refused if the secrets cannot be written
   */
  public PairingKeys(Purpose purpose, PairingSecrets secrets, String pastedCode, Clock clock, SecureRandom random,
      Supplier<String> ownName, Object pins) throws PairingSecrets.Refused {
    this.purpose = purpose;
    this.pins = pins;
    this.ownName = ownName;
    this.secrets = secrets;
    this.clock = clock;
    this.random = random;
    if (pastedCode == null || pastedCode.isBlank()) {
      this.pasted = null;
    } else {
      try {
        this.pasted = PairingCode.parse(pastedCode.strip(), purpose);
      } catch (RuntimeException e) {
        throw new IllegalArgumentException("The " + purpose.words().code() + " cannot be read: " + e.getMessage()
            + ". Paste it again, whole.", e);
      }
      String mark = hash(pastedCode.strip());
      this.pastedMark = mark;
      if (mark.equals(secrets.get(PASTED).orElse(null))) {
        return; // the code taken before: however old, it changes nothing
      }
      if (purpose.codeTime() == Purpose.CodeTime.BOTH_SIDES && this.pasted.isExpired(clock.instant())) {
        // known here, from the code's own time: it cannot pair, so it does not end a pairing
        expired = true;
      } else {
        // a new code: it ends the earlier pairing
        newKeys();
        secrets.delete(OTHER_KEY);
        secrets.delete(OPEN_CODE);
        secrets.delete(UNPAIRED);
        secrets.delete(ENDED_WORDS);
        secrets.put(PASTED, mark);
      }
    }
  }

  @Override
  public Purpose purpose() {
    return purpose;
  }

  /** {@return the code pasted into the settings, or null} */
  public PairingCode pasted() {
    return pasted;
  }

  /**
   * {@return why the pasted code cannot pair, known without asking the other side: it is a new code
   * and it has expired; empty otherwise (only the maker knows whether a code was used), and always when only the maker
   * judges a code's time ({@link Purpose.CodeTime#MAKER})}
   */
  public Optional<String> refusedPaste() {
    if (!expired) {
      return Optional.empty();
    }
    Instant expires = pasted.expires();
    Instant now = clock.instant();
    // the date only when the two differ in it, as a clock that is days wrong does
    DateTimeFormatter time = DateTimeFormatter.ofPattern(
        LocalDate.ofInstant(expires, ZoneOffset.UTC).equals(LocalDate.ofInstant(now, ZoneOffset.UTC))
            ? "HH:mm 'UTC'" : "yyyy-MM-dd HH:mm 'UTC'", Locale.ROOT).withZone(ZoneOffset.UTC);
    String maker = pasted.name().isBlank() ? "the side that made it" : "'" + pasted.name() + "'";
    return Optional.of(expiredStart(purpose) + time.format(expires) + " by this server's clock (now "
        + time.format(now) + "); make a new code on " + maker + ", or check this server's clock.");
  }

  private static String expiredStart(Purpose purpose) {
    return "This " + purpose.words().code() + " expired at ";
  }

  /**
   * The words of a refused code shortened for a status line of at most 120 characters; any other words as they are.
   *
   * @param purpose what the pairing is for
   * @param words what {@link #refusedPaste} or the other side said
   * @return the same meaning, shortened, or {@code words}
   */
  public static String brief(Purpose purpose, String words) {
    String start = expiredStart(purpose);
    if (words == null || !words.startsWith(start) || words.indexOf(';') < 0) {
      return PairingWords.brief(purpose, words);
    }
    String code = purpose.words().code();
    String when = words.substring("This ".length() + code.length(), words.indexOf(';'));
    // with two dates the line is over 120 characters, and its end, the way out, would be cut off
    if (words.startsWith("-", start.length() + 4)) {
      when = when.replace(" by this server's clock", "");
    }
    return code.substring(0, 1).toUpperCase(Locale.ROOT) + code.substring(1) + when + ": new code, or check the clock";
  }

  /** {@return whether there is neither a pinned key nor an open code to pair with} */
  public boolean holdsNothing() {
    return !isPaired() && openCode().isEmpty();
  }

  /** {@return whether the other side's key is pinned} */
  public boolean isPaired() {
    // a pinned key with the note of an unpairing is an Unpair that did not finish: not paired
    return secrets.get(OTHER_KEY).isPresent() && unpaired().isEmpty();
  }

  /** {@return the fingerprint of this side's key} */
  public String fingerprint() {
    return Fingerprint.of(ownKeys().publicKey());
  }

  /**
   * Makes a pairing code and holds it open for 10 minutes: this side becomes the maker, with a new
   * key pair; the earlier pairing ends.
   *
   * @param address this side's address when it listens, or null
   * @param name this side's name
   * @return the code, to paste on the other side
   * @throws PairingSecrets.Refused if the secrets cannot be written
   */
  public PairingCode make(URI address, String name) throws PairingSecrets.Refused {
    synchronized (pins) {
      return makeNew(address, name);
    }
  }

  private PairingCode makeNew(URI address, String name) throws PairingSecrets.Refused {
    X25519KeyPair keys = newKeys();
    secrets.delete(OTHER_KEY);
    secrets.delete(UNPAIRED);
    secrets.delete(ENDED_WORDS);
    PairingCode code = PairingCode.make(purpose, address, keys.publicKey(), name, clock.instant(), random);
    // only the code's expiry and a hash of its token are kept: the code itself goes to the maker
    secrets.put(OPEN_CODE, code.expires().toEpochMilli() + " " + hash(code.token()));
    return code;
  }

  /**
   * Ends the pairing: forgets the keys and any open code. Pairing again needs a new code.
   *
   * @throws PairingSecrets.Refused if the secrets cannot be written
   */
  public void unpair() throws PairingSecrets.Refused {
    forget(null);
  }

  /**
   * Keeps the note that this side unpaired, before it says so: the keys stay until {@link
   * #unpair}. Secrets that refuse writes refuse here, while nothing has changed yet.
   *
   * @throws PairingSecrets.Refused if the secrets cannot be written
   */
  public void noteUnpairedHere() throws PairingSecrets.Refused {
    synchronized (pins) {
      secrets.put(UNPAIRED, new Unpaired(null, clock.instant()).kept());
    }
  }

  /**
   * Ends the pairing here, for a purpose whose other side is to be told also when it was away: both keys stay, only to
   * answer. The other side's next connection is refused with these words, in a {@code bye} that says {@code unpaired}
   * ({@link Session#unpairedByPinnedKey()} there); any other key is refused as a stranger. {@link #unpair} drops the
   * keys, and a new code replaces them. Without a pinned key this is {@link #unpair}.
   *
   * <p>A session that is open is told by {@link Session#closeUnpaired(String)}, not by this.
   *
   * @param words who ended it and when, for the other side
   * @throws PairingSecrets.Refused if the secrets cannot be written; the pairing then stays
   */
  public void endHere(String words) throws PairingSecrets.Refused {
    if (words == null || words.isBlank()) {
      throw new IllegalArgumentException("an ended pairing says so in words");
    }
    synchronized (pins) {
      if (secrets.get(OTHER_KEY).isEmpty()) {
        forget(null);
        return;
      }
      secrets.put(ENDED_WORDS, words);
      secrets.put(UNPAIRED, new Unpaired(null, clock.instant()).kept());
    }
  }

  @Override
  public String endedWords(byte[] otherStaticKey) {
    synchronized (pins) {
      return unpaired().isPresent() && isKeptKey(otherStaticKey) ? secrets.get(ENDED_WORDS).orElse(null) : null;
    }
  }

  private boolean isKeptKey(byte[] otherStaticKey) {
    return secrets.get(OTHER_KEY).equals(Optional.of(Base64.getEncoder().encodeToString(otherStaticKey)));
  }

  /**
   * The other side said it has unpaired: ends the pairing here too, but only while its key is
   * still the pinned one (a connection of an earlier pairing must not end a newer one).
   *
   * @param otherStaticKey the key of the side that said so
   * @param otherName its name, kept in the note
   * @return whether this side unpaired now
   * @throws PairingSecrets.Refused if the secrets cannot be written
   */
  public boolean unpairIfPinned(byte[] otherStaticKey, String otherName) throws PairingSecrets.Refused {
    Optional<String> pinned = secrets.get(OTHER_KEY);
    if (pinned.isEmpty()
        || !pinned.get().equals(Base64.getEncoder().encodeToString(otherStaticKey))) {
      return false;
    }
    forget(otherName == null || otherName.isBlank() ? "the other side" : otherName);
    return true;
  }

  /**
   * {@return who unpaired this pairing and when, until a new code pairs again; empty when it was
   * not unpaired, or has paired since}
   */
  public Optional<Unpaired> unpaired() {
    return secrets.get(UNPAIRED).flatMap(Unpaired::read);
  }

  /**
   * A note of an unpairing.
   *
   * @param by the other side's name when it unpaired, or null when this side did
   * @param at when
   */
  public record Unpaired(String by, Instant at) {
    static Optional<Unpaired> read(String kept) {
      String[] parts = kept.split(" ", 2);
      if (!parts[0].matches("[0-9]{1,19}")) {
        return Optional.empty();
      }
      return Optional.of(new Unpaired(parts.length == 2 ? parts[1] : null,
          Instant.ofEpochMilli(Long.parseLong(parts[0]))));
    }

    String kept() {
      return at.toEpochMilli() + (by == null ? "" : " " + by);
    }
  }

  private void forget(String by) throws PairingSecrets.Refused {
    synchronized (pins) {
      secrets.put(UNPAIRED, new Unpaired(by, clock.instant()).kept());
      secrets.delete(OWN_KEY);
      secrets.delete(OTHER_KEY);
      secrets.delete(OPEN_CODE);
      secrets.delete(ENDED_WORDS);
      synchronized (this) {
        cachedKeys = null;
        cachedFrom = null;
      }
    }
  }

  @Override
  public synchronized X25519KeyPair ownKeys() {
    Optional<String> stored = secrets.get(OWN_KEY);
    if (stored.isEmpty()) {
      try {
        return newKeys();
      } catch (PairingSecrets.Refused e) {
        throw new IllegalStateException(e.getMessage(), e);
      }
    }
    if (!stored.get().equals(cachedFrom)) {
      cachedKeys = X25519KeyPair.fromPrivateKey(Base64.getDecoder().decode(stored.get()));
      cachedFrom = stored.get();
    }
    return cachedKeys;
  }

  private synchronized X25519KeyPair newKeys() throws PairingSecrets.Refused {
    X25519KeyPair keys = X25519KeyPair.generate(random);
    String text = Base64.getEncoder().encodeToString(keys.privateKey());
    secrets.put(OWN_KEY, text);
    cachedKeys = keys;
    cachedFrom = text;
    return keys;
  }

  @Override
  public Verdict check(byte[] otherStaticKey) {
    Optional<String> pinned = secrets.get(OTHER_KEY);
    if (pinned.isPresent() && unpaired().isPresent()) {
      // unpaired here, its keys not removed yet: the old key is refused as any other
      return new Verdict.Refuse(PairingWords.notPaired(purpose, null));
    }
    if (pinned.isPresent()) {
      return pinned.get().equals(Base64.getEncoder().encodeToString(otherStaticKey))
          ? new Verdict.Pinned()
          : unknownKey();
    }
    Optional<OpenCode> open = openCode();
    if (open.isPresent()) {
      // an expired code waits for the hello too: only its token says whether it was this code
      return open.get().isExpired(clock.instant()) ? new Verdict.Ask() : new Verdict.Make();
    }
    // after an unpairing the code pasted earlier is spent: pairing again needs a new one
    if (pasted != null && !expired && unpaired().isEmpty()) {
      if (!pasted.fingerprint().equals(Fingerprint.of(otherStaticKey))) {
        return new Verdict.Refuse("the other side's key does not match the " + purpose.words().code()
            + ": was the code pasted for another side?");
      }
      return new Verdict.Paste(pasted.token());
    }
    return unknownKey();
  }

  /** A key this side does not hold: with a code to tell apart it waits for the hello, else refuses at once. */
  private Verdict unknownKey() {
    return spent().isPresent() ? new Verdict.Ask() : new Verdict.Refuse(PairingWords.notPaired(purpose, null));
  }

  @Override
  public String refuseUnknown(byte[] otherStaticKey, Hello otherHello) {
    String token = otherHello.token();
    if (token == null) {
      return PairingWords.notPaired(purpose, otherHello.name());
    }
    String maker = maker();
    Optional<OpenCode> open = openCode();
    if (open.isPresent() && open.get().isExpired(clock.instant()) && open.get().tokenMatches(token)) {
      return PairingWords.usedOrExpired(purpose, maker);
    }
    if (spent().map(code -> code.matches(token, clock.instant())).orElse(false)) {
      return PairingWords.usedOrExpired(purpose, maker);
    }
    return PairingWords.notIssuedHere(purpose, maker);
  }

  @Override
  public String acceptToken(byte[] otherStaticKey, Hello otherHello) {
    synchronized (pins) {
      return accept(otherStaticKey, otherHello);
    }
  }

  private String accept(byte[] otherStaticKey, Hello otherHello) {
    Optional<OpenCode> open = openCode();
    if (open.isEmpty() || !open.get().tokenMatches(otherHello.token())) {
      return refuseUnknown(otherStaticKey, otherHello);
    }
    if (open.get().isExpired(clock.instant())) {
      return PairingWords.usedOrExpired(purpose, maker());
    }
    try {
      secrets.put(OTHER_KEY, Base64.getEncoder().encodeToString(otherStaticKey));
      secrets.put(SPENT_CODE, clock.instant().toEpochMilli() + " "
          + SpentCode.ofToken(otherHello.token(), clock.instant()).digest());
      secrets.delete(OPEN_CODE);
      secrets.delete(UNPAIRED);
      secrets.delete(ENDED_WORDS);
    } catch (PairingSecrets.Refused e) {
      return "the other side cannot keep the pairing now: " + e.getMessage();
    }
    return null;
  }

  /** {@return the side that made the codes this side holds: this side itself, by its name} */
  private String maker() {
    String name = ownName.get();
    return name == null || name.isBlank() ? "the side that made it" : name;
  }

  private Optional<SpentCode> spent() {
    return secrets.get(SPENT_CODE).flatMap(kept -> {
      String[] parts = kept.split(" ", 2);
      if (parts.length != 2 || !parts[0].matches("[0-9]{1,19}")) {
        return Optional.empty();
      }
      SpentCode code = new SpentCode(parts[1], Instant.ofEpochMilli(Long.parseLong(parts[0])));
      return code.isKept(clock.instant()) ? Optional.of(code) : Optional.empty();
    });
  }

  @Override
  public void paired(byte[] otherStaticKey, Hello otherHello) {
    synchronized (pins) {
      if (unpaired().isPresent() || openCode().isPresent()
          || !secrets.get(PASTED).equals(Optional.ofNullable(pastedMark))) {
        // unpaired, or another code made or pasted, since the key check: this must not bring the
        // old pairing back
        return;
      }
      try {
        secrets.put(OTHER_KEY, Base64.getEncoder().encodeToString(otherStaticKey));
      } catch (PairingSecrets.Refused e) {
        throw new IllegalStateException("cannot keep the other side's key: " + e.getMessage(), e);
      }
    }
  }

  /**
   * {@return whether this is the key of the side paired with now}
   *
   * @param otherStaticKey the key
   */
  public boolean isPinned(byte[] otherStaticKey) {
    synchronized (pins) {
      return isPaired() && isKeptKey(otherStaticKey);
    }
  }

  private Optional<OpenCode> openCode() {
    return secrets.get(OPEN_CODE).flatMap(OpenCode::read);
  }

  /** The code this side made and holds open, as kept: its expiry and a hash of its token. */
  private record OpenCode(Instant expires, String tokenHash) {
    static Optional<OpenCode> read(String kept) {
      String[] parts = kept.split(" ", 2);
      if (parts.length != 2 || !parts[0].matches("[0-9]{1,19}")) {
        return Optional.empty(); // a code kept by an earlier build: make a new one
      }
      return Optional.of(new OpenCode(Instant.ofEpochMilli(Long.parseLong(parts[0])), parts[1]));
    }

    boolean isExpired(Instant now) {
      return now.isAfter(expires);
    }

    boolean tokenMatches(String token) {
      return token != null && MessageDigest.isEqual(
          hash(token).getBytes(StandardCharsets.US_ASCII),
          tokenHash.getBytes(StandardCharsets.US_ASCII));
    }
  }

  private static String hash(String text) {
    try {
      byte[] digest = MessageDigest.getInstance("SHA-256")
          .digest(text.getBytes(StandardCharsets.UTF_8));
      return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
