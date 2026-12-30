package com.modcron.bridge.internal;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.Fingerprint;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.protocol.pairing.SpentCode;
import com.modcron.bridge.protocol.session.Pairing;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.UUID;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * This side's pairing, kept in {@code pairing.json} (mode 600, written to a temporary file and moved into place): its
 * stable id, its key pair, the other side's pinned key and name, an open pairing code (made or pasted), and a note of
 * who unpaired it (this side, or the other side), until it pairs again.
 */
public final class PairingFile implements Pairing {
  private static final JsonMapper JSON = FrameCodec.mapper();
  private static final Base64.Encoder B64 = Base64.getEncoder();
  private static final Base64.Decoder B64D = Base64.getDecoder();

  private final Path file;
  private final Clock clock;
  private final SecureRandom random;
  private final String name;
  private String sideId;
  private X25519KeyPair keys;
  private byte[] pinned;
  private String otherName;
  private PairingCode made;
  private PairingCode pasted;
  private String lastPastedToken;
  private SpentCode spent;
  private Unpaired unpaired;

  /**
   * An unpairing: by this side, or by the other side, which said so.
   *
   * @param by the other side's name, or null when this side unpaired
   * @param at when
   */
  public record Unpaired(String by, Instant at) {}

  private PairingFile(Path file, String name, Clock clock, SecureRandom random) {
    this.file = file;
    this.name = name;
    this.clock = clock;
    this.random = random;
  }

  /**
   * Opens (or starts) the pairing file.
   *
   * @param file the file
   * @param name this side's name, put in the codes it makes
   * @param clock for code expiry
   * @param random for keys and tokens
   * @return the pairing
   */
  public static PairingFile open(Path file, String name, Clock clock, SecureRandom random) {
    PairingFile pairing = new PairingFile(file, name, clock, random);
    if (Files.exists(file)) {
      pairing.load();
    } else {
      pairing.sideId = UUID.randomUUID().toString();
      pairing.keys = X25519KeyPair.generate(random);
      pairing.save();
    }
    return pairing;
  }

  private void load() {
    try {
      JsonNode json = JSON.readTree(Files.readAllBytes(file));
      sideId = json.get("id").asString();
      keys = X25519KeyPair.fromPrivateKey(B64D.decode(json.get("privateKey").asString()));
      pinned = json.hasNonNull("pinned") ? B64D.decode(json.get("pinned").asString()) : null;
      // hasNonNull, not asString(null): Jackson 3.0.0 reads a JSON null as "" that way
      otherName = json.hasNonNull("otherName") ? json.get("otherName").asString() : null;
      made = json.hasNonNull("made") ? PairingCode.parse(json.get("made").asString()) : null;
      pasted = json.hasNonNull("pasted") ? PairingCode.parse(json.get("pasted").asString()) : null;
      lastPastedToken = json.hasNonNull("lastPastedToken") ? json.get("lastPastedToken").asString() : null;
      spent = json.hasNonNull("spentDigest")
          ? new SpentCode(json.get("spentDigest").asString(), java.time.Instant.parse(json.get("spentAt").asString()))
          : null;
      JsonNode note = json.get("unpaired");
      unpaired = null;
      if (note != null && note.isObject()) {
        String at = note.hasNonNull("at") ? note.get("at").asString() : null;
        if (at == null) {
          throw new IllegalStateException("cannot read " + file + ": the unpaired note has no time");
        }
        try {
          // no name, or null: this side unpaired
          unpaired = new Unpaired(note.hasNonNull("by") ? note.get("by").asString() : null, Instant.parse(at));
        } catch (java.time.format.DateTimeParseException e) {
          throw new IllegalStateException("cannot read " + file + ": the unpaired note's time '" + at
              + "' is not a date and time", e);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot read " + file, e);
    }
  }

  private void save() {
    ObjectNode json = JSON.createObjectNode();
    json.put("id", sideId);
    json.put("privateKey", B64.encodeToString(keys.privateKey()));
    json.put("publicKey", B64.encodeToString(keys.publicKey()));
    if (pinned != null) {
      json.put("pinned", B64.encodeToString(pinned));
      if (otherName != null) {
        json.put("otherName", otherName);
      }
    }
    if (made != null) {
      json.put("made", made.text());
    }
    if (pasted != null) {
      json.put("pasted", pasted.text());
    }
    if (lastPastedToken != null) {
      json.put("lastPastedToken", lastPastedToken);
    }
    if (spent != null) {
      json.put("spentDigest", spent.digest());
      json.put("spentAt", spent.at().toString());
    }
    if (unpaired != null) {
      ObjectNode note = json.putObject("unpaired");
      if (unpaired.by() != null) {
        note.put("by", unpaired.by());
      }
      note.put("at", unpaired.at().toString());
    }
    try {
      Files.createDirectories(file.getParent());
      Path temp = file.resolveSibling(file.getFileName() + ".tmp");
      Files.deleteIfExists(temp);
      if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
        Files.createFile(temp, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
      }
      try (FileChannel out = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
        out.write(java.nio.ByteBuffer.wrap(JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(json)));
        out.force(true);
      }
      Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
      RecordFile.forceDirectory(file.getParent());
    } catch (IOException e) {
      throw new UncheckedIOException("cannot write " + file, e);
    }
  }

  public synchronized String sideId() {
    return sideId;
  }

  /** {@return whether a side is pinned} */
  public synchronized boolean isPaired() {
    return pinned != null;
  }

  /**
   * {@return whether this is the key of the side pinned now}
   *
   * @param otherStaticKey the key of a session's other side
   */
  public synchronized boolean isPinned(byte[] otherStaticKey) {
    return pinned != null && Arrays.equals(pinned, otherStaticKey);
  }

  /** {@return whether a code made or pasted here is open} */
  public synchronized boolean isPairing() {
    return (made != null && !made.isExpired(clock.instant())) || pasted != null;
  }

  /** {@return the paired side's name, or null} */
  public synchronized String otherName() {
    return otherName;
  }

  /** {@return who unpaired this side and when, until it pairs again; or null} */
  public synchronized Unpaired unpaired() {
    return unpaired;
  }

  /**
   * Makes a new pairing code; ends the current pairing.
   *
   * @param address where this side listens
   * @return the code
   */
  public synchronized PairingCode make(URI address) {
    keys = X25519KeyPair.generate(random);
    pinned = null;
    otherName = null;
    pasted = null;
    unpaired = null;
    made = PairingCode.make(address, keys.publicKey(), name, clock.instant(), random);
    save();
    return made;
  }

  /**
   * Takes a code made by the other side; ends the current pairing. Pasting the code pasted last again does nothing,
   * so a code kept in a setting pairs once, not at every start.
   *
   * @param code the code
   * @return whether it was taken (false: it was the code pasted last)
   */
  public synchronized boolean paste(PairingCode code) {
    if (code.tokenMatches(lastPastedToken)) {
      return false;
    }
    if (code.isExpired(clock.instant())) {
      throw new IllegalArgumentException("this pairing code has expired: make a new one");
    }
    keys = X25519KeyPair.generate(random);
    pinned = null;
    otherName = null;
    made = null;
    unpaired = null;
    pasted = code;
    lastPastedToken = code.token();
    save();
    return true;
  }

  /**
   * Forgets the other side's key and any open code; makes a new key pair. Notes that this side unpaired and when, so
   * that it is still said after a restart, until it pairs again.
   */
  public synchronized void unpair() {
    forget();
    unpaired = new Unpaired(null, clock.instant());
    save();
  }

  /**
   * This side unpaired over a session with the given key: forgets the keys as {@link #unpair} does, but only while that
   * key is still the pinned one, so that a pairing made since (a code made or pasted) is never touched, and a second
   * call does nothing.
   *
   * @param otherStaticKey the key of the session over which this side said it unpaired
   * @return whether the keys were forgotten now
   */
  public synchronized boolean unpairIfStillPinned(byte[] otherStaticKey) {
    if (pinned == null || !Arrays.equals(pinned, otherStaticKey)) {
      return false;
    }
    unpair();
    return true;
  }

  private void forget() {
    keys = X25519KeyPair.generate(random);
    pinned = null;
    otherName = null;
    made = null;
    pasted = null;
  }

  /**
   * The other side said it has unpaired: unpairs here too, but only while its key is still the pinned one (a session
   * of an earlier pairing must not end a newer one), and notes who and when, so that it is still said after a restart.
   *
   * @param otherStaticKey the key of the side that said so
   * @return whether this side unpaired now
   */
  public synchronized boolean unpairIfPinned(byte[] otherStaticKey) {
    if (pinned == null || !Arrays.equals(pinned, otherStaticKey)) {
      return false;
    }
    Unpaired note = new Unpaired(otherName == null ? "the other side" : otherName, clock.instant());
    forget();
    unpaired = note;
    save();
    return true;
  }

  @Override
  public synchronized X25519KeyPair ownKeys() {
    return keys;
  }

  @Override
  public synchronized Verdict check(byte[] otherStaticKey) {
    if (pinned != null && Arrays.equals(pinned, otherStaticKey)) {
      return new Verdict.Pinned();
    }
    if (pasted != null) {
      return Fingerprint.of(otherStaticKey).equals(pasted.fingerprint())
          ? new Verdict.Paste(pasted.token())
          : new Verdict.Refuse("this is not the side that made the pairing code");
    }
    if (made != null) {
      return new Verdict.Make();
    }
    // with a code to tell apart (one spent) it waits a moment for the hello; with none it refuses at once
    return spent != null && spent.isKept(clock.instant()) 
        ? new Verdict.Ask() : new Verdict.Refuse(PairingWords.NOT_PAIRED);
  }

  @Override
  public synchronized String refuseUnknown(byte[] otherStaticKey, Hello otherHello) {
    String token = otherHello.token();
    if (token == null) {
      return PairingWords.notPaired(otherHello.name());
    }
    if (spent != null && spent.matches(token, clock.instant())) {
      return PairingWords.usedOrExpired(name);
    }
    return PairingWords.notIssuedHere(name);
  }

  @Override
  public synchronized String acceptToken(byte[] otherStaticKey, Hello otherHello) {
    if (made == null || !made.tokenMatches(otherHello.token())) {
      return refuseUnknown(otherStaticKey, otherHello);
    }
    if (made.isExpired(clock.instant())) {
      return PairingWords.usedOrExpired(name);
    }
    spent = SpentCode.of(made, clock.instant());
    made = null;
    pinned = otherStaticKey.clone();
    otherName = otherHello.name();
    save();
    return null;
  }

  @Override
  public synchronized void paired(byte[] otherStaticKey, Hello otherHello) {
    if (pasted == null || !Fingerprint.of(otherStaticKey).equals(pasted.fingerprint())) {
      // unpaired, or another code made or pasted, since the handshake: this must not bring the old pairing back
      return;
    }
    pasted = null;
    pinned = otherStaticKey.clone();
    otherName = otherHello.name();
    save();
  }
}
