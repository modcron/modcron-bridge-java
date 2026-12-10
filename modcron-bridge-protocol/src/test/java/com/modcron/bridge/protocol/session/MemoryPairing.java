package com.modcron.bridge.protocol.session;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.Fingerprint;
import com.modcron.bridge.protocol.pairing.PairingCode;
import java.net.URI;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Arrays;

/** A pairing kept in memory, as a test side keeps it. */
final class MemoryPairing implements Pairing {
  private static final SecureRandom RANDOM = new SecureRandom();
  private final String name;
  private X25519KeyPair keys = X25519KeyPair.generate(RANDOM);
  private byte[] pinned;
  private PairingCode made;
  private PairingCode pasted;
  Instant now = Instant.parse("2026-12-10T23:00:00Z");

  MemoryPairing(String name) {
    this.name = name;
  }

  synchronized PairingCode make(URI address) {
    keys = X25519KeyPair.generate(RANDOM);
    pinned = null;
    pasted = null;
    made = PairingCode.make(address, keys.publicKey(), name, now, RANDOM);
    return made;
  }

  synchronized void paste(PairingCode code) {
    keys = X25519KeyPair.generate(RANDOM);
    pinned = null;
    made = null;
    pasted = code;
  }

  synchronized boolean isPaired() {
    return pinned != null;
  }

  synchronized void unpair() {
    pinned = null;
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
    return new Verdict.Refuse("not paired with this side: pair again");
  }

  @Override
  public synchronized String acceptToken(byte[] otherStaticKey, Hello otherHello) {
    if (made == null || made.isExpired(now) || !made.tokenMatches(otherHello.token())) {
      return "this pairing code was used or has expired: make a new one";
    }
    made = null;
    pinned = otherStaticKey.clone();
    return null;
  }

  @Override
  public synchronized void paired(byte[] otherStaticKey, Hello otherHello) {
    pasted = null;
    pinned = otherStaticKey.clone();
  }
}
