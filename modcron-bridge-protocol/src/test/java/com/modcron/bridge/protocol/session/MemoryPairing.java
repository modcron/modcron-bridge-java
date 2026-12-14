package com.modcron.bridge.protocol.session;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.Fingerprint;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.protocol.pairing.SpentCode;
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
  private SpentCode spent;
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
    // with a code to tell apart (one spent) it waits a moment for the hello; with none it refuses at once
    return spent != null && spent.isKept(now) 
        ? new Verdict.Ask() : new Verdict.Refuse(PairingWords.NOT_PAIRED);
  }

  @Override
  public synchronized String refuseUnknown(byte[] otherStaticKey, Hello otherHello) {
    if (otherHello.token() == null) {
      return PairingWords.notPaired(otherHello.name());
    }
    return spent != null && spent.matches(otherHello.token(), now) ? PairingWords.usedOrExpired(name)
        : PairingWords.notIssuedHere(name);
  }

  @Override
  public synchronized String acceptToken(byte[] otherStaticKey, Hello otherHello) {
    if (made == null || !made.tokenMatches(otherHello.token())) {
      return refuseUnknown(otherStaticKey, otherHello);
    }
    if (made.isExpired(now)) {
      return PairingWords.usedOrExpired(name);
    }
    spent = SpentCode.of(made, now);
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
