package com.modcron.bridge.protocol.pairing;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class PairingWordsTest {
  @Test
  void aUsedCodeIsSaidBrieflyInAStatusLine() {
    String brief = PairingWords.brief(PairingWords.usedOrExpired("modcron-1"));
    assertThat(brief).isEqualTo("Pairing code already used or expired: make a new one on 'modcron-1' and paste it again");
    assertThat(brief.length()).isLessThan(120);
  }

  @Test
  void aCodeNotIssuedHereIsSaidBriefly() {
    assertThat(PairingWords.brief(PairingWords.notIssuedHere("investor-site")))
        .isEqualTo("Pairing code not known to 'investor-site': make a new one on 'investor-site' and paste it again");
  }

  @Test
  void otherWordsStayAsTheyAre() {
    assertThat(PairingWords.brief(PairingWords.NOT_PAIRED)).isEqualTo(PairingWords.NOT_PAIRED);
    assertThat(PairingWords.brief(null)).isNull();
    assertThat(PairingWords.notPaired("modcron-1"))
        .isEqualTo("This side is not paired with 'modcron-1' (or with this one): pair again with a new code.");
    assertThat(PairingWords.notPaired(null)).isEqualTo(PairingWords.NOT_PAIRED);
  }

  @Test
  void theTwoRefusalsDiffer() {
    assertThat(PairingWords.usedOrExpired("a")).isNotEqualTo(PairingWords.notIssuedHere("a"));
  }
}
