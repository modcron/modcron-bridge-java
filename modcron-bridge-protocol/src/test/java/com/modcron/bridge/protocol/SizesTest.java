package com.modcron.bridge.protocol;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class SizesTest {
  @Test
  void sizesAreSaidAsModcronSaysThem() {
    // the same figures as the server's own words for these sizes
    assertThat(Sizes.inWords(0)).isEqualTo("0 bytes");
    assertThat(Sizes.inWords(1)).isEqualTo("1 KB");
    assertThat(Sizes.inWords(1500)).isEqualTo("2 KB");
    assertThat(Sizes.inWords(60_000)).isEqualTo("59 KB");
    assertThat(Sizes.inWords(104_857)).isEqualTo("103 KB");
    assertThat(Sizes.inWords(104_858)).isEqualTo("0.1 MB");
    assertThat(Sizes.inWords((1L << 20) - 1)).isEqualTo("1.0 MB");
    assertThat(Sizes.inWords(1L << 20)).isEqualTo("1.0 MB");
    assertThat(Sizes.inWords(3L << 19)).isEqualTo("1.5 MB");
    assertThat(Sizes.inWords(10_433_331)).isEqualTo("9.9 MB");
    assertThat(Sizes.inWords(10_433_332)).isEqualTo("10 MB");
    assertThat(Sizes.inWords(16L << 20)).isEqualTo("16 MB");
    assertThat(Sizes.inWords(17_432_118)).isEqualTo("17 MB");
    assertThat(Sizes.inWords(100L << 20)).isEqualTo("100 MB");
    assertThat(Sizes.inWords(1023L << 20)).isEqualTo("1023 MB");
    assertThat(Sizes.inWords((1L << 30) - (1L << 19))).isEqualTo("1.0 GB");
    assertThat(Sizes.inWords((4L << 30) - 1)).isEqualTo("4.0 GB");
    assertThat(Sizes.inWords(10L << 30)).isEqualTo("10 GB");
  }

  @Test
  void limitsAreSaidExactlyWhenTheyAreWholeUnits() {
    assertThat(Sizes.limit(0)).isEqualTo("0 bytes");
    assertThat(Sizes.limit(1)).isEqualTo("1 KB");
    assertThat(Sizes.limit(1025)).isEqualTo("2 KB");
    assertThat(Sizes.limit(256L << 10)).isEqualTo("256 KB");
    assertThat(Sizes.limit(1536L << 10)).isEqualTo("1536 KB");
    assertThat(Sizes.limit((1L << 20) + 1)).isEqualTo("1.0 MB");
    assertThat(Sizes.limit(1L << 20)).isEqualTo("1 MB");
    assertThat(Sizes.limit(3L << 20)).isEqualTo("3 MB");
    assertThat(Sizes.limit(1025L << 20)).isEqualTo("1025 MB");
    assertThat(Sizes.limit(4L << 30)).isEqualTo("4 GB");
    assertThat(Sizes.limit((4L << 30) - 1)).isEqualTo("4.0 GB");
  }

  @Test
  void exactCountsHaveThousandsSeparators() {
    assertThat(Sizes.exact(4_294_967_295L)).isEqualTo("4,294,967,295 bytes");
    assertThat(Sizes.exact(5)).isEqualTo("5 bytes");
  }
}
