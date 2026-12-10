package com.modcron.bridge.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SeenIdsTest {
  private static final Instant NOW = Instant.parse("2026-12-10T23:00:00Z");

  @TempDir Path dir;

  @Test
  void idsAreRememberedAcrossAReopenFor24HoursThenForgotten() throws Exception {
    UUID taken = UUID.randomUUID();
    UUID refused = UUID.randomUUID();
    try (SeenIds seen = SeenIds.open(dir, NOW)) {
      seen.record(taken, NOW, "taken", null).force();
      seen.record(refused, NOW, "refused", "no such invite").force();
    }
    try (SeenIds seen = SeenIds.open(dir, NOW.plus(Duration.ofHours(24)))) {
      assertThat(seen.get(taken).result()).isEqualTo("taken");
      assertThat(seen.get(refused).words()).isEqualTo("no such invite");
      for (int hour = 1; hour <= 26; hour++) {
        seen.record(UUID.randomUUID(), NOW.plus(Duration.ofHours(hour)), "taken", null).force();
      }
      assertThat(seen.get(taken)).isNull();
      try (Stream<Path> files = Files.list(dir)) {
        assertThat(files.count()).isLessThanOrEqualTo(26);
      }
    }
  }
}
