package com.modcron.bridge;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The 100,000-message run with fresh seeds. It only reports (each seed and what happened, so a failing seed can be
 * replayed with {@link ReliabilityTest#run(long)}); it never fails the build. Run with {@code mvn verify -Pexplore};
 * {@code -Dexplore.runs=N} sets how many runs.
 */
@Tag("explore")
class ExploreSeedsTest {
  @Test
  void exploreFreshSeeds() throws Exception {
    int runs = Integer.getInteger("explore.runs", 5);
    SecureRandom seeds = new SecureRandom();
    for (int i = 0; i < runs; i++) {
      long seed = seeds.nextLong();
      Path folder = Files.createTempDirectory("bridge-explore-");
      ReliabilityTest test = new ReliabilityTest();
      test.useFolder(folder);
      try {
        System.out.println("explore: ok " + test.run(seed));
      } catch (Throwable e) {
        System.out.println("explore: FAILED seed " + seed + ": " + e);
      }
    }
  }
}
