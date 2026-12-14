package com.modcron.bridge.protocol;

import java.util.Locale;

/**
 * Sizes in the words people read, by the rule Modcron's server words sizes with: KB, MB and GB counted in binary
 * (1 MB = 1,048,576 bytes); below 0.1 MB in whole KB, rounded up; one decimal below 10 of the unit ("2.0 MB",
 * "9.9 MB"), whole from 10 ("16 MB", "100 MB"); fixed limits exactly where they can be; and exact byte counts with
 * thousands separators.
 */
public final class Sizes {
  private static final long KB = 1L << 10;
  private static final long MB = 1L << 20;
  private static final long GB = 1L << 30;

  private Sizes() {}

  /**
   * {@return the size in words} For example "0 bytes", "2 KB", "59 KB", "0.1 MB", "1.5 MB", "16 MB", "4.0 GB".
   *
   * @param bytes the size in bytes, not negative
   */
  public static String inWords(long bytes) {
    if (bytes <= 0) {
      return "0 bytes";
    }
    if (bytes * 10 < MB) {
      return ((bytes + KB - 1) / KB) + " KB";
    }
    double mb = (double) bytes / MB;
    if (Math.round(mb) < 1024) {
      return figure(mb) + " MB";
    }
    return figure((double) bytes / GB) + " GB";
  }

  /**
   * {@return a fixed limit in words: exact when it is a whole number of GB, MB or KB ("1 MB", "3 MB", "1536 KB"),
   * else as {@link #inWords}} So a limit is never said rounded when it can be said exactly.
   *
   * @param bytes the limit in bytes, not negative
   */
  public static String limit(long bytes) {
    if (bytes > 0) {
      if (bytes % GB == 0) {
        return bytes / GB + " GB";
      }
      if (bytes % MB == 0) {
        return bytes / MB + " MB";
      }
      if (bytes % KB == 0) {
        return bytes / KB + " KB";
      }
    }
    return inWords(bytes);
  }

  /**
   * {@return the exact count, such as "4,294,967,295 bytes"}
   *
   * @param bytes the size in bytes
   */
  public static String exact(long bytes) {
    return String.format(Locale.ROOT, "%,d bytes", bytes);
  }

  private static String figure(double value) {
    double tenths = Math.round(value * 10) / 10.0;
    return tenths < 10 ? String.format(Locale.ROOT, "%.1f", tenths) : String.valueOf(Math.round(value));
  }
}
