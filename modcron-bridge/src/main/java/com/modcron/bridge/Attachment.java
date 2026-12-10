package com.modcron.bridge;

import java.nio.file.Path;
import java.util.Objects;

/**
 * A file to send with an event. It is copied into the outbox when the event is sent, so the file may change or go
 * afterwards.
 *
 * @param name its name, as Modcron sees it
 * @param contentType its media type, e.g. {@code application/pdf}
 * @param file where it is
 */
public record Attachment(String name, String contentType, Path file) {
  /**
   * Checks the parts.
   *
   * @param name its name
   * @param contentType its media type
   * @param file where it is
   */
  public Attachment {
    Objects.requireNonNull(name, "name");
    Objects.requireNonNull(contentType, "contentType");
    Objects.requireNonNull(file, "file");
  }
}
