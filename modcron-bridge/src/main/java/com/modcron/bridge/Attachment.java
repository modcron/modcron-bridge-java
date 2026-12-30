package com.modcron.bridge;

import java.nio.file.Path;
import java.util.Objects;

/**
 * A file to send with an event, a call or an answer.
 *
 * <p>For an event or an answer it is copied into the outbox, so the file may change or go afterwards. For a call it is
 * read from where it is: it may be deleted once the call is sent, but must not be changed while it is being sent, which
 * may go on after the call has timed out.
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
