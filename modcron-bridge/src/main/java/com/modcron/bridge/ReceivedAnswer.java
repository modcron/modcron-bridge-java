package com.modcron.bridge;

import java.util.List;

/**
 * The answer to a call made with {@link Bridge#callForAnswer}: its value and its attachments. The attachments' files
 * are the caller's: move or delete them; what is left in the data folder is deleted at the next start.
 *
 * @param <T> the value's type
 * @param value the answer's value
 * @param attachments its attachments, checked against their sha256
 */
public record ReceivedAnswer<T>(T value, List<ReceivedAttachment> attachments) {
  /**
   * Copies the list.
   *
   * @param value the answer's value
   * @param attachments its attachments
   */
  public ReceivedAnswer {
    attachments = List.copyOf(attachments);
  }
}
