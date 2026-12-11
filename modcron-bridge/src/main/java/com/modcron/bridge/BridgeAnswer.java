package com.modcron.bridge;

import java.util.List;

/**
 * What a {@link BridgeHandler} returns when its answer carries attachments: the answer's value (written as JSON) and
 * the files to attach. A handler that answers without attachments returns the value itself.
 *
 * <pre>{@code
 * @BridgeHandler(name = "invoice", description = "Makes an invoice as PDF")
 * public BridgeAnswer invoice(InvoiceRequest r) {
 *   Path pdf = invoices.render(r);
 *   return BridgeAnswer.of(new InvoiceMade(r.number()), new Attachment("invoice.pdf", "application/pdf", pdf));
 * }
 * }</pre>
 *
 * @param value the answer's value, or null
 * @param attachments the files to attach, copied into the outbox before the call is acknowledged
 */
public record BridgeAnswer(Object value, List<Attachment> attachments) {
  /**
   * Copies the list.
   *
   * @param value the answer's value
   * @param attachments the files to attach
   */
  public BridgeAnswer {
    attachments = List.copyOf(attachments);
  }

  /**
   * Makes one.
   *
   * @param value the answer's value
   * @param attachments the files to attach
   * @return the answer
   */
  public static BridgeAnswer of(Object value, Attachment... attachments) {
    return new BridgeAnswer(value, List.of(attachments));
  }
}
