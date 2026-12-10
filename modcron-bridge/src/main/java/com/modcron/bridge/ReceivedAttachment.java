package com.modcron.bridge;

import java.nio.file.Path;

/**
 * An attachment that came with a message: its bytes are in a file, checked against the sender's SHA-256, while the
 * handler runs. Copy it if it must outlive the handler.
 *
 * @param name its name
 * @param contentType its media type
 * @param size its length in bytes
 * @param sha256 its SHA-256, lower-case hexadecimal
 * @param file where its bytes are
 */
public record ReceivedAttachment(String name, String contentType, long size, String sha256, Path file) {}
