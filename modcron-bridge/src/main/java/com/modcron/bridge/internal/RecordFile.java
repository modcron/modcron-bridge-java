package com.modcron.bridge.internal;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * An append-only file of records: {@code [u32 length][u32 CRC32C][u8 type][body]}, where length and checksum cover type
 * and body. Writes are not forced to disk until {@link #force(long)}; several writers share one force (group commit).
 *
 * <p>Writes and reads go through a {@link RandomAccessFile}, not a {@link FileChannel}: a thread interrupted during a
 * channel's I/O closes the channel for every thread, and the app's threads (a web server's, at its shutdown) may be
 * interrupted at any time.
 */
final class RecordFile implements AutoCloseable {
  static final int HEADER_BYTES = 8;

  private final Path path;
  private final RandomAccessFile file;
  private final Object syncLock = new Object();
  private long end;
  private volatile long forced;

  private RecordFile(Path path, RandomAccessFile file, long end) {
    this.path = path;
    this.file = file;
    this.end = end;
    this.forced = end;
  }

  /** A record read back, with where it starts. */
  static final class Read {
    private final byte type;
    private final byte[] body;
    private final long position;

    Read(byte type, byte[] body, long position) {
      this.type = type;
      this.body = body;
      this.position = position;
    }

    byte type() {
      return type;
    }

    byte[] body() {
      return body;
    }

    long position() {
      return position;
    }
  }

  /** Records read from a file, and how much of it was whole. */
  record Contents(List<Read> records, long validLength, boolean torn) {}

  /** Opens for appending, creating the file (and forcing its directory) if new. */
  static RecordFile open(Path path, long validLength) {
    try {
      boolean created = !Files.exists(path);
      RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw");
      if (file.length() > validLength) {
        file.setLength(validLength);
        file.getFD().sync();
      }
      if (created) {
        forceDirectory(path.getParent());
      }
      return new RecordFile(path, file, validLength);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot open " + path.getFileName(), e);
    }
  }

  /** Reads every whole record; stops at the first torn or damaged one. */
  static Contents read(Path path) {
    List<Read> records = new ArrayList<>();
    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
      long size = channel.size();
      long at = 0;
      ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
      while (at + HEADER_BYTES <= size) {
        header.clear();
        readFully(channel, header, at);
        header.flip();
        long length = Integer.toUnsignedLong(header.getInt());
        int crc = header.getInt();
        if (length < 1 || at + HEADER_BYTES + length > size) {
          return new Contents(records, at, true);
        }
        ByteBuffer data = ByteBuffer.allocate((int) length);
        readFully(channel, data, at + HEADER_BYTES);
        byte[] bytes = data.array();
        CRC32C check = new CRC32C();
        check.update(bytes);
        if ((int) check.getValue() != crc) {
          return new Contents(records, at, true);
        }
        byte[] body = new byte[bytes.length - 1];
        System.arraycopy(bytes, 1, body, 0, body.length);
        long next = at + HEADER_BYTES + length;
        records.add(new Read(bytes[0], body, at));
        at = next;
      }
      return new Contents(records, at, at != size);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot read " + path.getFileName(), e);
    }
  }

  /** Appends one record (not forced); returns the position just after it. */
  synchronized long append(byte type, byte[] body) {
    ByteBuffer out = ByteBuffer.allocate(HEADER_BYTES + 1 + body.length);
    CRC32C crc = new CRC32C();
    crc.update(type);
    crc.update(body);
    out.putInt(1 + body.length).putInt((int) crc.getValue()).put(type).put(body);
    try {
      file.seek(end);
      file.write(out.array());
      end += out.capacity();
    } catch (IOException e) {
      throw new UncheckedIOException("cannot write " + path.getFileName(), e);
    }
    return end;
  }

  /** Reads a slice back. */
  synchronized byte[] read(long position, int length) {
    byte[] data = new byte[length];
    try {
      file.seek(position);
      file.readFully(data);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot read " + path.getFileName(), e);
    }
    return data;
  }

  /** Makes sure everything up to {@code upTo} is on disk; one force serves every writer waiting. */
  void force(long upTo) {
    if (forced >= upTo) {
      return;
    }
    synchronized (syncLock) {
      if (forced >= upTo) {
        return;
      }
      long target;
      synchronized (this) {
        target = end;
      }
      try {
        file.getFD().sync();
      } catch (IOException e) {
        throw new UncheckedIOException("cannot write " + path.getFileName() + " to disk", e);
      }
      forced = target;
    }
  }

  synchronized long size() {
    return end;
  }

  Path path() {
    return path;
  }

  @Override
  public void close() {
    try {
      file.close();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static void forceDirectory(Path directory) {
    try (FileChannel dir = FileChannel.open(directory, StandardOpenOption.READ)) {
      dir.force(true);
    } catch (IOException e) {
      // some file systems cannot force a directory; the files themselves are forced
    }
  }

  private static void readFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
    long at = position;
    while (buffer.hasRemaining()) {
      int n = channel.read(buffer, at);
      if (n < 0) {
        throw new IOException("unexpected end of file");
      }
      at += n;
    }
  }
}
