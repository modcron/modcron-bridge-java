package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The JDK dialler's close against a listening side that is writing as fast as it can and reads what arrives only now
 * and then, as a side does whose one thread both writes and reads. Its last message must still reach that side: a
 * dialler that cuts the connection straight after its close frame resets it, the listening side's next write fails,
 * and it ends the connection without ever reading that message.
 */
class DiallerCloseTest {
  private static final long READ_EVERY_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

  @Test
  void theLastMessageBeforeACloseReachesAListeningSideThatIsWriting() throws Exception {
    List<String> heard = new CopyOnWriteArrayList<>();
    // closed by hand in finally, after the listening side's thread is joined
    ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    Thread listening = Thread.ofPlatform().daemon().name("writing-listener").start(() -> {
      try (Socket socket = server.accept()) {
        if (ConnectorTest.answerUpgrade(socket, 0)) {
          writeAndNowAndThenRead(socket, heard);
        }
      } catch (IOException | java.security.NoSuchAlgorithmException e) {
        heard.add("ended: " + e.getMessage());
      }
    });
    Dialler dialler = Dialler.jdk();
    try {
      Link link = dialler.dial(URI.create("ws://127.0.0.1:" + server.getLocalPort() + "/modcron-bridge"),
          Duration.ofSeconds(5), new Dialler.Inbound() {
            @Override
            public void received(ByteBuffer message) {}

            @Override
            public void ended(String reason) {}
          }).get(5, TimeUnit.SECONDS);
      // the listening side is writing by now
      Thread.sleep(200);
      link.send(ByteBuffer.wrap("unpaired".getBytes(StandardCharsets.US_ASCII))).get(2, TimeUnit.SECONDS);
      link.close("unpaired");
      listening.join(5_000);
      assertThat(heard).as("what the listening side read").containsExactly("message: unpaired", "close");
    } finally {
      dialler.close();
      server.close();
      listening.join(2_000);
    }
  }

  /**
   * Writes binary messages without pause and reads what has arrived every 100 milliseconds, until a close arrives (it
   * answers it) or a write or read fails (the connection is over: nothing more is read).
   */
  private static void writeAndNowAndThenRead(Socket socket, List<String> heard) {
    byte[] message = new byte[8_000];
    byte[] frame = new byte[4 + message.length];
    frame[0] = (byte) 0x82;
    frame[1] = 126;
    frame[2] = (byte) (message.length >>> 8);
    frame[3] = (byte) message.length;
    try {
      InputStream raw = socket.getInputStream();
      DataInputStream in = new DataInputStream(raw);
      OutputStream out = socket.getOutputStream();
      long nextRead = System.nanoTime() + READ_EVERY_NANOS;
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (System.nanoTime() < end) {
        out.write(frame);
        if (System.nanoTime() < nextRead) {
          continue;
        }
        nextRead = System.nanoTime() + READ_EVERY_NANOS;
        while (raw.available() > 0) {
          int opcode = in.readUnsignedByte() & 0x0f;
          int length = in.readUnsignedByte() & 0x7f;
          long size = length == 126 ? in.readUnsignedShort() : length == 127 ? in.readLong() : length;
          byte[] mask = new byte[4];
          in.readFully(mask);
          byte[] payload = new byte[(int) size];
          in.readFully(payload);
          for (int i = 0; i < payload.length; i++) {
            payload[i] ^= mask[i % 4];
          }
          if (opcode == 2) {
            heard.add("message: " + new String(payload, StandardCharsets.US_ASCII));
          } else if (opcode == 8) {
            heard.add("close");
            out.write(new byte[] {(byte) 0x88, 0});
            out.flush();
            return;
          }
        }
      }
      heard.add("no close within 5 seconds");
    } catch (IOException e) {
      heard.add("ended: " + e.getMessage());
    }
  }
}
