package com.modcron.bridge.spring.testapp;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.BridgeOutboxFull;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.function.IntFunction;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * The test app as a process of its own, to be killed: it sends {@code forked.events} signups and visits, numbered from
 * 0, and remembers in a counter file per name how far it got (written after {@code send} returns, so a kill between
 * the two sends that one number again, under a new message id).
 */
public final class ForkedApp {
  private ForkedApp() {}

  /**
   * Starts the app and its senders.
   *
   * @param args Spring Boot arguments: {@code --server.port}, {@code --modcron.bridge.data-dir},
   *     {@code --forked.events}
   */
  public static void main(String[] args) {
    // never outlive the test JVM that started it, even if that one is killed and its finally never runs
    ProcessHandle.current().parent().ifPresent(parent -> {
      var unused = parent.onExit().thenRun(() -> Runtime.getRuntime().halt(0));
    });
    ConfigurableApplicationContext context = new SpringApplicationBuilder(TestApp.class).run(args);
    Bridge bridge = context.getBean(Bridge.class);
    Path dir = Path.of(context.getEnvironment().getRequiredProperty("modcron.bridge.data-dir"));
    int events = Integer.parseInt(context.getEnvironment().getRequiredProperty("forked.events"));
    sender(bridge, dir.resolve("counter-signup"), events, i -> new TestApp.Signup(i, "u" + i + "@example.com"));
    sender(bridge, dir.resolve("counter-visit"), events, i -> new TestApp.Visit(i, "/p/" + i));
  }

  private static void sender(Bridge bridge, Path counter, int events, IntFunction<Object> event) {
    Thread.ofPlatform().name("sender-" + counter.getFileName()).start(() -> {
      int i = read(counter);
      while (i < events) {
        try {
          bridge.send(event.apply(i));
        } catch (BridgeOutboxFull e) {
          sleep();
          continue;
        }
        i++;
        write(counter, i);
      }
    });
  }

  private static int read(Path counter) {
    try {
      return Files.exists(counter) ? Integer.parseInt(Files.readString(counter, StandardCharsets.UTF_8).trim()) : 0;
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  private static void write(Path counter, int value) {
    try {
      Path temp = counter.resolveSibling(counter.getFileName() + ".tmp");
      Files.writeString(temp, Integer.toString(value), StandardCharsets.UTF_8);
      Files.move(temp, counter, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  private static void sleep() {
    try {
      Thread.sleep(20);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
