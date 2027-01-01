package com.modcron.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import java.lang.reflect.InvocationTargetException;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

/**
 * An app on this library, and a server on a released, older protocol module: they pair, messages go both ways, and an
 * unpair by the app is heard.
 */
class OlderServerTest {
  /** The protocol module's build folder: its tests' side that loads with any release, and the released jars. */
  private static final Path PROTOCOL = Path.of("..", "modcron-bridge-protocol", "target");
  private static final String SIDE = "com.modcron.bridge.protocol.session.CompatSide";

  @BridgeEvent(name = "signup", description = "A visitor signed up")
  record Signup(String text) {}

  /** The app's handler. */
  public static final class Notes {
    final List<String> taken = new CopyOnWriteArrayList<>();

    @BridgeHandler(name = "note", description = "Takes a note")
    public void note(JsonNode note) {
      taken.add(note.get("text").asString());
    }
  }

  @TempDir Path dir;

  /** Loads the protocol from a released jar, and the tests' side beside it; the rest as usual. */
  private static final class Released extends URLClassLoader {
    Released(Path jar, Path tests) throws Exception {
      super(new URL[] {jar.toUri().toURL(), tests.toUri().toURL()}, OlderServerTest.class.getClassLoader());
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      if (!name.startsWith("com.modcron.")) {
        return super.loadClass(name, resolve);
      }
      synchronized (getClassLoadingLock(name)) {
        Class<?> loaded = findLoadedClass(name);
        return loaded == null ? findClass(name) : loaded;
      }
    }
  }

  private static Object call(Object side, String method, Object... args) throws Exception {
    for (var candidate : side.getClass().getMethods()) {
      if (candidate.getName().equals(method) && candidate.getParameterCount() == args.length) {
        try {
          return candidate.invoke(side, args);
        } catch (InvocationTargetException e) {
          if (e.getCause() instanceof Exception cause) {
            throw cause;
          }
          throw e;
        }
      }
    }
    throw new AssertionError("no method " + method);
  }

  @ParameterizedTest
  @ValueSource(strings = {"0.3.2", "0.3.3", "0.4.0"})
  void anAppOnThisLibraryWorksWithAServerOnAReleasedProtocol(String release) throws Exception {
    Path jar = PROTOCOL.resolve("released").resolve("modcron-bridge-protocol-" + release + ".jar");
    Path tests = PROTOCOL.resolve("test-classes");
    assertThat(Files.exists(jar) && Files.isDirectory(tests)).as("the protocol module's tests are built").isTrue();
    Notes notes = new Notes();
    ExecutorService toApp = Executors.newSingleThreadExecutor();
    ExecutorService toServer = Executors.newSingleThreadExecutor();
    try (Released loader = new Released(jar, tests);
        Bridge app = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).events(Signup.class)
            .handlers(notes).build()) {
      Object server = loader.loadClass(SIDE).getConstructor(String.class, boolean.class).newInstance("modcron-1", true);
      assertThat(server.getClass().getClassLoader()).isSameAs(loader);
      call(server, "paste", app.newPairingCode(URI.create("ws://localhost/modcron-bridge")).text());

      CountDownLatch linkClosed = new CountDownLatch(1);
      AtomicReference<Session> session = new AtomicReference<>();
      session.set(app.accept(new Link() {
        @Override
        public CompletableFuture<Void> send(ByteBuffer message) {
          byte[] bytes = new byte[message.remaining()];
          message.get(bytes);
          put(toServer, () -> call(server, "received", (Object) bytes));
          return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close(String reason) {
          linkClosed.countDown();
          put(toServer, () -> call(server, "linkClosed", reason));
        }
      }));
      Consumer<byte[]> messages = bytes -> put(toApp, () -> {
        session.get().received(ByteBuffer.wrap(bytes));
        return null;
      });
      Consumer<String> closes = reason -> put(toApp, () -> {
        session.get().linkClosed(reason);
        return null;
      });
      call(server, "start", true, messages, closes);
      assertThat(call(server, "awaitOpened")).isEqualTo("investor-site");
      BridgeTest.awaitTrue(() -> app.status().isUp());

      // an app holds an event until the other side says that it takes the name
      call(server, "offer", "signup");
      app.send(new Signup("from the app"));
      call(server, "sendPlain", "note", "from the server");
      BridgeTest.awaitTrue(() -> notes.taken.equals(List.of("from the server")));
      BridgeTest.awaitTrue(() -> {
        try {
          return ((List<?>) call(server, "got")).containsAll(
              List.of("offers 1", "msg signup from the app 0", "ack taken"));
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      });

      // the server does not get to it yet: a bridge waits for no answer, its connection is closed when unpair returns
      CountDownLatch reached = new CountDownLatch(1);
      put(toServer, () -> reached.await(10, TimeUnit.SECONDS));
      app.unpair();
      assertThat(linkClosed.getCount()).isZero();
      reached.countDown();
      assertThat(call(server, "awaitClosed")).isEqualTo(
          "unpaired by investor-site: make a new pairing code to pair again");
      assertThat(call(server, "otherSideUnpaired")).isEqualTo(true);
      call(server, "close");
    } finally {
      toApp.shutdownNow();
      toServer.shutdownNow();
    }
  }

  private static void put(ExecutorService wire, java.util.concurrent.Callable<Object> what) {
    try {
      var unused = wire.submit(what);
    } catch (RejectedExecutionException e) {
      // the connection is over
    }
  }
}
