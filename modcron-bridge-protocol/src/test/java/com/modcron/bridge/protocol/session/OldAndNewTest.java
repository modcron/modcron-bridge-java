package com.modcron.bridge.protocol.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** A released, older protocol module and this one, across a connection: each connects, listens and makes the code. */
class OldAndNewTest {
  static Stream<Arguments> everyWay() {
    List<Arguments> ways = new ArrayList<>();
    for (String release : List.of("0.3.2", "0.3.3", "0.4.0")) {
      for (boolean oldConnects : new boolean[] {true, false}) {
        for (boolean oldMakes : new boolean[] {true, false}) {
          ways.add(Arguments.of(release, oldConnects, oldMakes));
        }
      }
    }
    return ways.stream();
  }

  /** Loads the protocol from a released jar and the test's own classes beside it; the rest as usual. */
  static final class Released extends URLClassLoader {
    Released(String release) throws Exception {
      super(new URL[] {jar(release), CompatSide.class.getProtectionDomain().getCodeSource().getLocation()},
          OldAndNewTest.class.getClassLoader());
    }

    private static URL jar(String release) throws Exception {
      Path jar = Path.of(System.getProperty("released.protocol.dir", "target/released"),
          "modcron-bridge-protocol-" + release + ".jar");
      assertThat(jar).exists();
      return jar.toUri().toURL();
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

  /** A {@link CompatSide} of either loader, called by name. */
  private record Side(Object side) implements AutoCloseable {
    static Side of(ClassLoader loader, String name, boolean server) throws Exception {
      return new Side(loader.loadClass(CompatSide.class.getName()).getConstructor(String.class, boolean.class)
          .newInstance(name, server));
    }

    Object call(String method, Object... args) throws Exception {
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

    @Override
    public void close() {
      try {
        call("close");
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }
  }

  /** What one side sends reaches the other in order, on a thread of its own. */
  private static ExecutorService wire() {
    return Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().factory());
  }

  private static Consumer<byte[]> messages(ExecutorService wire, Side to) {
    return message -> put(wire, () -> to.call("received", (Object) message));
  }

  private static Consumer<String> close(ExecutorService wire, Side to) {
    return reason -> put(wire, () -> to.call("linkClosed", reason));
  }

  private static void put(ExecutorService wire, java.util.concurrent.Callable<Object> what) {
    try {
      var unused = wire.submit(what);
    } catch (RejectedExecutionException e) {
      // the connection is over
    }
  }

  private static void connect(Side connecting, Side listening, List<ExecutorService> wires) throws Exception {
    // what the connection before still had to say must not reach this one
    for (ExecutorService before : wires) {
      before.shutdown();
      assertThat(before.awaitTermination(20, TimeUnit.SECONDS)).isTrue();
    }
    ExecutorService toListening = wire();
    ExecutorService toConnecting = wire();
    wires.add(toListening);
    wires.add(toConnecting);
    listening.call("start", false, messages(toConnecting, connecting), close(toConnecting, connecting));
    connecting.call("start", true, messages(toListening, listening), close(toListening, listening));
  }

  private static void awaitGot(Side side, List<String> expected) throws Exception {
    long end = System.nanoTime() + 20_000_000_000L;
    while (((List<?>) side.call("got")).size() < expected.size() && System.nanoTime() < end) {
      Thread.sleep(5);
    }
    assertThat(side.call("got")).isEqualTo(expected);
  }

  @ParameterizedTest(name = "{0}: it connects {1}, it makes the code {2}")
  @MethodSource("everyWay")
  void theyPairTalkConnectAgainAndUnpair(String release, boolean oldConnects, boolean oldMakes) throws Exception {
    List<ExecutorService> wires = new ArrayList<>();
    try (Released loader = new Released(release);
        Side old = Side.of(loader, "old-side", oldConnects);
        Side now = Side.of(getClass().getClassLoader(), "new-side", !oldConnects)) {
      assertThat(old.side().getClass().getClassLoader()).isSameAs(loader);
      assertThatThrownBy(() -> loader.loadClass(Session.class.getName()).getMethod("unpairingAnswered"))
          .as("the released jar, not this build's").isInstanceOf(NoSuchMethodException.class);
      Side maker = oldMakes ? old : now;
      Side paster = oldMakes ? now : old;
      paster.call("paste", maker.call("makeCode"));
      Side connecting = oldConnects ? old : now;
      Side listening = oldConnects ? now : old;

      String text = "x".repeat(150_000);
      List<String> message = List.of("msg signup " + text + " 1", "chunk @0 40000 bytes, first 7",
          "chunk @40000 30000 bytes, first 9");
      for (String connection : List.of("first, with the code", "second, with the pinned keys")) {
        connect(connecting, listening, wires);
        assertThat(old.call("awaitOpened")).as(connection).isEqualTo("new-side");
        assertThat(now.call("awaitOpened")).as(connection).isEqualTo("old-side");
        old.call("send", text);
        now.call("send", text);
        awaitGot(now, message);
        awaitGot(old, message);
        if (connection.startsWith("first")) {
          now.call("closeSession", "back soon");
          assertThat(old.call("awaitClosed")).isEqualTo("back soon");
          now.call("awaitClosed");
        }
      }
      maker.call("unpair", "unpaired by the maker");
      assertThat(paster.call("awaitClosed")).isEqualTo("unpaired by the maker");
      assertThat(paster.call("otherSideUnpaired")).isEqualTo(true);
      // whichever of them unpaired: an old side does not answer, and an answer changes nothing for it
      // (0.3.2 and 0.3.3 may put words before it, when the other side is quicker to close)
      assertThat((String) maker.call("awaitClosed")).endsWith("unpaired by the maker");
      if (maker == now) {
        // an old side that has not closed yet takes the answer for an unpairing too: of the same pairing
        assertThat(maker.call("otherSideUnpaired")).isEqualTo(false);
      }
      assertThat(now.call("awaitUnpairingAnswered")).isEqualTo(false);

      connect(connecting, listening, wires);
      assertThat((String) paster.call("awaitClosed")).contains("not paired");
      assertThat(paster.call("otherSideUnpaired")).isEqualTo(false);
    } finally {
      wires.forEach(ExecutorService::shutdownNow);
    }
  }

  /** The side of a released version refuses a code of another purpose in the words it has always had. */
  @ParameterizedTest
  @ValueSource(strings = {"0.3.2", "0.3.3", "0.4.0"})
  void aReleasedSideRefusesACodeOfAnotherPurposeInWords(String release) throws Exception {
    try (Released loader = new Released(release); Side old = Side.of(loader, "old-side", true)) {
      String code = PurposeTest.code(PurposeTest.OTHER).text();
      assertThatThrownBy(() -> old.call("paste", code)).hasMessage(
          "this is not a Modcron Bridge pairing code (it should start with \"mcb1:\")");
    }
  }
}
