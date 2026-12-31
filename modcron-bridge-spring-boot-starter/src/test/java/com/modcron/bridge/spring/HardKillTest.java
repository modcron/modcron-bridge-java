package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.BridgeContext;
import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.spring.testapp.ForkedApp;
import com.modcron.bridge.spring.testapp.TestApp;
import com.modcron.bridge.standin.ConnectorWire;
import com.modcron.bridge.standin.StandInModcron;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * The app in a process of its own, killed hard ({@code destroyForcibly}) twice in the middle of the traffic and started
 * again from its files: nothing lost, order per name kept, the app's events never handed on twice, and of Modcron's
 * messages only the one in the app's hand at a kill (handler run, acknowledgement not yet on disk) handed on again,
 * with the same message id. Only a kill proves that the outbox and the ids seen are on disk when they must be. Fixed
 * seed.
 */
class HardKillTest {
  static final long SEED = 20261211L;
  static final int EVENTS = 30_000;
  static final int SENDS = 10_000;
  static final int KILLS = 2;
  /** Longer than a silent connection is kept (45 s) and made again. */
  static final Duration STANDSTILL = Duration.ofSeconds(90);

  /** The stand-in's flows: what it took, in order, with message ids. */
  public static final class Flows {
    final Map<String, List<Integer>> seqs = new ConcurrentHashMap<>();
    final Map<UUID, AtomicInteger> byId = new ConcurrentHashMap<>();

    @BridgeHandler(name = "signup", description = "Takes signups")
    public void signup(JsonNode payload, BridgeContext context) {
      record("signup", payload, context);
    }

    @BridgeHandler(name = "visit", description = "Takes visits")
    public void visit(JsonNode payload, BridgeContext context) {
      record("visit", payload, context);
    }

    @BridgeHandler(name = "credit-check", description = "Checks credit")
    public TestApp.CreditCheck creditCheck(TestApp.CreditRequest request) {
      return new TestApp.CreditCheck(request.seq(), 1);
    }

    private void record(String name, JsonNode payload, BridgeContext context) {
      byId.computeIfAbsent(context.messageId(), id -> new AtomicInteger()).incrementAndGet();
      seqs.computeIfAbsent(name, k -> new CopyOnWriteArrayList<>()).add(payload.get("seq").asInt());
    }

    int size(String name) {
      List<Integer> list = seqs.get(name);
      return list == null ? 0 : list.size();
    }
  }

  @TempDir Path dir;
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final Flows flows = new Flows();
  private final int port = freePort();
  private Process app;
  private StandInModcron modcron;

  @AfterEach
  void stop() throws InterruptedException {
    if (modcron != null) {
      modcron.close();
    }
    if (app != null) {
      app.destroyForcibly().waitFor();
    }
    scheduler.shutdownNow();
  }

  @Test
  void theAppKilledHardTwiceLosesNothingAndHandsOnAgainOnlyTheMessageInHand() throws Exception {
    Random random = new Random(SEED);
    startApp();
    String code = makeCode();
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
        new ConnectorWire(URI.create("ws://localhost:" + port + "/modcron-bridge"), scheduler, new Random(SEED),
            Duration.ofMillis(50)), flows);
    modcron.paste(code);
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(30));
    // Modcron's sends keep pace with the app's events, so a kill finds both directions in the middle
    Thread sender = Thread.ofPlatform().name("modcron-sends").start(() -> {
      for (int i = 0; i < SENDS; i++) {
        long due = (long) i * EVENTS / SENDS;
        while (flows.size("signup") < due) {
          try {
            Thread.sleep(2);
          } catch (InterruptedException e) {
            return;
          }
        }
        modcron.send("create-invite", new TestApp.InviteRequest(i, "x"));
      }
    });

    int kills = 0;
    List<String> killedAt = new ArrayList<>();
    while (kills < KILLS) {
      int threshold = EVENTS * (kills + 1) / (KILLS + 1) + random.nextInt(EVENTS / 10);
      awaitArrivals(() -> flows.size("signup") >= threshold);
      Thread.sleep(random.nextInt(300));
      killedAt.add("signup " + flows.size("signup") + ", visit " + flows.size("visit") + ", sends "
          + journal().size());
      app.destroyForcibly().waitFor();
      kills++;
      startApp();
    }
    awaitArrivals(() -> distinct(flows.seqs.get("signup")) == EVENTS && distinct(flows.seqs.get("visit")) == EVENTS
        && distinctSeqs(journal()) == SENDS && modcron.waiting() == 0);
    app.destroyForcibly().waitFor();
    app = null;
    sender.join();

    List<String[]> journal = journal();
    Map<UUID, Integer> handlerRuns = new HashMap<>();
    List<Integer> sendSeqs = new ArrayList<>();
    for (String[] line : journal) {
      handlerRuns.merge(UUID.fromString(line[0]), 1, Integer::sum);
      sendSeqs.add(Integer.parseInt(line[1]));
    }
    long handedOnAgain = handlerRuns.values().stream().filter(n -> n > 1).count();
    System.out.printf("hard kill: killed at [%s]; %d events each and %d sends; app's handler ran again for %d "
        + "messages, signup seqs repeated %d, visit seqs repeated %d%n", String.join("; ", killedAt), EVENTS, SENDS,
        handedOnAgain, repeats(flows.seqs.get("signup")), repeats(flows.seqs.get("visit")));

    // the app's events: every message id handed on once, every number there, in order
    assertThat(flows.byId.values()).allSatisfy(n -> assertThat(n.get()).as("handed on once").isEqualTo(1));
    for (String name : List.of("signup", "visit")) {
      List<Integer> seqs = flows.seqs.get(name);
      assertThat(distinct(seqs)).as(name + " all there").isEqualTo(EVENTS);
      assertThat(seqs).as(name + " in order").isSorted();
      // a kill between send() returning and the forked app's own counter may make it send a number again, under a
      // new message id: that is the app sending twice, not the bridge, and happens at most once per kill
      assertThat(repeats(seqs)).as(name + " numbers sent again by the app").isLessThanOrEqualTo(KILLS);
    }

    // Modcron's messages to the app: all there, in order, each message id handed on once
    assertThat(distinctSeqs(journal)).isEqualTo(SENDS);
    assertThat(sendSeqs).as("sends in order").isSorted();
    // a kill can catch the one message in hand whose handler ran but whose acknowledgement was not on disk yet:
    // Modcron sends it again, with the same message id (BridgeContext.messageId(), for a handler that must not run
    // twice). At most one per kill, and never a different id for the same message.
    assertThat(handlerRuns.values()).as("handler runs per message").allSatisfy(n -> assertThat(n).isLessThanOrEqualTo(2));
    assertThat(handerRunsOverOne(handlerRuns)).as("run again after a kill").isLessThanOrEqualTo(KILLS);
    Map<String, UUID> idOfSeq = new HashMap<>();
    for (String[] line : journal) {
      UUID before = idOfSeq.putIfAbsent(line[1], UUID.fromString(line[0]));
      assertThat(before == null || before.toString().equals(line[0])).as("one message id per send").isTrue();
    }
  }

  private static long handerRunsOverOne(Map<UUID, Integer> runs) {
    return runs.values().stream().filter(n -> n > 1).count();
  }

  private static int distinct(List<Integer> list) {
    return list == null ? 0 : (int) list.stream().distinct().count();
  }

  private static long repeats(List<Integer> list) {
    return list.size() - list.stream().distinct().count();
  }

  private static int distinctSeqs(List<String[]> journal) {
    return (int) journal.stream().map(line -> line[1]).distinct().count();
  }

  private List<String[]> journal() {
    Path file = dir.resolve("journal.txt");
    if (!Files.exists(file)) {
      return List.of();
    }
    try {
      List<String[]> lines = new ArrayList<>();
      for (String line : Files.readAllLines(file)) {
        String[] parts = line.split(" ");
        if (parts.length == 3) {
          lines.add(parts);
        }
      }
      return List.copyOf(lines);
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  private void startApp() throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    ProcessBuilder builder = new ProcessBuilder(java, "-Xmx256m", "-cp", System.getProperty("java.class.path"),
        "-Dtestapp.journal=" + dir.resolve("journal.txt"), ForkedApp.class.getName(), "--server.port=" + port,
        "--modcron.bridge.data-dir=" + dir.resolve("app"), "--forked.events=" + EVENTS);
    builder.redirectErrorStream(true);
    builder.redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve("app.log").toFile()));
    app = builder.start();
    await(() -> {
      try {
        return get("/admin/modcron-bridge").statusCode() == 200;
      } catch (IOException e) {
        return false;
      }
    }, 60);
  }

  private String makeCode() throws IOException {
    HttpResponse<String> page = send(HttpRequest.newBuilder(URI.create("http://localhost:" + port
        + "/admin/modcron-bridge")).header("X-Test-Admin", "let-me-in").POST(HttpRequest.BodyPublishers.noBody()));
    Matcher matcher = Pattern.compile("mcb1:[A-Za-z0-9_-]+").matcher(page.body());
    assertThat(matcher.find()).isTrue();
    return matcher.group();
  }

  private HttpResponse<String> get(String path) throws IOException {
    return send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
        .header("X-Test-Admin", "let-me-in").GET());
  }

  private static HttpResponse<String> send(HttpRequest.Builder request) throws IOException {
    try (HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request.timeout(Duration.ofSeconds(5)).build(), HttpResponse.BodyHandlers.ofString());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    }
  }

  /**
   * Waits for as long as messages go on arriving, however slowly the machine runs: it fails when none has for
   * {@link #STANDSTILL}. Counted are the different numbers that have arrived, both ways, so that a message handed on
   * again and again is no arrival, and the wait ends at the latest when all are there.
   */
  private void awaitArrivals(BooleanSupplier condition) throws Exception {
    int arrived = -1;
    long last = System.nanoTime();
    while (!condition.getAsBoolean()) {
      if (!app.isAlive()) {
        throw new AssertionError("the app stopped on its own:\n" + logTail());
      }
      int now = distinct(flows.seqs.get("signup")) + distinct(flows.seqs.get("visit")) + distinctSeqs(journal());
      if (now > arrived) {
        arrived = now;
        last = System.nanoTime();
      } else if (System.nanoTime() - last > STANDSTILL.toNanos()) {
        throw new AssertionError("nothing more arrived for " + STANDSTILL.toSeconds() + " s: signup "
            + distinct(flows.seqs.get("signup")) + ", visit " + distinct(flows.seqs.get("visit")) + ", sends "
            + distinctSeqs(journal()) + ", waiting at Modcron " + modcron.waiting() + "; app log tail:\n" + logTail());
      }
      Thread.sleep(200);
    }
  }

  private void await(BooleanSupplier condition, int seconds) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("condition not met within " + seconds + " s; app log tail:\n" + logTail());
      }
      if (app != null && !app.isAlive()) {
        throw new AssertionError("the app stopped on its own:\n" + logTail());
      }
      Thread.sleep(50);
    }
  }

  private String logTail() throws IOException {
    Path log = dir.resolve("app.log");
    if (!Files.exists(log)) {
      return "";
    }
    List<String> lines = Files.readAllLines(log);
    return String.join("\n", lines.subList(Math.max(0, lines.size() - 30), lines.size()));
  }

  private static int freePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }
}
