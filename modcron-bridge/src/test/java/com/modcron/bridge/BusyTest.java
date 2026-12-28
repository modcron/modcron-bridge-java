package com.modcron.bridge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.standin.MemoryWire;
import com.modcron.bridge.standin.StandInModcron;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Modcron answering {@code busy} for a name: how long the app holds that name back, and what a call says. */
class BusyTest {
  record CreditRequest(String company) {}

  record CreditCheck(String company, int score) {}

  /** The stand-in's flows. */
  public static final class Flows {
    /** {@code slow-check} has a call in hand, and keeps it until {@link #finish} is counted down. */
    final CountDownLatch inHand = new CountDownLatch(1);
    final CountDownLatch finish = new CountDownLatch(1);

    @BridgeHandler(name = "credit-check", description = "Checks a company")
    public CreditCheck creditCheck(CreditRequest request) {
      return new CreditCheck(request.company(), 42);
    }

    @BridgeHandler(name = "slow-check", description = "Checks a company, slowly")
    public CreditCheck slowCheck(CreditRequest request) throws InterruptedException {
      inHand.countDown();
      finish.await(30, TimeUnit.SECONDS);
      return new CreditCheck(request.company(), 7);
    }
  }

  @TempDir Path dir;
  private final Flows flows = new Flows();
  private Bridge app;
  private StandInModcron modcron;
  private MemoryWire wire;

  @AfterEach
  void stop() {
    // first: closing the stand-in waits for the handlers that are running
    flows.finish.countDown();
    if (modcron != null) {
      modcron.close();
    }
    if (app != null) {
      app.close();
    }
  }

  private void connect(Duration firstBusyWait) throws Exception {
    connect(firstBusyWait, true);
  }

  private void connect(Duration firstBusyWait, boolean named) throws Exception {
    app = Bridge.builder().name("investor-site").dataDir(dir.resolve("app")).firstBusyWait(firstBusyWait).build();
    wire = new MemoryWire(() -> app, 50);
    modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")), wire, flows);
    if (!named) {
      modcron.sayNoName();
    }
    app.pairWith(modcron.makeCode().text());
    modcron.start();
    modcron.awaitUp(Duration.ofSeconds(5));
    BridgeTest.awaitTrue(() -> app.status().isUp());
  }

  @Test
  void aNewConnectionStartsEveryNameAfreshThoughTheOldOneHeldItBusy() throws Exception {
    connect(Duration.ofMillis(250));
    // busy answered 5 times: the app holds the name back 0.25, 0.5, 1 and 2 s, and then 4 s
    modcron.answerBusyTo("credit-check");
    CompletableFuture<CreditCheck> call = CompletableFuture.supplyAsync(
        () -> app.call("credit-check", new CreditRequest("Acme"), Duration.ofSeconds(60), CreditCheck.class));
    BridgeTest.awaitTrue(() -> modcron.busyAnswered() >= 5);
    modcron.answerBusyTo(null);
    int closedBefore = modcron.closeReasons().size();

    modcron.cut();
    BridgeTest.awaitTrue(() -> modcron.closeReasons().size() > closedBefore && modcron.isUp());
    long upAt = System.nanoTime();

    // busy was said on the old connection: on the new one the call goes at once, not after the rest of the 4 s
    assertThat(call.get(10, TimeUnit.SECONDS).score()).isEqualTo(42);
    assertThat(Duration.ofNanos(System.nanoTime() - upAt)).isLessThan(Duration.ofSeconds(2));
    assertThat(modcron.busyAnswered()).isEqualTo(5);
  }

  @Test
  void aCallAnsweredBusyUntilItsTimeRunsOutSaysSo() throws Exception {
    connect(Duration.ofMillis(200));
    // busy at about 0, 0.2, 0.6 and 1.4 s, the last holding the name until 3 s: the 2 s limit falls in that hold
    modcron.answerBusyTo("credit-check");

    assertThatThrownBy(() -> app.call("credit-check", new CreditRequest("Acme"), Duration.ofSeconds(2),
        CreditCheck.class))
        .isInstanceOf(BridgeTimedOut.class)
        .hasMessageMatching("no answer within 2 seconds: modcron-1 answered busy (once|\\d+ times), withdrawn");
  }

  @Test
  void aSideWhoseHelloHasNoNameIsCalledTheOtherSideWhenACallRunsOutOfTime() throws Exception {
    connect(Duration.ofMillis(200), false);
    modcron.answerBusyTo("credit-check");

    assertThatThrownBy(() -> app.call("credit-check", new CreditRequest("Acme"), Duration.ofSeconds(2),
        CreditCheck.class))
        .isInstanceOf(BridgeTimedOut.class)
        .hasMessageMatching("no answer within 2 seconds: the other side answered busy (once|\\d+ times), withdrawn");
    // the stand-in says it took a call only when the handler returns, and this one does not return before the call has
    // ended: no word can cross the withdrawal
    assertThatThrownBy(() -> app.call("slow-check", new CreditRequest("Acme"), Duration.ofSeconds(1),
        CreditCheck.class))
        .isInstanceOf(BridgeTimedOut.class)
        .hasMessage("no answer within 1 second: withdrawn; no word yet from the other side");
    assertThat(flows.inHand.getCount()).isZero();
  }

  @Test
  void aCallTakenButNotAnsweredInTimeSaysSo() throws Exception {
    connect(Duration.ofMillis(200), false);
    String words = "taken by the other side, but no answer within 1 second";

    // the word comes while the caller still waits
    modcron.sayTakenAndNeverAnswer("credit-check");
    assertThatThrownBy(() -> app.call("credit-check", new CreditRequest("Acme"), Duration.ofSeconds(1),
        CreditCheck.class))
        .isInstanceOf(BridgeTimedOut.class)
        .hasMessage(words);

    // the word comes only after the caller has withdrawn the call
    modcron.sayTakenWhenWithdrawn("slow-check");
    assertThatThrownBy(() -> app.call("slow-check", new CreditRequest("Acme"), Duration.ofSeconds(1),
        CreditCheck.class))
        .isInstanceOf(BridgeTimedOut.class)
        .hasMessage(words);
  }
}
