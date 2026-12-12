package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.spring.testapp.TestApp;
import com.modcron.bridge.standin.ConnectorWire;
import com.modcron.bridge.standin.StandInModcron;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The starter in an app that has neither Spring Boot's health support nor Micrometer: their jars, and the actuator's,
 * are truly off the classpath (the {@code lean-classpath} execution in the starter's pom runs only this class). The app
 * starts, pairs with the stand-in over a real WebSocket, and an event it sends is taken and acknowledged.
 */
class LeanClasspathTest {
  @TempDir Path dir;

  @Test
  void withoutHealthSupportOrMicrometerOnTheClasspathTheAppStartsPairsAndSends() throws Exception {
    assertThatThrownBy(() -> Class.forName("org.springframework.boot.health.contributor.Health"))
        .isInstanceOf(ClassNotFoundException.class);
    assertThatThrownBy(() -> Class.forName("io.micrometer.core.instrument.MeterRegistry"))
        .isInstanceOf(ClassNotFoundException.class);

    TestApp.RECORD.clear();
    ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    StarterTest.Flows flows = new StarterTest.Flows();
    RunningApp app = new RunningApp(dir.resolve("app"));
    StandInModcron modcron = null;
    try {
      app.start();
      assertThat(app.get("/actuator/health", false).statusCode()).isEqualTo(404);
      String code = app.makeCode();
      modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
          new ConnectorWire(app.address(), scheduler, new Random(1), Duration.ofMillis(50)), flows);
      modcron.paste(code);
      modcron.start();
      assertThat(modcron.awaitUp(Duration.ofSeconds(10)).name()).isEqualTo("test-app");

      app.bridge().send(new TestApp.Signup(1, "a@example.com"));
      StarterTest.await(() -> flows.taken.contains("signup 1"));
      StarterTest.await(() -> app.bridge().status().counts().sent() == 1
          && app.bridge().status().counts().waiting() == 0);
    } finally {
      if (modcron != null) {
        modcron.close();
      }
      app.close();
      scheduler.shutdownNow();
    }
  }
}
