package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.spring.testapp.TestApp;
import com.modcron.bridge.standin.MemoryWire;
import com.modcron.bridge.standin.StandInModcron;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurationPackage;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Health support and Micrometer are optional dependencies of the starter: an app without them starts, with no health
 * indicator and no meters, and its bridge works.
 *
 * <p>The {@link FilteredClassLoader} hides the two classes from the starter's {@code @ConditionalOnClass} checks only;
 * the starter's own classes still load from the full test classpath. So a missing guard shows here as a health
 * indicator or meters that should not be there, not as a {@code NoClassDefFoundError}.
 */
class WithoutHealthOrMetricsTest {
  /** An app's own handler. */
  public static final class Credit {
    /** Made by the app's configuration. */
    public Credit() {}

    /**
     * Answers a credit check.
     *
     * @param request the request
     * @return the score
     */
    @BridgeHandler(name = "credit-check", description = "Checks credit")
    public TestApp.CreditCheck check(TestApp.CreditRequest request) {
      return new TestApp.CreditCheck(request.seq(), 77);
    }
  }

  /** The app: its handler, and its package, where the starter finds its events. */
  @Configuration(proxyBeanMethods = false)
  @AutoConfigurationPackage
  static class App {
    @Bean
    Credit credit() {
      return new Credit();
    }
  }

  /** The stand-in's flows. */
  public static final class Flows {
    final List<String> taken = new CopyOnWriteArrayList<>();

    /** Made by the test. */
    public Flows() {}

    /**
     * Takes signups.
     *
     * @param signup the event
     */
    @BridgeHandler(name = "signup", description = "Takes signups")
    public void signup(TestApp.Signup signup) {
      taken.add("signup " + signup.seq());
    }
  }

  @TempDir Path dir;

  private WebApplicationContextRunner runner() {
    return new WebApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(ModcronBridgeAutoConfiguration.class))
        .withUserConfiguration(App.class)
        .withPropertyValues("modcron.bridge.name=lean-app", "modcron.bridge.data-dir=" + dir.resolve("app"));
  }

  @Test
  void withoutHealthSupportOrMicrometerTheAppStartsAndItsBridgeWorks() {
    runner().withClassLoader(new FilteredClassLoader(HealthIndicator.class, MeterRegistry.class)).run(context -> {
      assertThat(context).hasNotFailed();
      assertThat(context).doesNotHaveBean(ModcronBridgeAutoConfiguration.HealthSupport.class);
      assertThat(context).doesNotHaveBean("modcronBridgeHealthIndicator");
      assertThat(context).doesNotHaveBean(ModcronBridgeAutoConfiguration.Metrics.class);
      assertThat(context).doesNotHaveBean("modcronBridgeMeters");

      Bridge bridge = context.getBean(Bridge.class);
      Flows flows = new Flows();
      StandInModcron modcron = new StandInModcron(StandInModcron.Settings.of("modcron-1", dir.resolve("modcron")),
          new MemoryWire(() -> bridge, 20), flows);
      try {
        modcron.paste(bridge.newPairingCode(URI.create("ws://localhost:8080/modcron-bridge")).text());
        modcron.start();
        assertThat(modcron.awaitUp(Duration.ofSeconds(10)).name()).isEqualTo("lean-app");

        bridge.send(new TestApp.Signup(1, "a@example.com"));
        StarterTest.await(() -> flows.taken.contains("signup 1"));
        Frame.Answer answer = modcron.call("credit-check", new TestApp.CreditRequest(5), Duration.ofSeconds(5))
            .get(5, TimeUnit.SECONDS);
        assertThat(answer.payload().get("score").asInt()).isEqualTo(77);
      } finally {
        modcron.close();
      }
    });
  }

  @Test
  void withBothThereTheIndicatorAndTheMetersAreMade() {
    runner().run(context -> {
      assertThat(context).hasNotFailed();
      assertThat(context).hasBean("modcronBridgeHealthIndicator");
      assertThat(context).hasBean("modcronBridgeMeters");
    });
  }
}
