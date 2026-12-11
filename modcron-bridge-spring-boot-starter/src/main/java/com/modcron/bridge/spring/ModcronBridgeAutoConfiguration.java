package com.modcron.bridge.spring;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.BridgeEvent;
import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.BridgeListener;
import com.modcron.bridge.BridgeStatus;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurationPackages;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.type.filter.AnnotationTypeFilter;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.RouterFunctions;
import org.springframework.web.servlet.function.ServerResponse;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;

/**
 * Sets up the bridge in a Spring Boot web app: the {@link Bridge} from the {@code modcron.bridge.*} settings, its
 * WebSocket endpoint on the app's own port, the {@link BridgeEvent} records found in the app's packages, the
 * {@link BridgeHandler} methods of its beans, Spring events when Modcron comes and goes, the pairing page, a health
 * indicator and counts.
 */
@AutoConfiguration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@EnableConfigurationProperties(ModcronBridgeProperties.class)
public class ModcronBridgeAutoConfiguration {
  private static final Logger LOG = Logger.getLogger(ModcronBridgeAutoConfiguration.class.getName());

  /** Made by Spring Boot. */
  public ModcronBridgeAutoConfiguration() {}

  /**
   * The bridge, with the events found in the app's packages.
   *
   * @param properties the settings
   * @param beanFactory to find the app's packages
   * @param publisher for up and down events
   * @return the bridge
   */
  @Bean(destroyMethod = "close")
  @ConditionalOnMissingBean
  public Bridge modcronBridge(ModcronBridgeProperties properties, BeanFactory beanFactory,
      ApplicationEventPublisher publisher) {
    if (properties.name() == null || properties.name().isBlank()) {
      throw new IllegalStateException("set modcron.bridge.name: the app's name, as Modcron shows it");
    }
    Bridge bridge = Bridge.builder().name(properties.name()).dataDir(properties.dataDir())
        .maxMessageBytes(properties.maxMessageBytes()).windowBytes(properties.windowBytes())
        .outboxLimits(properties.outbox().maxMessages(), properties.outbox().maxBytes())
        .events(findEvents(beanFactory).toArray(Class<?>[]::new)).build();
    bridge.addListener(new BridgeListener() {
      @Override
      public void up(BridgeStatus status) {
        publisher.publishEvent(new BridgeUpEvent(bridge, status));
      }

      @Override
      public void down(BridgeStatus status) {
        publisher.publishEvent(new BridgeDownEvent(bridge, status));
      }

      @Override
      public void givenUp(java.util.UUID messageId, String name, String words) {
        LOG.log(Level.WARNING, "modcron bridge: {0} to ''{1}'' given up: {2}", new Object[] {messageId, name, words});
      }
    });
    if (properties.pairWith() != null && !properties.pairWith().isBlank()) {
      try {
        bridge.pairWith(properties.pairWith());
      } catch (IllegalArgumentException e) {
        LOG.log(Level.WARNING, "modcron bridge: modcron.bridge.pair-with not taken: {0}", e.getMessage());
      }
    }
    return bridge;
  }

  /**
   * Gives the bridge the {@link BridgeHandler} methods of every bean, once all beans exist.
   *
   * @param bridge the bridge
   * @param beanFactory the beans
   * @return the registrar
   */
  @Bean
  public static SmartInitializingSingleton modcronBridgeHandlers(ObjectProvider<Bridge> bridge,
      ConfigurableListableBeanFactory beanFactory) {
    return () -> {
      Bridge target = bridge.getObject();
      for (String name : beanFactory.getBeanNamesForType(Object.class, false, false)) {
        Class<?> type = beanFactory.getType(name, false);
        if (type == null || !hasHandlers(ClassUtils.getUserClass(type))) {
          continue;
        }
        target.addHandlers(beanFactory.getBean(name));
      }
    };
  }

  /**
   * The WebSocket endpoint and the pairing page.
   */
  @Configuration(proxyBeanMethods = false)
  @EnableWebSocket
  public static class Endpoints {
    /** Made by Spring Boot. */
    public Endpoints() {}

    /**
     * The WebSocket endpoint.
     *
     * @param bridge the bridge
     * @return the handler
     */
    @Bean
    public BridgeWebSocketHandler modcronBridgeWebSocketHandler(Bridge bridge) {
      return new BridgeWebSocketHandler(bridge);
    }

    /**
     * Registers the endpoint at {@code modcron.bridge.path}.
     *
     * @param handler the handler
     * @param properties the settings
     * @return the configurer
     */
    @Bean
    public WebSocketConfigurer modcronBridgeWebSocket(BridgeWebSocketHandler handler,
        ModcronBridgeProperties properties) {
      return registry -> registry.addHandler(handler, properties.path());
    }

    /**
     * The pairing page at {@code modcron.bridge.admin-path}.
     *
     * @param bridge the bridge
     * @param properties the settings
     * @param admin who may use it
     * @return the routes
     */
    @Bean
    public RouterFunction<ServerResponse> modcronBridgePairingPage(Bridge bridge, ModcronBridgeProperties properties,
        ObjectProvider<ModcronBridgeAdmin> admin) {
      PairingPage page = new PairingPage(bridge, properties, admin.getIfAvailable());
      return RouterFunctions.route()
          .GET(properties.adminPath(), page::show)
          .POST(properties.adminPath(), page::make)
          .build();
    }
  }

  /** The health indicator, when Spring Boot's health support is there. */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnClass(HealthIndicator.class)
  public static class HealthSupport {
    /** Made by Spring Boot. */
    public HealthSupport() {}

    /**
     * Up when Modcron is connected; down otherwise, with the state, the reason and the counts.
     *
     * @param bridge the bridge
     * @return the indicator
     */
    @Bean
    @ConditionalOnMissingBean(name = "modcronBridgeHealthIndicator")
    public HealthIndicator modcronBridgeHealthIndicator(Bridge bridge) {
      return () -> {
        BridgeStatus status = bridge.status();
        Health.Builder health = status.isUp() ? Health.up() : Health.down();
        health.withDetail("state", status.state().name().toLowerCase(java.util.Locale.ROOT))
            .withDetail("since", String.valueOf(status.since()))
            .withDetail("waiting", status.counts().waiting())
            .withDetail("sent", status.counts().sent())
            .withDetail("failed", status.counts().failed())
            .withDetail("received", status.counts().received());
        if (status.otherSide() != null) {
          health.withDetail("otherSide", status.otherSide().name());
        }
        if (status.reason() != null) {
          health.withDetail("reason", status.reason());
        }
        return health.build();
      };
    }
  }

  /** The counts as Micrometer meters, when Micrometer is there. */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnClass(MeterRegistry.class)
  public static class Metrics {
    /** Made by Spring Boot. */
    public Metrics() {}

    /**
     * Registers {@code modcron.bridge.waiting} (a gauge) and {@code modcron.bridge.sent}, {@code .failed},
     * {@code .received} (counters).
     *
     * @param bridge the bridge
     * @param registries the registry, if there is one
     * @return a marker
     */
    @Bean
    public SmartInitializingSingleton modcronBridgeMeters(Bridge bridge, ObjectProvider<MeterRegistry> registries) {
      return () -> registries.ifAvailable(registry -> {
        Gauge.builder("modcron.bridge.waiting", bridge, b -> b.status().counts().waiting())
            .description("events in the outbox, not yet acknowledged").register(registry);
        FunctionCounter.builder("modcron.bridge.sent", bridge, b -> b.status().counts().sent())
            .description("messages Modcron acknowledged as taken").register(registry);
        FunctionCounter.builder("modcron.bridge.failed", bridge, b -> b.status().counts().failed())
            .description("messages refused, too large or given up").register(registry);
        FunctionCounter.builder("modcron.bridge.received", bridge, b -> b.status().counts().received())
            .description("messages handed to handlers").register(registry);
      });
    }
  }

  private static boolean hasHandlers(Class<?> type) {
    boolean[] found = {false};
    ReflectionUtils.doWithMethods(type, method -> found[0] = true,
        method -> AnnotatedElementUtils.hasAnnotation(method, BridgeHandler.class));
    return found[0];
  }

  private static List<Class<?>> findEvents(BeanFactory beanFactory) {
    List<Class<?>> events = new ArrayList<>();
    if (!AutoConfigurationPackages.has(beanFactory)) {
      return events;
    }
    ClassPathScanningCandidateComponentProvider scanner = new ClassPathScanningCandidateComponentProvider(false);
    scanner.addIncludeFilter(new AnnotationTypeFilter(BridgeEvent.class));
    for (String basePackage : AutoConfigurationPackages.get(beanFactory)) {
      for (var candidate : scanner.findCandidateComponents(basePackage)) {
        events.add(ClassUtils.resolveClassName(candidate.getBeanClassName(), beanFactory.getClass().getClassLoader()));
      }
    }
    return events;
  }
}
