package com.modcron.bridge.spring;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.spring.testapp.TestApp;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

/** The test app, run on a fixed port from a data folder, so it can be stopped and started again from its files. */
final class RunningApp implements AutoCloseable {
  private static final Pattern CODE = Pattern.compile("mcb1:[A-Za-z0-9_-]+");
  private final int port;
  private final Path dataDir;
  private final List<String> extra;
  private volatile ConfigurableApplicationContext context;

  RunningApp(Path dataDir, String... extraProperties) {
    this.port = freePort();
    this.dataDir = dataDir;
    this.extra = List.of(extraProperties);
  }

  RunningApp start() {
    List<String> properties = new ArrayList<>(List.of("server.port=" + port, "modcron.bridge.data-dir=" + dataDir));
    properties.addAll(extra);
    context = new SpringApplicationBuilder(TestApp.class).properties(properties.toArray(String[]::new)).run();
    return this;
  }

  void stop() {
    ConfigurableApplicationContext running = context;
    context = null;
    if (running != null) {
      running.close();
    }
  }

  Bridge bridge() {
    ConfigurableApplicationContext running = context;
    return running == null ? null : running.getBean(Bridge.class);
  }

  URI address() {
    return URI.create("ws://localhost:" + port + "/modcron-bridge");
  }

  HttpResponse<String> get(String path, boolean admin) {
    return http(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET(), admin);
  }

  /** Makes a pairing code on the pairing page, as an admin would. */
  String makeCode() {
    HttpResponse<String> page = http(HttpRequest.newBuilder(URI.create("http://localhost:" + port
        + "/admin/modcron-bridge")).POST(HttpRequest.BodyPublishers.noBody()), true);
    Matcher matcher = CODE.matcher(page.body());
    if (page.statusCode() != 200 || !matcher.find()) {
      throw new IllegalStateException("no code on the pairing page: " + page.statusCode() + " " + page.body());
    }
    return matcher.group();
  }

  private static HttpResponse<String> http(HttpRequest.Builder request, boolean admin) {
    if (admin) {
      request.header("X-Test-Admin", "let-me-in");
    }
    try (HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static int freePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public void close() {
    stop();
  }
}
