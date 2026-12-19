package com.modcron.bridge.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.modcron.bridge.Bridge;
import java.net.URI;
import java.nio.file.Path;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.AnnotationConfigUtils;
import org.springframework.context.annotation.Configuration;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.mock.web.MockServletContext;
import org.springframework.security.web.csrf.CsrfFilter;
import org.springframework.security.web.csrf.HttpSessionCsrfTokenRepository;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.support.GenericWebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.RouterFunctions;

/**
 * The pairing page behind Spring Security's own CSRF filter: the request's token is Spring Security's deferred one,
 * whose class is not public, and the form must still carry it, so that its POST is let through.
 */
class CsrfPairingPageTest {
  private static final Pattern FIELD =
      Pattern.compile("<input type=\"hidden\" name=\"([^\"]+)\" value=\"([^\"]+)\">");

  /** Spring MVC, with the functional routes. */
  @Configuration(proxyBeanMethods = false)
  @EnableWebMvc
  static class Mvc {}

  @TempDir Path dir;
  private Bridge bridge;
  private GenericWebApplicationContext context;

  @AfterEach
  void stop() {
    if (context != null) {
      context.close();
    }
    if (bridge != null) {
      bridge.close();
    }
  }

  @Test
  void theFormCarriesSpringSecuritysDeferredCsrfTokenAndItsPostIsLetThrough() throws Exception {
    bridge = Bridge.builder().name("shop").dataDir(dir.resolve("bridge")).build();
    ModcronBridgeProperties properties = new ModcronBridgeProperties("shop", "/modcron-bridge", dir.resolve("bridge"),
        URI.create("ws://localhost:8090/modcron-bridge"), "/admin/modcron-bridge", null,
        Bridge.DEFAULT_MAX_MESSAGE_BYTES, Bridge.DEFAULT_WINDOW_BYTES,
        new ModcronBridgeProperties.Outbox(Bridge.DEFAULT_OUTBOX_MESSAGES, Bridge.DEFAULT_OUTBOX_BYTES));
    PairingPage page = new PairingPage(bridge, properties, request -> true);
    GenericWebApplicationContext web = new GenericWebApplicationContext(new MockServletContext());
    AnnotationConfigUtils.registerAnnotationConfigProcessors(web);
    web.registerBean(Mvc.class);
    web.registerBean("pairingPage", RouterFunction.class, () -> RouterFunctions.route()
        .GET("/admin/modcron-bridge", page::show)
        .POST("/admin/modcron-bridge", page::make)
        .build());
    web.refresh();
    context = web;
    MockMvc mvc = MockMvcBuilders.webAppContextSetup(web)
        .addFilters(new CsrfFilter(new HttpSessionCsrfTokenRepository()))
        .build();
    MockHttpSession session = new MockHttpSession();

    MvcResult shown = mvc.perform(get("/admin/modcron-bridge").session(session)).andReturn();

    assertThat(shown.getResponse().getStatus()).isEqualTo(200);
    String form = shown.getResponse().getContentAsString();
    Matcher field = FIELD.matcher(form);
    assertThat(field.find()).as("a CSRF field in the form: %s", form).isTrue();
    assertThat(field.group(1)).isEqualTo("_csrf");

    MvcResult made = mvc.perform(post("/admin/modcron-bridge").session(session)
        .param(field.group(1), field.group(2))).andReturn();

    assertThat(made.getResponse().getStatus()).isEqualTo(200);
    assertThat(made.getResponse().getContentAsString()).contains("Pairing code", "mcb1:");
  }
}
