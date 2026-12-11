package com.modcron.bridge.spring;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.BridgeStatus;
import com.modcron.bridge.protocol.pairing.PairingCode;
import jakarta.servlet.http.HttpServletRequest;
import java.lang.reflect.Method;
import java.net.URI;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;
import org.springframework.web.util.HtmlUtils;

/**
 * The small pairing page: the bridge's state, and a button that makes a pairing code for Modcron. Open only to whom
 * the app's {@link ModcronBridgeAdmin} allows.
 */
public class PairingPage {
  private final Bridge bridge;
  private final ModcronBridgeProperties properties;
  private final ModcronBridgeAdmin admin;

  /**
   * Makes the page.
   *
   * @param bridge the bridge
   * @param properties the settings (address, paths)
   * @param admin who may use it, or null (then nobody may)
   */
  public PairingPage(Bridge bridge, ModcronBridgeProperties properties, ModcronBridgeAdmin admin) {
    this.bridge = bridge;
    this.properties = properties;
    this.admin = admin;
  }

  /**
   * Shows the state and the button.
   *
   * @param request the request
   * @return the page
   */
  public ServerResponse show(ServerRequest request) {
    ServerResponse refused = refuse(request);
    if (refused != null) {
      return refused;
    }
    return html(HttpStatus.OK, status() + form(request.servletRequest()));
  }

  /**
   * Makes a new pairing code and shows it.
   *
   * @param request the request
   * @return the page with the code
   */
  public ServerResponse make(ServerRequest request) {
    ServerResponse refused = refuse(request);
    if (refused != null) {
      return refused;
    }
    PairingCode code = bridge.newPairingCode(address(request.servletRequest()));
    String body = "<h2>Pairing code</h2>"
        + "<p>Paste this into a new <b>Bridge pairing</b> in Modcron before " + escape(code.expires().toString())
        + ". It works once.</p>"
        + "<textarea readonly rows=\"6\" cols=\"80\">" + escape(code.text()) + "</textarea>"
        + "<p>This app's fingerprint: <code>" + escape(code.fingerprint()) + "</code> (Modcron checks it).</p>"
        + "<p>Address in the code: <code>" + escape(String.valueOf(code.address())) + "</code></p>"
        + status();
    return html(HttpStatus.OK, body);
  }

  private ServerResponse refuse(ServerRequest request) {
    if (admin == null) {
      return html(HttpStatus.FORBIDDEN, "<p>The pairing page is not open: declare a ModcronBridgeAdmin bean that "
          + "checks your admin login.</p>");
    }
    if (!admin.allows(request.servletRequest())) {
      return html(HttpStatus.FORBIDDEN, "<p>Only an admin may pair this app with Modcron.</p>");
    }
    return null;
  }

  private String status() {
    BridgeStatus status = bridge.status();
    StringBuilder out = new StringBuilder("<h2>State</h2><ul>");
    out.append("<li>").append(escape(status.state().name().toLowerCase(java.util.Locale.ROOT)))
        .append(" since ").append(escape(String.valueOf(status.since()))).append("</li>");
    if (status.otherSide() != null) {
      out.append("<li>Paired with ").append(escape(status.otherSide().name())).append("</li>");
    }
    if (status.reason() != null) {
      out.append("<li>").append(escape(status.reason())).append("</li>");
    }
    BridgeStatus.Counts counts = status.counts();
    out.append("<li>").append(counts.waiting()).append(" waiting, ").append(counts.sent()).append(" sent, ")
        .append(counts.failed()).append(" failed, ").append(counts.received()).append(" received</li></ul>");
    return out.toString();
  }

  private String form(HttpServletRequest request) {
    return "<form method=\"post\">" + csrfField(request)
        + "<p><button type=\"submit\">Make a pairing code</button> (this ends the current pairing)</p></form>";
  }

  private URI address(HttpServletRequest request) {
    if (properties.address() != null) {
      return properties.address();
    }
    URI base = ServletUriComponentsBuilder.fromContextPath(request).path(properties.path()).build().toUri();
    String scheme = "https".equals(base.getScheme()) ? "wss" : "ws";
    return URI.create(scheme + base.toString().substring(base.getScheme().length()));
  }

  /** Adds the CSRF field of a security library that put a token in the request, without depending on it. */
  private static String csrfField(HttpServletRequest request) {
    Object token = request.getAttribute("_csrf");
    if (token == null) {
      return "";
    }
    try {
      Method name = token.getClass().getMethod("getParameterName");
      Method value = token.getClass().getMethod("getToken");
      return "<input type=\"hidden\" name=\"" + escape(String.valueOf(name.invoke(token))) + "\" value=\""
          + escape(String.valueOf(value.invoke(token))) + "\">";
    } catch (ReflectiveOperationException e) {
      return "";
    }
  }

  private static ServerResponse html(HttpStatus status, String body) {
    String page = "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>Modcron Bridge</title>"
        + "<meta name=\"robots\" content=\"noindex\"></head><body><h1>Modcron Bridge</h1>" + body + "</body></html>";
    return ServerResponse.status(status).contentType(MediaType.TEXT_HTML)
        .header("Cache-Control", "no-store").body(page);
  }

  private static String escape(String text) {
    return HtmlUtils.htmlEscape(text);
  }
}
