package com.modcron.bridge.spring;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Says who may use the pairing page: the app's admin login. Without a bean of this type the page refuses everyone, so
 * that nobody can pair a Modcron of their own with the app by accident of configuration.
 *
 * <pre>{@code
 * @Bean
 * ModcronBridgeAdmin bridgeAdmin(AdminSessions sessions) {
 *   return request -> sessions.isAdmin(request);
 * }
 * }</pre>
 */
@FunctionalInterface
public interface ModcronBridgeAdmin {
  /**
   * Tells whether a request comes from an admin.
   *
   * @param request the request to the pairing page
   * @return whether it may see and make pairing codes
   */
  boolean allows(HttpServletRequest request);
}
