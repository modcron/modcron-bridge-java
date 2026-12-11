package com.modcron.bridge.spring.testapp;

import com.modcron.bridge.BridgeContext;
import com.modcron.bridge.BridgeEvent;
import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.spring.BridgeDownEvent;
import com.modcron.bridge.spring.BridgeUpEvent;
import com.modcron.bridge.spring.ModcronBridgeAdmin;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * The test app: declares two events, takes one call ({@code create-invite}) and makes one ({@code credit-check}).
 * What its handler takes is recorded in {@link #RECORD}, which outlives a restart of the app within one test.
 */
@SpringBootApplication
public class TestApp {
  /** What the app's handler was handed, by kind; and how often each message id was handed on. */
  public static final Journal RECORD = new Journal();

  /** Records what was handed on. */
  public static final class Journal {
    /** Request sequence numbers handed to the handler, by "send" or "call". */
    public final Map<String, List<Integer>> handedOn = new ConcurrentHashMap<>();
    /** How many times each message id was handed on. */
    public final Map<UUID, AtomicInteger> byId = new ConcurrentHashMap<>();
    /** Up and down events seen. */
    public final List<String> events = new CopyOnWriteArrayList<>();

    private static final String JOURNAL = System.getProperty("testapp.journal");
    private static java.io.FileOutputStream journalFile;

    /**
     * In a forked app, writes a line to the journal file and forces it to disk before the handler returns, so the
     * test sees what was handed on even when the app is killed.
     *
     * @param line the line
     */
    static synchronized void write(String line) {
      if (JOURNAL == null) {
        return;
      }
      try {
        if (journalFile == null) {
          journalFile = new java.io.FileOutputStream(JOURNAL, true);
        }
        journalFile.write((line + "\n").getBytes(java.nio.charset.StandardCharsets.UTF_8));
        journalFile.getFD().sync();
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
    }

    /** Forgets everything (between tests). */
    public void clear() {
      handedOn.clear();
      byId.clear();
      events.clear();
    }
  }

  /**
   * A visitor signed up.
   *
   * @param seq its place in the test's order
   * @param email the address
   */
  @BridgeEvent(name = "signup", description = "A visitor signed up for updates")
  public record Signup(int seq, String email) {}

  /**
   * A page was visited.
   *
   * @param seq its place in the test's order
   * @param page the page
   */
  @BridgeEvent(name = "visit", description = "A page was visited")
  public record Visit(int seq, String page) {}

  /**
   * A request for an invite.
   *
   * @param seq its place in the test's order
   * @param email the address
   */
  public record InviteRequest(int seq, String email) {}

  /**
   * An invite link.
   *
   * @param seq the request's place
   * @param url the link
   */
  public record InviteLink(int seq, String url) {}

  /**
   * A credit check request (the call the app makes).
   *
   * @param seq its place in the test's order
   */
  public record CreditRequest(int seq) {}

  /**
   * A credit check answer.
   *
   * @param seq the request's place
   * @param score the score
   */
  public record CreditCheck(int seq, int score) {}

  /** The app's handler. */
  @Component
  public static class Invites {
    /**
     * Makes an invite link.
     *
     * @param request the request
     * @param context the message's context
     * @return the link
     */
    @BridgeHandler(name = "create-invite", description = "Makes an invite link for an email address")
    public InviteLink createInvite(InviteRequest request, BridgeContext context) {
      Journal.write(context.messageId() + " " + request.seq() + " " + (context.isCall() ? "call" : "send"));
      RECORD.byId.computeIfAbsent(context.messageId(), id -> new AtomicInteger()).incrementAndGet();
      RECORD.handedOn.computeIfAbsent(context.isCall() ? "call" : "send", k -> new CopyOnWriteArrayList<>())
          .add(request.seq());
      return new InviteLink(request.seq(), "https://example.com/i/" + request.seq());
    }

    /**
     * Records Modcron coming.
     *
     * @param event the event
     */
    @EventListener
    public void up(BridgeUpEvent event) {
      RECORD.events.add("up " + event.status().otherSide().name());
    }

    /**
     * Records Modcron going.
     *
     * @param event the event
     */
    @EventListener
    public void down(BridgeDownEvent event) {
      RECORD.events.add("down");
    }
  }

  /**
   * The admin check: a header stands in for the app's admin login.
   *
   * @return the check
   */
  @Bean
  public ModcronBridgeAdmin bridgeAdmin() {
    return request -> "let-me-in".equals(request.getHeader("X-Test-Admin"));
  }
}
