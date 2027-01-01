# Modcron Bridge for Java

**Released: 0.5.0, a beta.** New here, or an AI agent joining an app to Modcron? Start with
[HOWTO-AGENTS.md](HOWTO-AGENTS.md): a step-by-step guide from nothing to a working bridge.

How far it has been tried:

- **Server to server:** the protocol module is proven between two real Modcron servers, through Modcron's Bridge
  plugin, which is built on it.
- **App to server:** apps written from HOWTO-AGENTS.md against the released 0.1.0 and 0.1.1 (0.1.1 also on Spring Boot
  4.0.0 with Jackson 3.0.2) paired with a real Modcron server (edge image, Bridge plugin 0.1.2 from the catalogue) on
  one machine: events in, calls both ways, Modcron stopped and the app restarted meanwhile with nothing lost or
  doubled. Not yet tried: two machines, a TLS proxy, a day offline,
  the UI steps.

A small Java library, with a Spring Boot starter on top, that joins a web app to a [Modcron](https://modcron.com)
server by one paired, encrypted, reliable connection: a **bridge**.

- The app **declares the events it sends** and **the calls it accepts**, and may **make calls** of its own.
- It **pairs once** with a Modcron server. From then on its events and calls show up in Modcron's Bridge nodes by
  name, with their descriptions, and Modcron's flows reach the app's calls the same way.
- **Every message is delivered at most once.** Events wait in an outbox on disk until Modcron acknowledges them, through
  restarts and through a day or more offline; the receiving side drops a repeat by its id. An event Modcron refuses, or
  one still unacknowledged 24 hours after it was first sent, is given up, and the app is told (`BridgeListener.givenUp`).
- The app only listens (one WebSocket path on its own port); Modcron dials out. So a Modcron behind a firewall
  reaches an app in the cloud, with no inbound route to Modcron needed.

## In a Spring Boot app

Add the starter (from `https://repo.luumo.ai/releases`). It is built for Java 21 or newer (its tests run on Java 21 and
Java 27) and needs Spring Boot 4.0 or later (checked down to 4.0.0 / Jackson 3.0.0 by the build). **Spring Boot 3.x is
not supported:** the library is built on Jackson 3 (`tools.jackson`) and Spring Boot 4's modules, which 3.x doesn't
have.

```xml
<dependency>
  <groupId>com.modcron</groupId>
  <artifactId>modcron-bridge-spring-boot-starter</artifactId>
  <version>0.5.0</version>
</dependency>
```

and three settings:

```yaml
modcron.bridge:
  name: investor-site          # what Modcron shows
  path: /modcron-bridge        # where the app listens (default)
  data-dir: data/bridge        # outbox, ids seen, keys (default)
```

Then:

```java
// 1. Events the app sends: a record, named and described once (found in the app's packages).
@BridgeEvent(name = "signup", description = "A visitor signed up for updates")
public record Signup(String email, String name, Instant at) {}

bridge.send(new Signup(email, name, now));      // on disk when it returns; delivered once, in order per name

// 2. Calls the app accepts: methods of any bean. The return value answers a Bridge Call; void for Bridge Out.
@BridgeHandler(name = "create-invite", description = "Makes an invite link for an email address")
public InviteLink createInvite(InviteRequest r) { ... }

// 3. Calls the app makes, to a Bridge In with a reply connector in Modcron.
CreditCheck c = bridge.call("credit-check", request, Duration.ofSeconds(10), CreditCheck.class);
// throws BridgeOffline, BridgeTimedOut (withdrawn: never handed on late), or BridgeRefused (words from Modcron)
```

Calls and answers carry files too: `bridge.call(..., new Attachment("cv.pdf", "application/pdf", path))`;
`bridge.callForAnswer(...)` returns the answer's value with its attachments; a handler answers with files by returning
`BridgeAnswer.of(value, attachments...)`. A handler finds the files that came with a message in
`BridgeContext.attachments()`. A call's file is opened when the call is sent; deleting it afterwards does not stop the
send. Do not change it while it is sent, which may go on after the call has timed out.

A handler that throws sends its words back to the Modcron node's error output. **A handler may see a message again after a
crash, with the same `BridgeContext` id: make it safe to repeat, or check the id.** (At most the message in hand per
name: the one whose handler was running, or had just returned before its acknowledgement was on disk.)
When the outbox is full (10,000 events or 100 MiB by default), `send` throws `BridgeOutboxFull`, in words.
The ids of messages taken are kept for 24 hours, on disk and in memory, about 82 bytes each: an app taking 12
messages a second all day holds about a million, some 80 MB of heap. Size the heap for the traffic you expect.
Each name (the name a message is sent to) takes about 900 messages a second on an ordinary disk, because each
message's id is on disk before it is acknowledged, and fewer when other programs sync to the same disk; several names
are taken in parallel. So a backlog of 10,000 messages for one name, as many as a full outbox holds, takes about
10–30 seconds to come in.

**Pairing.** The starter serves a small pairing page at `/admin/modcron-bridge`: the bridge's state, and a button that
makes a pairing code to paste into a new Bridge pairing in Modcron (valid 10 minutes, used once). The page refuses
everyone until the app declares who may use it, with its own admin login:

```java
@Bean
ModcronBridgeAdmin bridgeAdmin(AdminSessions sessions) {
  return request -> sessions.isAdmin(request);
}
```

Or pair the other way round: make the code in Modcron and set `modcron.bridge.pair-with: mcb1:…` (taken once).

**Seeing it.** `bridge.status()`; Spring events `BridgeUpEvent` and `BridgeDownEvent`; a health indicator
(`modcronBridge`: up when Modcron is connected); Micrometer meters `modcron.bridge.waiting`, `.sent`, `.failed` and
`.received` when Micrometer is there.

**Unpairing.** `bridge.unpair()` tells a connected Modcron, which unpairs too; the app's status is then `UNPAIRED` with
"Unpaired here: make a new pairing code to pair again", also after a restart. When Modcron unpairs this app while
connected, the status is `UNPAIRED` with its words ("'modcron-1' unpaired this app: make a new pairing code to pair
again; 3 events wait to be sent after you pair again"); waiting events stay in the outbox for whichever Modcron pairs next. A Modcron unpaired while the
app was away is only seen as a refused key: the app stays `DOWN` and says so, and is never unpaired by a refusal.

**Behind nginx**, give the path its own `location` with the WebSocket upgrade, no buffering and a long read timeout:

```nginx
location /modcron-bridge {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_buffering off;
    proxy_read_timeout 1h;
}
```

Also set `worker_shutdown_timeout 30s;` in nginx's main context. Otherwise `nginx -s reload` leaves the bridge on the
old worker for as long as the read timeout (1 hour), with the old configuration and certificate. When that worker
stops, Modcron connects again within about a second.

All settings: `name`, `path`, `data-dir`, `address` (put in pairing codes; default worked out from the request),
`admin-path`, `pair-with`, `max-message-bytes` (64 MiB), `window-bytes` (4 MiB), `outbox.max-messages`,
`outbox.max-bytes`.

## Without Spring

`Bridge.builder().name(...).dataDir(...).events(...).handlers(...).build()`, and hand each WebSocket connection at your
path to `bridge.accept(link)`: a `Link` sends binary messages; feed what arrives to the returned session's `received`
and the closing to `linkClosed`.

## Modules

- `modcron-bridge-protocol`: the protocol (Noise encryption, frames, pairing codes, sessions with liveness, and a
  WebSocket dialler for the connecting side), plain Java, no dependencies beyond the JDK and Jackson. Used by both the
  library and the Modcron plugin, in either role.
- `modcron-bridge`: the library (outbox, ids seen, acknowledgements, events, calls).
- `modcron-bridge-spring-boot-starter`: Spring Boot auto-configuration.

The wire protocol is written down in [docs/protocol.md](docs/protocol.md); decisions in [docs/adr/](docs/adr/); words
in [GLOSSARY.md](GLOSSARY.md).

## Build and proof

Builds with Java 21 or newer and Maven: `mvn verify`. The tests run on Java 21 and Java 27; on 21 three checks of the
doc comments (one in each module) are skipped, because its javac does not have that lint.
Error Prone and javadoc run at zero warnings. Some tests use released protocol jars, which the build
copies from your Maven repositories: an offline build (`-o`) needs `com.modcron:modcron-bridge-protocol` 0.1.0, 0.3.2
and 0.3.3 in the local repository first.

The tests are the proof, with fixed seeds, against a stand-in Modcron in test scope (a connecting side built on the
protocol module):

- the published Noise test vectors for `Noise_XX_25519_ChaChaPoly_SHA256`;
- 100,000 messages across both ways with the connection cut at random and each side restarted from its files: none
  lost, none handed on twice, order per name kept (in memory, and over real WebSockets in a Spring Boot app);
- half-open links (only one side told, as a vehicle losing signal), both ways, with the reconnect racing the
  other side's timeout: well before it, at about the same moment, and after it;
- the app in a process of its own, killed hard (`destroyForcibly`) twice mid-run and started again from its files:
  none lost, order per name kept, its events never handed on twice; of Modcron's messages only the one in a handler's
  hand at the kill can come again, with the same message id;
- a call whose time runs out before its acknowledgement is withdrawn and never handed on;
- calls and answers carrying attachments, both ways;
- a 16 MiB attachment; a slow receiver holding the sender back within the window;
- 5,000 events through a day offline (the clock sped up), a full outbox refused in words, and a message given up 24
  hours after it was first sent;
- version mismatch refused in words both ways; an unpaired key refused;
- the released protocol modules 0.3.2 and 0.3.3 against this one, each connecting and listening, each making the code;
- unpairing while connected said to the other side, which unpairs too and keeps its outbox for the next pairing; a
  refused key never taken as unpaired; a 0.1.0 side reads the `bye` that says so as a plain one;
- the starter in an app with neither Spring Boot's health support nor Micrometer on its classpath (both are optional):
  it starts, pairs and sends;
- the starter on Tomcat, with another side that has stopped reading: an unpair returns and the connection is closed.
  Not run on Jetty.

`mvn verify -Pexplore -Dexplore.runs=10` runs the 100,000-message proof with fresh seeds and only reports.

## Changes

- **0.5.0:** an unpairing that is answered.
  - A side that gets a goodbye saying the other side has unpaired now answers it with the same, and then closes.
    New in the `modcron-bridge-protocol` library: `Session.unpairingAnswered()` says whether that answer came, within
    2 s at most, so that the side that unpaired knows whether the other side knows. `closeUnpaired` still returns at
    once. An older side closes without an answer.
  - An app's `unpair()` is unchanged: it closes right after saying it.
  - The reason a session ends when the other side is silent now reads "the other side is gone: nothing came for …".
    Code that compares that text must change.
- **0.4.1:** a fix for sessions that carry bytes (the `modcron-bridge-protocol` library). After a receiver stopped
  reading for a while, it now waits longer for the other side to send anything: by the length of that time, at most
  120 s longer. Before, it could end the session as if the other side were gone while the other side's bytes were
  still on their way again. Sessions that carry messages are not changed, so apps built on them are not affected.
- **0.4.0:** closing in order, and additions to the protocol module.
  - The goodbye that says why a side closes, or that it has unpaired, now reaches the other side also while this side
    is sending chunk after chunk. Before, it could be left out when sending took more than 1
    second. One large JSON message already under way still goes first, so on a slow connection the goodbye can still be
    left out.
  - Pings, their answers and closes now start on ordinary threads, no longer on virtual ones, so they do not wait for
    virtual threads that are all in use. In a Spring Boot app the writes do too. What the web server or a Modcron server
    itself runs on virtual threads can still wait there.
  - A send that is under way as the connection ends now ends with it. Before, it could wait up to 45 seconds more if the
    web server gave it no answer.
  - A side that closes now always hears its own reason. Before, when the other side was quicker to close, it could hear
    only that the connection closed.
  - A failure in the check for a silent other side no longer ends the checks, and a connector goes on dialling whatever
    fails.
  - An app that stops now also closes a connection whose handshake is still under way.
  - New in the protocol module: `Acceptor` holds the listening side's sessions and closes them all;
    `Connector.onDialFailed` says why an opening failed; `Connector.once` dials one time; `Session.otherSideSaidBye`
    tells a goodbye from a lost connection. `Session.refusedOtherKey` is now also true for a wrong token.
  - New in the protocol module: `Session.heardAgo` says how long ago the other side was last heard;
    `Connector.sinceLastTry`, `untilNextTry` and `tryNow`; and a host can give the executor that `Session`, `Acceptor`
    and `Connector` run on.
  - New in the protocol module: `Purpose`, what a pairing is for. A host that uses the protocol for something other than
    a bridge gives it a code prefix, a prologue and words of its own; codes and connections of two purposes refuse each
    other. A bridge is unchanged, and speaks with 0.3 as before.
  - New in the protocol module: a session whose purpose carries bytes is one stream of plain bytes each way
    (`Session.sendBytes`, `Session.sendEnd`, `SessionListener.bytes`, `SessionListener.end`). A reader that takes its
    time holds the sender back and does not end the session; a side that has gone silent still ends it.
  - New in the protocol module: `PairingKeys` keeps a pairing's keys and codes in secrets that the host supplies
    (`PairingSecrets`): codes made and pasted, the code used last, the pinned key, and who unpaired and when. With
    `PairingKeys.endHere` a host can also tell a side that was away that the pairing has ended
    (`Session.unpairedByPinnedKey`); a bridge does not use that.
  - The library now also builds with Java 21; its tests run on Java 21 and Java 27.
  - The tests now also run against Jackson 3.3.0. The library is still built with Jackson 3.1.9.
  - A connecting side whose handshake does not decrypt now also says to check the address.
  - For code that takes a `PairingCode` apart with a record pattern: it has a sixth part, its `purpose`. The constructor
    with five parts is still there.
- **0.3.3:** fixes, mainly around sending files, unpairing and a connection being replaced.
  - Deleting a call's file once the call is sent no longer closes the connection, even if the call has timed out while
    the file is still going. Do not change the file while it is sent. A file that is cut short or cannot be read midway
    still closes the connection; the words now name the attachment.
  - In a Spring Boot app on Tomcat, unpairing or closing no longer waits for the web server's write timeout when the
    other side has stopped reading. Not run on Jetty.
  - Files that came with a call which its caller gives up while it waits its turn are now deleted at once. Before, they
    stayed on disk until the next start.
  - When a newer connection replaces one that is still open, listeners now hear `down` ("replaced by a newer
    connection") and then `up`, and `Bridge.status()` says `DOWN` while they hear that `down`. Before, they heard `up`
    twice.
  - An unpair while a connection is opening now reaches the other side. Before, the other side could stay connected and
    paired, and an app that had pasted the code could be paired again and say `UP`.
  - Built with Spring Boot 4.2.1 and Jackson 3.1.9.
- **0.3.2:** fixes, mainly around refusing, unpairing and closing.
  - A message refused or too large while its attachments are still being sent is given up once, and the connection
    stays. Before, it could be given up a second time in misleading words, and the connection closed. The rest of its
    attachments need not be sent (`docs/protocol.md` says so).
  - `Bridge.status()` says `UP` from the moment the bridge starts to tell its listeners that it is up, and not before,
    so code that has seen `UP` can count on a later `down`. Before, an app that unpaired at that moment heard neither
    `up` nor `down`. A `down` is no longer lost when a newer connection ends before the listeners heard of it.
  - An unpair that cannot tell the other side now tells listeners `down` with the state `UNPAIRED`.
  - Closing and unpairing wait at most 1 second for other sends and 1 second for the goodbye, not up to 45 seconds, on
    a connection that accepts nothing more; the log says when the goodbye is left out. A slow connection gets no more
    time either. The check for a silent other side no longer waits for its own ping. In a Spring Boot app with Modcron
    Bridge for Java 0.3.2, the web server's own write timeout decides how long a close can wait (see 0.3.3 for Tomcat).
  - The README now says how many messages a second one name takes.
- **0.3.1:** after a connection that has gone silent, the protocol module's own WebSocket dialler connects again at
  once. Since 0.2.4 it waited up to 2 seconds for the other side's close, which a silent connection never sends. The
  old connection still has those 2 seconds to receive the other side's close, so the other side still reads the last
  message this side sent. New tests also check two things: a side that does not look at frames before they are read
  still takes large JSON frames whole; a side that does look sees the same bytes the frame is then read from,
  including white space or a byte order mark before the JSON.
- **0.3.0:** the protocol module lets a side look at each JSON frame before it is read, so it can count it first: a
  frame of many tiny records costs many times its text once it is read. `SessionListener.beforeRead` gets the frame's
  bytes and may refuse it unread. A refused message or answer is answered to its sender in words, as too large (it
  will never fit) or as having no room now (it may be sent again); its attachments are dropped and the connection goes
  on. Any other refused frame ends the connection, in words. `FrameCodec.peek` reads a frame's kind and id without
  building it. A side that does not use the hook behaves as in 0.2.4; the app library does not use it.
- **0.2.4:** the protocol module's own WebSocket dialler, when it is closed, now waits for the listening side's close
  (at most 2 seconds) before it cuts the connection. The message it sends last, such as the one that says it has
  unpaired, is no longer lost when the listening side is sending at that moment.
- **0.2.3:** after a reconnect, the first message to a name that Modcron had answered busy goes at once, not after up
  to 30 seconds. A call answered busy until its time ran out says so ("modcron-1 answered busy 5 times"), and a call's
  time limit is written with its unit in full. A Bridge that has closed closes a connection its web server still hands
  it, with "the app is stopping", instead of throwing; listeners never hear up after down. A side whose hello has no
  name is shown with none, also on Jackson 3.0.0. Behind Spring Security, the pairing page's form now carries the CSRF
  token, so making a pairing code is no longer refused (403).
- **0.2.2:** an app that closes its Bridge while its web server keeps running no longer has a connection from Modcron
  come up afterwards. A connection still being made when the Bridge closed is closed as soon as it is made, and the
  Bridge never says it is up.

## Licence

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
