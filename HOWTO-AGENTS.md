# Joining a Spring Boot app to Modcron: a guide for agents

You have a Spring Boot app and have never used Modcron. This page takes you from nothing to an app that sends events
into Modcron, answers Modcron's calls and makes calls of its own, over one paired, encrypted connection. Every step on
the Modcron side is given twice: in the web UI and with `curl` against Modcron's Server API.

Words in **bold** are Modcron's own; [GLOSSARY.md](GLOSSARY.md) has this library's words. Modcron's server also serves
its own guide for agents at `http://<modcron>:8080/AGENTS.md`, with no key needed.

## 1. What Modcron is, and what a bridge is

- **Modcron** is an automation server. You build **flows**: **nodes** joined by lines, passing **messages** (JSON
  payloads) from one to the next.
- A **trigger** node starts messages (a schedule, an HTTP request, a click); a **processing node** handles them one at a
  time. Changes are made in a **draft** and go live with a **deploy**.
- A **bridge** is one paired, encrypted connection between your app and a Modcron server. It is set up once by
  **pairing**: one side makes a **pairing code**, the other pastes it.
- Your app then shows up in Modcron's Bridge nodes by name: its events arrive at **Bridge In**, Modcron reaches your
  handlers with **Bridge Call** and **Bridge Out**, and your app's own calls are answered by a Bridge In flow.
- Every message is delivered at most once. An event waits on disk until Modcron has it, through restarts and outages,
  unless Modcron refuses it or it has gone unacknowledged 24 hours after it was first sent (section 6).

Your app only listens (one WebSocket path on its own port). Modcron always dials out to it.

## 2. Add the starter to your app

**Versions:** built for Java 21 or newer (its tests run on Java 21 and Java 27), and **Spring Boot 4.0 or later**
(checked down to 4.0.0 / Jackson 3.0.0 by the build; 4.1.3 and 4.2.0 also tried with apps). Use the starter 0.1.1 or
later: 0.1.0 failed on Spring Boot 4.0.x.
**Spring Boot 3.x is not supported:** the library is built on Jackson 3 (`tools.jackson`) and Spring Boot 4's modules
(such as its health and WebSocket modules), which 3.x doesn't have. On Spring Boot 3, only the plain library (section
"Without Spring" in the README: Java 21 and Jackson 3, which can sit beside a 3.x app's Jackson 2) could be wired by
hand; that is untried.

The library is in Modcron's Maven repository, `https://repo.luumo.ai/releases`, which needs no login. A complete
`pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-parent</artifactId>
    <version>4.2.1</version>
    <relativePath/>
  </parent>
  <groupId>com.example</groupId>
  <artifactId>shop</artifactId>
  <version>1.0.0</version>
  <properties>
    <java.version>21</java.version>
  </properties>

  <repositories>
    <repository>
      <id>modcron</id>
      <url>https://repo.luumo.ai/releases</url>
      <snapshots><enabled>false</enabled></snapshots>
    </repository>
  </repositories>

  <dependencies>
    <dependency>
      <groupId>com.modcron</groupId>
      <artifactId>modcron-bridge-spring-boot-starter</artifactId>
      <version>0.4.0</version>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <plugin>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-maven-plugin</artifactId>
      </plugin>
    </plugins>
  </build>
</project>
```

**Web dependencies:** none of your own. The starter brings `spring-boot-starter-websocket`, which brings Spring MVC
and Tomcat (`spring-boot-starter-webmvc`). An app that already has `spring-boot-starter-webmvc` keeps it; the two go
together.

The settings, in `src/main/resources/application.yaml`:

```yaml
server:
  port: 8090

modcron.bridge:
  name: demo-shop                 # the name Modcron shows for this app
  data-dir: data/bridge           # outbox, ids seen, keys: keep it across restarts and deploys
  address: ws://host.docker.internal:8090/modcron-bridge   # where Modcron reaches the app: see below
```

`address` is put into the pairing codes the app makes, so it must be the address **Modcron** can reach, which is not
always the one you use:

| Where Modcron runs | `address` |
|---|---|
| In Docker on the same machine, with `--add-host=host.docker.internal:host-gateway` (section 4.1) | `ws://host.docker.internal:8090/modcron-bridge` |
| Same machine, host network (any runner: no container, or Docker/Podman with `--network host`) | `ws://localhost:8090/modcron-bridge` |
| Elsewhere, the app behind a proxy with TLS | `wss://shop.example.com/modcron-bridge` |

Left out, it is worked out from the browser's request to the pairing page, which is right only when Modcron reaches
the app at that same address.

Behind nginx, give the path its own `location` with the WebSocket upgrade, no buffering and a long read timeout:

```nginx
location /modcron-bridge {
    proxy_pass http://127.0.0.1:8090;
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

Other settings: `path` (where the app listens, default `/modcron-bridge`), `admin-path` (the pairing page, default
`/admin/modcron-bridge`), `pair-with`, `max-message-bytes` (64 MiB), `window-bytes` (4 MiB), `outbox.max-messages`
(10,000), `outbox.max-bytes` (100 MiB).

## 3. Events, handlers and calls in your code

The library's types are in `com.modcron.bridge` (`Bridge`, `BridgeEvent`, `BridgeHandler`, `BridgeContext`,
`BridgeOffline`, `BridgeTimedOut`, `BridgeRefused`, `BridgeOutboxFull`); the Spring ones are in
`com.modcron.bridge.spring` (`ModcronBridgeAdmin`, `BridgeUpEvent`, `BridgeDownEvent`). The starter makes the `Bridge`
bean; inject it.

A complete minimal app, in one file, `src/main/java/com/example/shop/ShopApplication.java`:

```java
package com.example.shop;

import com.modcron.bridge.Bridge;
import com.modcron.bridge.BridgeContext;
import com.modcron.bridge.BridgeEvent;
import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.BridgeOffline;
import com.modcron.bridge.BridgeRefused;
import com.modcron.bridge.BridgeTimedOut;
import com.modcron.bridge.spring.ModcronBridgeAdmin;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@SpringBootApplication
public class ShopApplication {
  public static void main(String[] args) {
    SpringApplication.run(ShopApplication.class, args);
  }

  /** Who may use the pairing page. Here: only a browser on this machine. Use your real admin login instead. */
  @Bean
  ModcronBridgeAdmin bridgeAdmin() {
    return request -> "127.0.0.1".equals(request.getRemoteAddr())
        || "0:0:0:0:0:0:0:1".equals(request.getRemoteAddr());
  }

  /** An event the app sends: a record, named once. Records anywhere in the app's packages are found. */
  @BridgeEvent(name = "order-placed", description = "A customer placed an order")
  public record OrderPlaced(String orderId, String email, int totalCents) {}

  /** A call the app takes from Modcron (Bridge Call, or Bridge Out with a void method). */
  @Component
  public static class Greetings {
    public record GreetRequest(String name) {}

    public record Greeting(String text) {}

    @BridgeHandler(name = "greet", description = "Answers with a greeting for a name")
    public Greeting greet(GreetRequest request, BridgeContext context) {
      if (request.name() == null || request.name().isBlank()) {
        throw new IllegalArgumentException("a name is needed");  // back to Modcron's error output, in words
      }
      return new Greeting("Hello, " + request.name() + "!");
    }
  }

  @RestController
  public static class Shop {
    private final Bridge bridge;

    public Shop(Bridge bridge) {
      this.bridge = bridge;
    }

    public record NewOrder(String email, int totalCents) {}

    public record StockQuestion(String sku) {}

    public record StockAnswer(String sku, int inStock) {}

    /** Sends an event: on disk when send returns; it reaches Modcron once, even across restarts. */
    @PostMapping("/orders")
    public Map<String, String> placeOrder(@RequestBody NewOrder order) {
      String id = UUID.randomUUID().toString();
      bridge.send(new OrderPlaced(id, order.email(), order.totalCents()));
      return Map.of("orderId", id);
    }

    /** Makes a call to Modcron and waits for its answer. */
    @GetMapping("/stock")
    public ResponseEntity<?> stock(@RequestParam String sku) {
      try {
        return ResponseEntity.ok(
            bridge.call("check-stock", new StockQuestion(sku), Duration.ofSeconds(10), StockAnswer.class));
      } catch (BridgeOffline e) {
        return ResponseEntity.status(503).body(Map.of("error", e.getMessage()));   // not connected now
      } catch (BridgeTimedOut e) {
        return ResponseEntity.status(504).body(Map.of("error", e.getMessage()));   // no answer in time
      } catch (BridgeRefused e) {
        return ResponseEntity.status(502).body(Map.of("error", e.getMessage()));   // Modcron said no, in words
      }
    }

    /** The bridge's state: UNPAIRED, PAIRING, UP or DOWN, with counts. */
    @GetMapping("/bridge-status")
    public Object status() {
      return bridge.status();
    }
  }
}
```

Build and start it: `mvn package`, then `java -jar target/shop-1.0.0.jar`. `curl localhost:8090/bridge-status` says
`"state": "UNPAIRED"`.

- A handler takes at most a request record and a `BridgeContext`, in any order. Its return value is the answer; `void`
  for Bridge Out.
- A handler may see a message again after a crash, with the same `context.messageId()`: make it safe to repeat.
- `bridge.send` throws `BridgeOutboxFull` when the outbox is full.

## 4. The Modcron side, step by step

Every `curl` step here was run against the real `edge-ba04931` image, with apps built against the released 0.1.0 and
0.1.1 (0.1.1 also on Spring Boot 4.0.0 with Jackson 3.0.2).
The UI steps follow the UI's and the plugin's own words but have not been clicked through yet: they are marked
*(UI not yet checked)*. Do the steps in this order: the plugin before the service.

### 4.1 Run Modcron

```sh
docker run -d --name modcron \
  -p 8080:8080 -p 8081:8081 \
  -v modcron-data:/data \
  -e MODCRON_INSTALLATION_STATISTICS_NEVER=true \
  --add-host=host.docker.internal:host-gateway \
  ghcr.io/modcron/modcron:edge-ba04931
```

- Port **8080** is the UI and the Server API (`http://localhost:8080/api/v1`).
- Port **8081** is the **flows port**. It is not needed for a bridge to an app, because Modcron dials out.
- `MODCRON_INSTALLATION_STATISTICS_NEVER=true` turns off anonymous installation statistics.
- `--add-host` lets Modcron reach your app on the host as `host.docker.internal`. With `--network host` instead (Linux),
  leave out the `-p` and `--add-host` lines, and Modcron reaches the app as `localhost` (the table in section 2).

Wait until `curl -s -o /dev/null -w '%{http_code}' http://localhost:8080/api/v1/health` gives `200`. It starts in a few
seconds.

**Another container runner:** give it the same settings. There is deliberately no complete command here, because it
depends on the runner. The image's entrypoint is `/opt/modcron/entrypoint.sh`, run as the image's user (uid 10001). Mount
a folder at `/data` that uid 10001 can write: with a user-namespaced runner this may already be so; if the folder isn't
writable by uid 10001, make it so (as its owner, or with your runner's user mapping). The entrypoint says so in words
if it cannot write. Set `MODCRON_INSTALLATION_STATISTICS_NEVER=true`, and, if you want no example flows,
`MODCRON_EXAMPLES=false`. The key file of 4.2 is then in that folder on your machine: `<folder>/first-access-key.txt`.

**Stopping it:** `docker stop modcron` (a soft stop: it finishes and saves what it holds). With another runner, use its
own stop command, or end the server by its process id: `ps -eo pid,args | grep "[m]odcron-server.jar"` shows it, then
`kill <pid>`. Do not use `pkill -f modcron`: its pattern also matches your own shell's command line and ends it.

### 4.2 First key use: the key

On its first start Modcron writes a whole-server **access key** with the **Configure** level (which may change and
deploy flows) to `/data/first-access-key.txt`:

```sh
KEY=$(docker exec modcron cat /data/first-access-key.txt)
API=http://localhost:8080/api/v1
curl -s -H "Authorization: Bearer $KEY" $API/server
```

The answer says `"level": "configure"` and `"installationStatistics": {"sending": false}`.

- **UI:** open `http://localhost:8080` and paste that key into **Access key**. *(UI not yet checked)*
- Every `curl` below sends `-H "Authorization: Bearer $KEY" -H "Content-Type: application/json"`. To save typing:
  `c() { curl -s -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" "$@"; }`

### 4.3 Install the Bridge plugin from the catalogue

The Bridge nodes come in a **plugin** listed in Modcron's **plugin catalogue**. Installing it needs internet access
from the Modcron server: it fetches the signed catalogue from `api.modcron.com` and then downloads the plugin's
release (about 220 KB).

- **UI:** the plugins panel, **From the plugin catalogue**, find **Bridge (beta)**, Install. *(UI not yet checked)*
- **curl:** start the install, then follow its job until `done`:

  ```sh
  c -X POST -d '{}' $API/marketplace/modcron-nodes-bridge/install       # 202 {"id": "<job>", "state": "downloading", ...}
  c $API/marketplace/jobs/<job>          # "state": "done", "message": "Bridge (beta) 0.1.2 is installed; its node types are in the palette now."
  ```

  Just after the first start the server may not have fetched the catalogue yet: the install answers 409, "There is no
  plugin catalogue on this server yet: fetch it first". Fetch it with `c -X POST $API/marketplace/refresh` (or wait a
  few seconds) and install again. `c $API/marketplace` lists what the catalogue has.

### 4.4 A namespace and a Bridge pairing service

A **namespace** groups your flows. A **service** holds settings that nodes share; a **Bridge pairing** service stands
for one bridge. Because your app always listens, the pairing's role is **Connect**.

A fresh server is not empty: it starts with example flows (three flows, in their own namespace) so that people have
something to look at. Leave them alone, or start the server with `-e MODCRON_EXAMPLES=false` to leave them out. Work
in a namespace of your own.

- **UI:** Configure, add a namespace `shop`; in its **Services…**, add a **Bridge pairing** named `demo-shop`, role
  **Connect**. *(UI not yet checked)*
- **curl:** a namespace id is 1 to 64 lowercase letters, digits and `-`, starting with a letter (`shop`, `shop-1`;
  not `Shop`, `my_shop` or `1shop`, which are refused in words):

  ```sh
  c -X POST -d '{"id": "shop", "name": "shop", "variables": {}}' $API/draft/namespaces
  c -X PUT -d '{"type": "bridge-pairing", "settings": {"role": "CONNECT"}}' $API/draft/services/shop/demo-shop
  ```

  Before the plugin is installed this is refused: "Service type 'bridge-pairing' is not installed: install plugin
  'Bridge (beta)' (modcron-nodes-bridge), which carries it". The service is in the draft until the deploy (4.7).

### 4.5 Pair: who makes the code, who pastes it

A code is valid 10 minutes and works once. Either side may make it.

**Direction 1: the app makes the code, Modcron pastes it.**

1. Start your app and open `http://localhost:8090/admin/modcron-bridge` on its machine. Press **Make a pairing code**,
   then copy the code from the box (it starts with `mcb1:`). The page also shows the address in the code: check that
   Modcron can reach it. The app's state is now `PAIRING`.

   **Without a browser:** the button is a plain form `POST` to the same address. The answer is the HTML page, with the
   code alone inside its `<textarea>` (HTML-escaped; a code has no characters that need it). There is no plain-text
   answer. From the app's machine:

   ```sh
   CODE=$(curl -s -X POST http://localhost:8090/admin/modcron-bridge \
     | python3 -c "import sys,re,html; print(html.unescape(re.search(r'<textarea[^>]*>(.*?)</textarea>', sys.stdin.read(), re.S).group(1)).strip())")
   echo "$CODE"     # mcb1:...
   ```

   Your `ModcronBridgeAdmin` decides who may do this. An app with Spring Security also needs its CSRF token on that
   `POST`, as for any form.
2. Paste the code into the `demo-shop` service's **pairing code** field, before or after you write your flows (4.6)
   and deploy (4.7); before the deploy, the service may still be only in the draft.
   - **UI:** the service `demo-shop`, field **Pairing code**, save. *(UI not yet checked)*
   - **curl:** (answers 204; a secret takes effect without a deploy)

     ```sh
     c -X PUT -d "{\"value\": \"$CODE\"}" $API/services/shop/demo-shop/secrets/pairingCode
     ```

     Double quotes around the body, so the shell puts the code in, and `\"` around the value inside it. With single
     quotes, `'{"value": "$CODE"}'` sends the letters `$CODE`. A code is letters, digits, `:`, `-` and `_`, so it needs
     no further escaping.

Once the pairing is deployed and has the code, Modcron dials the address in the code, and the app's state turns `UP`
within a few seconds:
`bridge.status()` shows `"otherSide": {"kind": "server", "name": "modcron", ...}` and, in `otherSideTakes`, the
names your Bridge In nodes offer (`check-stock`, ...).

A pairing deployed without a code waits: it says "Not paired yet: paste a pairing code on this service, or make one
here". With plugin 0.4.0, the app was `UP` 5 seconds after the code was pasted into the deployed pairing. With a Bridge
plugin older than 0.3.0, paste the code before the deploy: pasted after, the pairing comes up only after about 30
seconds, and resetting nodes does not make it sooner.

`c $API/services/status` lists every service with its state. There is no `GET` of a single service or node:
`/services/<namespace>/<name>` and `/nodes/<id>` answer 404.

**Direction 2: Modcron makes the code, the app takes it.**

1. Give the pairing the app's address, because Modcron's code does not carry it:
   `"settings": {"role": "CONNECT", "address": "ws://host.docker.internal:8090/modcron-bridge"}`.
   With `--network host` it is `ws://localhost:8090/modcron-bridge`.
2. Have a deployed Bridge node use this pairing (any Bridge node will do; a Bridge Status node is handy), then make the
   code on it. It needs a Configure key.
   - **UI:** Operate, right-click the node › **Make pairing code**. It is shown once, only to you. *(UI not yet checked)*
   - **curl:** the code is in `answer.text` (`answer.secret` is `true`: it is shown only in this answer):

     ```sh
     c -X POST -d '{}' $API/nodes/<bridge-node-id>/actions/make-pairing-code
     # {"warnings": [], "answer": {"text": "mcb1:...", "secret": true}}
     ```

3. Start the app with `modcron.bridge.pair-with: mcb1:...` (a setting, or `--modcron.bridge.pair-with=...`). It is
   taken once: leaving it set does no harm at the next start.

To end a pairing: the node action **Unpair** in Modcron (`c -X POST -d '{}' $API/nodes/<bridge-node-id>/actions/unpair`),
or a new code on either side. When the app unpairs (`bridge.unpair()`), it shows `UNPAIRED` with the reason "Unpaired
here: make a new pairing code to pair again", also after a restart. When Modcron unpairs while connected, it tells the
app: the app shows `UNPAIRED` with the reason "'<modcron name>' unpaired this app: make a new pairing code to pair
again" (and how many events wait), and keeps its outbox for the next pairing. That needs a Bridge plugin that says so;
with an older one, or when Modcron unpaired while the app was away, the app stays `DOWN` with the reason "the other side
does not recognise this pairing; if it was unpaired there, make a new pairing code".

### 4.6 A minimal set of flows

Three flows in namespace `shop`. Node ids (`orders-in`, `greet-start`, …) and flow ids (`from-shop`, …) are yours to
choose: the server takes the ones in the flow document you send, and the calls below use those same ids.

- **Events in:** Bridge In (`order-placed`) → Debug.
- **Modcron calls the app:** Manual → Bridge Call (`greet`) → Debug.
- **The app calls Modcron:** Bridge In (`check-stock`) → JS Function, with the JS Function's output wired back to the
  Bridge In's **reply connector**, so it answers the call.

**UI:** Configure, the namespace's **New flow…**; drag the nodes from the palette, pick the pairing `demo-shop` and
the name in each Bridge node, draw the lines. *(UI not yet checked)*

**curl:** `PUT` each whole flow document:

```sh
c -X PUT -d '{"namespaceId": "shop", "name": "from-shop",
 "nodes": [{"id": "orders-in", "name": "Orders in", "type": "bridge-in", "position": {"x": 0, "y": 0},
            "config": {"pairing": "demo-shop", "name": "order-placed", "description": "Orders from the shop"}},
           {"id": "orders-log", "name": "Log order", "type": "debug", "position": {"x": 300, "y": 0},
            "config": {"path": "payload"}}],
 "connections": [{"id": "c1", "from": {"nodeId": "orders-in", "output": "out"}, "to": {"nodeId": "orders-log"}}]}' \
 $API/draft/flows/from-shop

c -X PUT -d '{"namespaceId": "shop", "name": "to-shop",
 "nodes": [{"id": "greet-start", "name": "Start", "type": "manual", "position": {"x": 0, "y": 0}},
           {"id": "greet-call", "name": "Greet", "type": "bridge-call", "position": {"x": 300, "y": 0},
            "config": {"pairing": "demo-shop", "to": "greet", "timeLimit": "10s"}},
           {"id": "greet-log", "name": "Log answer", "type": "debug", "position": {"x": 600, "y": 0},
            "config": {"path": "payload"}}],
 "connections": [{"id": "c2", "from": {"nodeId": "greet-start", "output": "out"}, "to": {"nodeId": "greet-call"}},
                 {"id": "c3", "from": {"nodeId": "greet-call", "output": "out"}, "to": {"nodeId": "greet-log"}}]}' \
 $API/draft/flows/to-shop

c -X PUT -d '{"namespaceId": "shop", "name": "stock",
 "nodes": [{"id": "stock-in", "name": "Stock question", "type": "bridge-in", "position": {"x": 0, "y": 0},
            "config": {"pairing": "demo-shop", "name": "check-stock", "description": "How many of a SKU are in stock"}},
           {"id": "stock-answer", "name": "Answer", "type": "js-function", "position": {"x": 300, "y": 0},
            "config": {"code": "return Object.assign({}, message, {payload: {sku: message.payload.sku, inStock: 7}});"}}],
 "connections": [{"id": "c5", "from": {"nodeId": "stock-in", "output": "out"}, "to": {"nodeId": "stock-answer"}}],
 "replyConnections": [{"id": "r1", "from": {"nodeId": "stock-answer", "output": "out"},
                       "to": {"nodeId": "stock-in", "input": "reply"}}]}' \
 $API/draft/flows/stock
```

Each answer carries the flow's `revision`. To change an existing flow, `PUT` it again with the header
`If-Match: <revision>`.

The check warns on an event's Bridge In, in these words: "Nothing is connected to the reply connector: a message sent
to 'order-placed' is taken, but a call to it gets 'no answer: nothing is connected to reply'." For an event this is
harmless: events are not calls.

### 4.7 Check and deploy

- **UI:** Configure, Check (Ctrl+Shift+K deploys, asking first). *(UI not yet checked)*
- **curl:**

  ```sh
  c -X POST -d '{"namespaceIds": ["shop"]}' $API/draft/check     # {"ok": true, "problems": [the warning above]}
  c -X POST -d '{"namespaceIds": ["shop"]}' $API/draft/deploy    # {"version": 2, "started": [...], ...}
  ```

Always name your namespace in a deploy. If you work for a person, ask them before you deploy.

## 5. See it work

The ids here (`from-shop`, `greet-start`, …) are the ones you chose in the flow documents of 4.6; use yours.

- **Events:** make your app call `bridge.send` (say, place an order). Then `c "$API/status?flowId=from-shop"` shows the
  Debug node's `handled` count, and `c "$API/log?flowId=from-shop&limit=5"` the payloads:
  `payload = {"orderId":"…","email":"a@example.com","totalCents":1999}`.
- **Modcron calls the app:** `c -X POST -d '{"payload": {"name": "Ada"}}' $API/nodes/greet-start/trigger`, then
  `c "$API/log?flowId=to-shop&limit=5"` shows `payload = {"text":"Hello, Ada!"}`. With an empty name the handler
  throws, and the message leaves Bridge Call by its error output with `"what": "a name is needed"`.
- **The app calls Modcron:** call `bridge.call("check-stock", ...)` in the app; it returns `{"sku": "ABC-1",
  "inStock": 7}`.
- **State:** `bridge.status()` in the app; in Modcron, a Bridge Status node sends `{state: "up"|"down", ...}` on every
  change, and Operate shows the pairing's nodes.

## 6. What the errors mean

- **`BridgeOffline`** (`bridge.call`): Modcron is not connected now, or not paired yet. Events sent meanwhile are not
  affected: they wait in the outbox.
- **`BridgeTimedOut`** (`bridge.call`): no answer within your time limit. If Modcron had not yet taken the call, it is
  withdrawn and never handed on late. **Also when the nodes after the Bridge In fail** (a node throws and the message
  never reaches the reply connector): the app gets "taken by modcron, but no answer within 10 seconds", not Modcron's error
  words. Handle errors in the flow and answer through the reply connector if the app must know.
- **`BridgeRefused`** (`bridge.call`, and in a handler's error words): Modcron said no. Nothing takes that name, the
  message is too large, or the flow failed. The message says which, in words.
- **`BridgeOutboxFull`** (`bridge.send`): the outbox is full (10,000 events or 100 MiB by default) because Modcron has
  been away a long time. The event was not taken.
- **Pairing refused:** a code that is damaged or not a code is refused in words on the side that pastes it (the app
  logs "modcron.bridge.pair-with not taken: this is not a Modcron Bridge pairing code"). A code already used or
  expired is accepted when pasted in Modcron, but the connection is then refused, and Modcron says so: its pairing's
  status line and a Bridge Status node say `"state": "down", "reason": "This pairing code was already used or has
  expired (a code is valid for 10 minutes, once): make a new one on '<app name>' and paste it again."`. Make a new
  code. In the other direction (Modcron makes the code, the app pastes it), the app's status reason, pairing page and
  health say the same, naming Modcron's side.
- **Version mismatch:** each side says which bridge protocol it speaks; a mismatch is refused in words naming the side
  to update. Update the older one. (Proven in the library's tests; not yet seen against a real server, where both sides
  speak the same version today.)
- **A handler that throws:** its words leave Modcron's Bridge Call (or Bridge Out) by the **error output**.
- **An event given up:** `bridge.send` has returned, so the event is on disk, but it is struck off the outbox without
  being taken in two cases:
  - Modcron refused it (an answer other than taken, repeat, busy or unknown name: say, too large);
  - it was first sent 24 hours ago and is still not acknowledged ("it may have been delivered"). This includes an event
    whose name no Bridge In takes: it is held back, waiting for that name, and its 24 hours run from its first sending.
    A misspelt event name, or a Bridge In you forgot to deploy, is the usual cause.

  An event never sent at all, because the bridge was down, waits however long. The starter logs each one given up as a
  WARNING, `modcron bridge: <id> to '<name>' given up: <words>`. To act on it, add a listener:
  `bridge.addListener(new BridgeListener() { public void givenUp(UUID id, String name, String words) { ... } })`
  (`com.modcron.bridge.BridgeListener`).

## 7. What survives a restart

- **App:** its keys, its pairing, its outbox of unsent events and the ids of messages it took (24 hours), all in
  `data-dir`. Keep that folder across restarts and redeploys; losing it means pairing again and losing unsent events.
- **Modcron:** the pairing and flows, in its `/data` volume; and the messages waiting in Bridge Out and Bridge Call
  inboxes after a soft stop (`docker stop`). After a crash, they are kept only on a node with the engine setting
  *Keep waiting messages on disk*.
- After either side restarts, the bridge comes back by itself. Events sent meanwhile arrive once each, in order per
  name, within the 24 hours of section 6. (Tried: Modcron stopped, two events sent, the app restarted while Modcron was still down, Modcron started:
  both events arrived, once each, within seconds.)
- After an app restart, the bridge is up again about 15 to 25 seconds after the app is listening: Modcron dials again
  after waits that grow while the app is away (1 second, doubling to at most 60 seconds).
- `modcron.bridge.pair-with` may stay set: at the next start the same code is not taken again and the app stays
  paired.
- A call in flight when the connection drops fails (`BridgeOffline` or `BridgeTimedOut`). Calls are never queued.

## 8. Limits, and what is untested

- **Limits:** a message is at most 64 MiB, attachments included; its JSON part at most 16 MiB. A side may have at most
  4 MiB unacknowledged towards the other. The outbox holds 10,000 events or 100 MiB. The ids of messages taken are kept
  24 hours, about 82 bytes each in heap.
- **Tried:** every `curl` step of this guide, on one machine, against the real `edge-ba04931` image with the Bridge
  plugin 0.1.2 from the catalogue and apps built against the released 0.1.0 and 0.1.1 (0.1.1 also on Spring Boot
  4.0.0 with Jackson 3.0.2); the library's own tests, against a
  stand-in Modcron; the protocol between two real Modcron servers through the Bridge plugin.
- **Untried:** the UI steps; the `docker run` line as written (the image was run with an equivalent runner on host
  networking, so `host.docker.internal` was not needed); a bridge across two machines or the internet; a TLS proxy in front of the app;
  outages longer than a minute against a real server; attachments against a real server. The Bridge plugin is a beta.
