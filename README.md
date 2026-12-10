# Modcron Bridge for Java

**Work in progress: not released, not usable yet.**

A small Java library, with a Spring Boot starter on top, that joins a web app to a [Modcron](https://modcron.com)
server by one paired, encrypted, reliable connection: a **bridge**.

- The app **declares the events it sends** and **the calls it accepts**, and may **make calls** of its own.
- It **pairs once** with a Modcron server. From then on its events and calls show up in Modcron's Bridge nodes by
  name, with their descriptions, and Modcron's flows reach the app's calls the same way.
- **Every message is delivered once.** Events wait in an outbox on disk until Modcron acknowledges them, through
  restarts and through a day or more offline; the receiving side drops a repeat by its id.
- The app only listens (one WebSocket path on its own port); Modcron dials out. So a Modcron behind a firewall
  reaches an app in the cloud, with no inbound route to Modcron needed.

```java
@BridgeEvent(name = "signup", description = "A visitor signed up for updates")
public record Signup(String email, String name, Instant at) {}

bridge.send(new Signup(email, name, now));      // on disk when it returns; delivered once, in order

@BridgeHandler(name = "create-invite", description = "Makes an invite link for an email address")
public InviteLink createInvite(InviteRequest r) { ... }   // what Modcron's Bridge Call gets back

Quote q = bridge.call("quote", request, Duration.ofSeconds(10), Quote.class);
```

The wire protocol is written down in [docs/protocol.md](docs/protocol.md). Modcron's side is the Bridge plugin
(`modcron-nodes-bridge`); two Modcron servers can be bridged with the same protocol.

## Modules

- `modcron-bridge-protocol`: the protocol (frames, encryption, pairing codes), plain Java, no dependencies beyond the
  JDK and Jackson. Used by both the library and the Modcron plugin.
- `modcron-bridge`: the library (outbox, acknowledgements, events, calls).
- `modcron-bridge-spring-boot-starter`: Spring Boot auto-configuration.

Maven coordinates: `com.modcron:modcron-bridge` (and the two others), published to `https://repo.luumo.ai/releases`.

## Build

Needs Java 21 or newer and Maven: `mvn verify`.

## Licence

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
