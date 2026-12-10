# 0001 Noise inside a WebSocket, not TLS client certificates
**Status:** Accepted (10 Dec 2026)
**Context:** Bridges cross reverse proxies that end TLS (nginx, cloud load balancers), and some run as plain `ws://`
on private networks. Both sides must prove who they are without a certificate authority.
**Decision:** A WebSocket carries a Noise XX session with each side's pinned X25519 key, built from the JDK's own
cryptography and checked against the published test vectors. Rejected: mutual TLS (ended by proxies; needs a CA or
pinning through the proxy); a shared bearer key (one leak exposes every message; no forward secrecy).
**Consequences:** We own a small cryptographic layer and must test it against the Noise test vectors; proxies need
only pass WebSockets.
