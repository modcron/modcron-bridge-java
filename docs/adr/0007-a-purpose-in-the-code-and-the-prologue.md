# 0007 A purpose in the code and the prologue, and versions per purpose
**Status:** Accepted (30 Dec 2026)
**Context:** The protocol's keys, codes and encryption serve other uses than a bridge's messages. A code pasted into the
wrong place, or a connection to the wrong address, must not join two sides that mean different things. Another use may
need frames that a bridge does not have, and a new frame raises the protocol version: every released side would then
refuse a newer one for something neither of them uses.
**Decision:** A pairing has a **purpose**: a code prefix, a Noise prologue, what its sessions carry, and its words. The
messages purpose is what every released side speaks, unchanged. The protocol version counts per purpose, so a frame that
only one purpose allows does not raise the version of another. The library defines the messages purpose only; a host
defines its own. Rejected: a purpose field in `hello` (frozen, and a check that code can forget; the handshake cannot);
one version for all purposes (old and new sides would refuse each other for nothing).
**Consequences:** A connection to another purpose fails before a `bye` can be sent, so only the connecting side can say
something, and it can only guess: check the address. A released side says no more than that a message did not decrypt.
