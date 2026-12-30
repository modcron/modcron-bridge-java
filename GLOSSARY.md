# Glossary

**App** — A program that uses this library to join a bridge, such as a web app. The app always listens; a Modcron
server connects to it.
_Avoid_: client, service (a service is something else in Modcron)

**Server** — One running Modcron. Two servers can be bridged with the same protocol; one listens, the other connects.
_Avoid_: instance, node (a node is a step in a Modcron flow)

**Bridge** — The paired, encrypted, long-lived connection between a server and an app, or between two servers, and
the messages that cross it.
_Avoid_: tunnel, link (in prose)

**Side** — One end of a bridge. The **other side** is the far end as seen from here.
_Avoid_: peer (in prose), remote

**Pairing** — The lasting trust between two sides: each holds the other's public key. Made once with a pairing code;
ended by **unpairing** on either side, which drops the keys (and, when connected, tells the other side, which unpairs
too).
_Avoid_: registration, binding

**Unpaired** — The state of a side that holds no pairing: never paired, or unpaired by itself or by the other side. Its
waiting events stay in the outbox and are sent after it pairs again. A paired side whose other side is away is **down**,
not unpaired.
_Avoid_: disconnected, reset

**Pairing code** — A short text made by one side and pasted into the other once: the maker's address (when it
listens), a one-time token, the maker's key fingerprint and its name. Valid 10 minutes, usable once. A code
that has been used or has run out is refused in words, on the side that pasted it: already used or expired.
_Avoid_: invite, token (the token is one part of it)

**Purpose** — What a pairing is for. It decides how its codes begin, the prologue of its handshake, what its sessions
carry and the words of its refusals; two purposes refuse each other. A bridge's purpose is **messages**.
_Avoid_: kind (a side's kind is server or app), mode, type

**Pairing page** — The app's small admin page that shows the bridge's state and makes a pairing code. Open only to
whom the app says is admin.
_Avoid_: pairing endpoint, setup page

**Maker** — The side that makes a pairing code. The **paster** is the side it is pasted into. Either may be the
listening side. Making or pasting a code ends that side's earlier pairing.
_Avoid_: issuer, consumer

**Fingerprint** — A short text naming a side's public key (26 characters), carried in a pairing code so the paster
can check it reached the maker and not someone in between.
_Avoid_: key id, thumbprint

**Offer** — What a side tells the other it takes (calls and messages it accepts) and sends (events), each with a name,
a description and an example. Sent after every connect and whenever it changes.
_Avoid_: manifest, schema, capabilities

**Event** — A message an app sends on its own, named and declared once (`@BridgeEvent`); delivered once, in order
per name.
_Avoid_: notification, webhook

**Call** — A message sent to a name that answers; the caller waits up to its time limit. A call not acknowledged by
then is withdrawn, never delivered late.
_Avoid_: request (in prose), RPC

**Withdraw** — What a caller does with a call it has had no acknowledgement for when its time is up: it tells the
other side, which then never hands the call on.
_Avoid_: cancel, abort

**Handler** — App code that takes a message sent to one of the app's names (`@BridgeHandler`); its return value is
the answer to a call.

**Acknowledgement** — The receiving side's word that it has taken a message (or why not: busy, nothing takes this
name, too large, refused). A message is sent again until acknowledged.
_Avoid_: receipt, confirmation

**Outbox** — The app's queue of messages not yet acknowledged, on disk, bounded. On a Modcron server the same role is
played by the sending node's inbox. A message unacknowledged 24 hours after it was first sent is **given up** ("it may
have been delivered").
_Avoid_: queue (alone), buffer

**Window** — The most message bytes a sender may have unacknowledged at once on one connection (4 MiB by default),
so a fast side cannot swamp a slow one.
_Avoid_: buffer, quota

**Dialler** — What opens a connection from the connecting side to the listening side and reports what arrives on it.
The library brings the JDK's own; a host that counts and closes its sockets itself (a Modcron server) passes its own. The
**connector** around it keeps the backoff and starts a session on each connection.
_Avoid_: client, transport

**Acceptor** — The listening side's counterpart of the connector: starts a session on each connection accepted and holds
it until it is over, so that a side that stops leaves none behind.
_Avoid_: server, listener

**Stream of bytes** — What a session carries whose purpose is not messages but bytes: one stream each way, in order,
without messages, names or acknowledgements. A reader that takes its time holds the sender back.
_Avoid_: channel, tunnel

**Hop** — One place a message passed, kept in its history: which side, which node or event, and when.

**Message id** — Every message's unique id. A side remembers the ids it took for 24 hours and acknowledges a repeat
without taking it again.
