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
ended by **unpairing** on either side, which drops the keys.
_Avoid_: registration, binding

**Pairing code** — A short text made by one side and pasted into the other once: the address to connect to, a
one-time token and the maker's key fingerprint. Valid 10 minutes, usable once.
_Avoid_: invite, token (the token is one part of it)

**Offer** — What a side tells the other it takes (calls and messages it accepts) and sends (events), each with a name,
a description and an example. Sent after every connect and whenever it changes.
_Avoid_: manifest, schema, capabilities

**Event** — A message an app sends on its own, named and declared once (`@BridgeEvent`); delivered once, in order
per name.
_Avoid_: notification, webhook

**Call** — A message sent to a name that answers; the caller waits up to its time limit. A call not acknowledged by
then is withdrawn, never delivered late.
_Avoid_: request (in prose), RPC

**Handler** — App code that takes a message sent to one of the app's names (`@BridgeHandler`); its return value is
the answer to a call.

**Acknowledgement** — The receiving side's word that it has taken a message (or why not: busy, nothing takes this
name, too large, refused). A message is sent again until acknowledged.
_Avoid_: receipt, confirmation

**Outbox** — The app's queue of messages not yet acknowledged, on disk, bounded. On a Modcron server the same role is
played by the sending node's inbox.
_Avoid_: queue (alone), buffer

**Message id** — Every message's unique id. A side remembers the ids it took for 24 hours and acknowledges a repeat
without taking it again.
