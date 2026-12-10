# Modcron Bridge protocol, version 1 (draft)

**Status: draft.** Frozen as version 1 at the first release; until then it may change without a version bump.
After that, every change to a frame, a field or a rule here raises the version.

## Roles

A bridge joins two **sides**: a Modcron **server** and an **app**, or two servers. One side **listens** on a
WebSocket path; the other **connects** to it. An app always listens. Only the connecting side opens connections,
so it may sit behind NAT or a firewall; the listening side needs one address the other can reach.

- On a server: `/bridge/<pairing>` on its HTTP port for flows.
- In an app: a path of its own, `/modcron-bridge` by default.

## Keys and pairing

Each side has a long-lived **X25519 key pair** per pairing, made when the pairing is made and kept with its
secrets. Its **fingerprint** is the first 16 bytes of SHA-256 of the public key, as base32 without padding.

**Pairing code:** one side (the **maker**) makes it; a person pastes it into the other side once. It is the text
`mcb1:` followed by base64url (no padding) of the JSON object:

```json
{"v": 1, "address": "wss://example.com/modcron-bridge", "token": "<32 random bytes, base64url>",
 "fingerprint": "<maker's fingerprint>", "name": "investor-site", "expires": "2026-12-10T23:10:00Z"}
```

`address` is the listening side's address (present when the maker listens; when the maker connects, the person
also gives the maker's side the listening address). A code is valid until `expires` (10 minutes after it was made)
and is used once.

**First connection:** the handshake below runs with no pinned key. Right after it, the side that pasted the code
checks the other's static key against `fingerprint` (and closes if it differs), then sends its `hello` carrying the
`token`; the maker checks the token before it sends anything else. Both then
pin the other's static public key, and the token is spent. **Later connections:** each side checks the other's
static key equals the pinned one; anything else is refused and the connection closed.

**Unpairing** on either side forgets the keys. The other side's next connection then fails in words ("not paired:
pair again").

## Transport and encryption

A WebSocket carries binary messages only. Inside it runs **Noise** with the pattern
`Noise_XX_25519_ChaChaPoly_SHA256` (Noise Protocol Framework, revision 34) and the prologue
`modcron-bridge/1`:

1. connecting side → `e`
2. listening side → `e, ee, s, es`
3. connecting side → `s, se`

Handshake payloads are empty. Each side's first transport frame is its `hello`.

After the handshake every WebSocket binary message is one Noise transport message (at most 65,535 bytes). TLS
(`wss://`) in front is allowed and adds nothing the protocol relies on: a proxy that ends TLS can carry the bridge
but cannot read it, and plain `ws://` on a private network is still private.

## Frames

Each decrypted transport message holds one **frame**: one byte of kind, then its body. Kind `J` (0x4A): a JSON
object (UTF-8). Kind `B` (0x42): a binary chunk, `[16-byte message id][4-byte attachment index][4-byte offset]`
followed by data. JSON frames have a `"t"` field naming them:

| `t` | Sent by | Fields |
|---|---|---|
| `hello` | both, first | `protocol` (1), `kind` (`server` or `app`), `id` (the side's stable id), `name`, `software` (e.g. `modcron-bridge-java/0.1.0`), `maxMessageBytes`, `windowBytes`, `token` (first connection only) |
| `offers` | both, after `hello` and on every change | `takes: [{name, description, answers, example}]`, `sends: [{name, description, example}]` |
| `msg` | both | `id`, `to` (a name), `call` (true when an answer is awaited), `deadline` (calls: ISO instant), `payload` (JSON), `tags`, `priority`, `traceId`, `history` (list of hops, may be one), `attachments: [{name, contentType, size, sha256}]` |
| `ack` | receiver | `id`, `result`: `taken`, `repeat` (already taken earlier), `busy` (try again later), `unknown-name`, `too-large`, `expired` (a call past its deadline), `refused`; `words` (for anything but taken and repeat) |
| `answer` | callee | `id` (of its own), `callId`, `payload`, `tags`, `attachments`, or `error` (words); acknowledged like a `msg` |
| `withdraw` | caller | `id` of a call it no longer waits for (its deadline passed before its `ack`); the receiver acknowledges `expired` if it had not taken it |
| `ping` / `pong` | both | `at` |
| `bye` | both | `reason` (words), before closing on purpose |

A **hop** is `{serverId, serverName, node, at}`; an app adds one hop naming itself and the event or call.

## Rules

- **Version.** A side whose `hello.protocol` it does not speak gets `bye` with words naming both versions, and the
  connection closes. Neither side guesses.
- **Delivery.** A sender keeps every `msg` and `answer` until it is acknowledged, and sends it again after every
  reconnect until then, in the order first sent. A receiver remembers the ids it has taken for at least 24 hours and
  acknowledges a repeat `repeat` without handing it on again. After 24 hours unacknowledged, the sender gives the
  message up with the words "it may have been delivered".
- **Order.** Messages to one name are handed on in the order sent. A message the receiver answers `busy` is held, and
  so are the ones behind it to that name; other names go on.
- **Acknowledge when taken.** A server acknowledges once the message is in a flow; an app once its handler has
  returned (an event's taker: once it is on disk).
- **Calls.** A call has a `deadline`. If the caller has no `ack` by then it sends `withdraw` and reports the call as
  timed out: it is never delivered late. An `answer` is matched by `callId`.
- **Window.** The sender has at most `windowBytes` (the smaller of the two `hello` values; default 4 MiB) of
  unacknowledged message bytes, attachments included, in flight.
- **Size.** A message larger than the other side's `maxMessageBytes` is not sent; the sender reports it as too large.
  Attachments travel as `B` chunks after their `msg`, in order, and the message counts as received when the last
  chunk has arrived and every `sha256` matches.
- **Liveness.** Each side sends `ping` after 15 s without sending anything. No frame for 45 s means the other side is
  gone: close and, if connecting, reconnect.
- **Reconnect.** The connecting side retries with backoff: 1 s, doubling to at most 60 s, with ±20 % jitter. A newer
  connection from the same pinned key replaces an older one.
- **Offers.** A side refuses a `msg` to a name it does not take with `unknown-name`. A side keeps the last `offers`
  it received, for showing when the other side is offline.
