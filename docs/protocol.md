# Modcron Bridge protocol, version 1 (draft)

**Status: draft.** Frozen as version 1 at the first release; until then it may change without a version bump.
After that, a change is one of two kinds:

- **Compatible addition:** an optional field that a side which does not know it ignores, as receivers ignore every
  field not listed. It is listed under [Compatible additions](#compatible-additions) with the library version that
  first sends it, and does not change the version. Each has a test that a side of the first release (library 0.1.0)
  ignores it.
- **Everything else** (a new frame, a field changed or removed, a rule changed) raises the version.

Versions count per [purpose](#purposes). This page describes a bridge, whose purpose is messages; it is at version 1.

The parts marked **frozen** never change but by a compatible addition, so that sides of any two versions can always
tell each other so in words.

The words _must_, _must not_ and _may_ are used as in RFC 2119.

## Roles

A bridge joins two **sides**: a Modcron **server** and an **app**, or two servers. One side **listens** on a
WebSocket path; the other **connects** to it. An app always listens. Only the connecting side opens connections,
so it may sit behind NAT or a firewall; the listening side needs one address the other can reach.

- On a server: `/bridge/<pairing>` on its HTTP port for flows.
- In an app: a path of its own, `/modcron-bridge` by default.

## Keys and pairing

Each side has a long-lived **X25519 key pair** per pairing, made when the pairing is made and kept with its
secrets. Its **fingerprint** is the first 16 bytes of SHA-256 of the 32-byte public key, as base32 (RFC 4648
alphabet, upper case) without padding: 26 characters.

**Pairing code:** one side (the **maker**) makes it; a person pastes it into the other side (the **paster**) once.
Either the listening or the connecting side may be the maker. The code is the text `mcb1:` followed by base64url
(no padding) of the UTF-8 JSON object:

```json
{"v": 1, "address": "wss://example.com/modcron-bridge", "token": "<32 random bytes, base64url, no padding>",
 "fingerprint": "<maker's fingerprint>", "name": "investor-site", "expires": "2026-12-10T23:10:00Z"}
```

`address` is the listening side's address: present when the maker listens. When the maker connects, the person
also gives the maker the paster's listening address. A code is valid until `expires` (10 minutes after it was made)
and is used once. Making a new code ends the maker's earlier pairing, if any: the maker makes a new key pair for it.
Pasting a code does the same on the paster's side.

**First connection:** the handshake below runs with no pinned key. Right after it, the paster checks the other's
static key against `fingerprint` and closes if it differs; then the paster sends its `hello` carrying the `token`.
The maker sends nothing before that `hello`; it checks the token (unspent, not expired) and, if it is wrong, sends
`bye` with words (the words below) and closes. Otherwise both pin the
other's static public key, the token is spent, and the maker sends its `hello`.

**Later connections:** each side checks the other's static key equals the pinned one. A key that is not pinned is
refused: the side sends `bye` with words ("This side is not paired with '<name>' (or with this one): pair again with a new code.") and closes. Both send `hello` at
once.

**Refusing a code.** A refusal is a `bye` with its `reason` in words; no frame or field is added. A maker that spent a
code remembers a digest of its token for 24 hours (a code that ran out unspent is still held by its maker, whose own
expiry answers). It says the code "was already used or has expired" only when the token a key brings in its `hello`
matches that digest. Only a side presenting the spent code itself gets this answer; any other key gets "unknown", so a
stranger learns nothing about the code, or whether one was spent (only this side's name, as in any refusal of a
token): with any other token it says the code is not one it knows (made on another side, or this side was reset), and
with no token, that this side is not paired with the side named in the `hello`. To tell them apart, a side that holds
such a digest waits at most 5 seconds for the `hello` of a key it does not know, and changes nothing meanwhile. A side
with no spent code refuses at once, as before.

**Unpairing.** A side that unpairs while connected sends `bye` with `"unpaired": true` and its words, then closes and
forgets its keys. A side that gets such a `bye` unpairs too: it forgets the pinned key and keeps what waits to be
sent, for whichever side pairs next. A side unpaired while the other was away forgets its keys at once; the other
learns it only when its connections are refused as above, and stays paired (and so down) until it is paired again: a
refused key never unpairs a side, or anyone who can reach it could. A side that connects stops dialling while it has
neither a pinned key nor a pairing code.

Since library 0.5.0 a side that gets a `bye` with `unpaired` answers it with a `bye` that has `unpaired` too, and then
closes. The side that unpaired keeps the connection open for this answer, for 2 s at most: so it knows whether the other
side knows. An older side closes without an answer. When it unpaired itself, it has usually closed before the answer
comes; if not, it takes the answer for an unpairing by the other side, and the pairing is over anyway.

## Purposes

What a pairing is for is its **purpose**. It decides how its codes begin, the prologue of its handshake, what its
sessions carry, and the words of its refusals.

| Purpose | Code begins | Prologue | Carries |
|---|---|---|---|
| Messages: a bridge | `mcb1:` | `modcron-bridge` | messages, as on this page |

A host may use this protocol for a purpose of its own, with a code prefix and a prologue that no other purpose has. The
rest of this page holds for it too, but for what its sessions carry: messages, or [plain
bytes](#sessions-that-carry-bytes). Two purposes refuse each other:

- **A code** of another purpose is refused in words where it is pasted, before anything is sent, and ends no pairing.
- **A connection** to a side of another purpose fails in the handshake: the prologues differ, so the connecting side
  cannot decrypt the second handshake message. It closes, and no `bye` can be sent.

**A code's time** is judged by the side that made it, by its own clock. In a bridge the side it is pasted into judges it
too. A purpose may leave it to the maker alone, so that a side whose clock is wrong can still paste a good code.

**Ended while the other side was away.** In a purpose of its own a host may keep the keys of a pairing that it has
ended, only to answer. It then refuses the pinned key's next connection with a `bye` that has `unpaired` and its words,
in place of its `hello`: the handshake has proved both keys, so the receiver can believe it. Any other key is refused
as a stranger. A bridge does not do this, and takes `unpaired` only over an open connection.

Every side before library 0.4.0 has the messages purpose, and nothing about it has changed.

## Transport and encryption (frozen)

A WebSocket carries binary messages only. Inside it runs **Noise** with the pattern
`Noise_XX_25519_ChaChaPoly_SHA256` (Noise Protocol Framework, revision 34) and the prologue `modcron-bridge`
(14 bytes, ASCII), or that of another [purpose](#purposes). The prologue carries no version, so that a version mismatch can be refused in words:

1. connecting side → `e`
2. listening side → `e, ee, s, es`
3. connecting side → `s, se`

Handshake payloads are empty. One WebSocket binary message carries one handshake message.

After the handshake every WebSocket binary message is one Noise transport message: at most 65,535 bytes, so at most
65,519 bytes of plaintext. TLS (`wss://`) in front is allowed and adds nothing the protocol relies on: a proxy that
ends TLS can carry the bridge but cannot read it, and plain `ws://` on a private network is still private.

## Frames

Each decrypted transport message holds one **frame**: one byte of kind, then its body.

| Kind | Byte | Body |
|---|---|---|
| `J` | 0x4A | A JSON object (UTF-8), or the last part of one |
| `j` | 0x6A | A part of a JSON object, more follows (frozen) |
| `B` | 0x42 | A binary chunk of an attachment: `[16-byte message id][4-byte attachment index][4-byte offset]`, then at most 65,494 bytes of data. Integers are big-endian, unsigned |

A JSON object longer than one transport message is cut into parts: zero or more `j` frames and a last `J` frame,
sent one after the other with no other frame between them. The receiver joins them before reading the JSON.

JSON frames have a `"t"` field naming them. Fields not listed are ignored by a receiver; a sender adds none.

| `t` | Sent by | Fields |
|---|---|---|
| `hello` (frozen) | both, first | `protocol` (1), `kind` (`server` or `app`), `id` (the side's stable id), `name`, `software` (e.g. `modcron-bridge-java/0.1.0`), `maxMessageBytes`, `windowBytes`, `token` (first connection, paster only) |
| `bye` (frozen) | both | `reason` (words), before closing on purpose; `unpaired` (optional, true: this side has unpaired, and the receiver unpairs too; a side that does not know the field ignores it) |
| `offers` | both, after `hello` and on every change | `takes: [{name, description, answers, example}]`, `sends: [{name, description, example}]` |
| `msg` | both | `id`, `to` (a name), `call` (true when an answer is awaited), `timeoutMs` (calls), `payload` (JSON), `tags` (object of string to string; a tag without a value is `""`), `priority` (integer 0–9, 0 most urgent, Modcron's own scale; left out it is 5; carried, not acted on: order per name is the same whatever the priority), `traceId`, `history` (list of hops), `attachments: [{name, contentType, size, sha256}]` (an attachment is at most 4,294,967,295 bytes, as chunk offsets are unsigned 32-bit; a message with a larger one is refused in words) |
| `ack` | receiver | `id`, `result`: `taken`, `repeat` (already taken earlier), `busy` (try again later), `unknown-name`, `too-large`, `expired` (a call whose time ran out, or that was withdrawn), `refused`; `words` (for anything but `taken` and `repeat`) |
| `answer` | callee | `id` (of its own), `callId`, `payload`, `tags`, `attachments` (as in `msg`), or `error` (words); acknowledged like a `msg` |
| `withdraw` | caller | `id` of a call it no longer waits for |
| `ping` / `pong` | both | `at` (ISO instant, for information only) |

- A **message id** is a UUID: in JSON its text form (`8-4-4-4-12` hexadecimal), in a `B` chunk its 16 bytes.
- `sha256` is the attachment's SHA-256 in lower-case hexadecimal; `size` its length in bytes.
- An `example` is a JSON value showing what the payload looks like; it may be `null`.
- A **hop** is `{id, name, kind, node, at}`: the side's stable id and name, its kind (`server` or `app`), what on
  that side the message passed (a server: the node; an app: e.g. `event signup` or `call credit-check`), and the
  instant. The first hop is the origin. An app adds one hop naming itself and the event or call.

### Compatible additions

Optional fields added after the first release, each with the library version that first sends it. A side that does
not know one ignores it.

| Frame | Field | First sent by |
|---|---|---|
| `bye` | `unpaired` | 0.2.0 |
| `bye` | `unpaired`, in answer to one | 0.5.0 |

## Rules

- **Version (frozen).** A side whose `hello.protocol` it does not speak gets `bye` with words naming both sides and
  both versions, the newer first, so that both sides say the same ("investor-site speaks bridge protocol 2; modcron-1
  speaks 1: update modcron-1"), and the connection closes. Neither side guesses.
- **Delivery.** A sender keeps every `msg` and `answer` until it is acknowledged, and sends it again after every
  reconnect until then, in the order first sent. A receiver remembers the ids it has taken (and the result it gave)
  for at least 24 hours, and answers a repeat with `repeat` (or the same `refused` words) without handing it on
  again. A message first sent more than 24 hours ago and still unacknowledged is given up by the sender with the
  words "it may have been delivered". The 24 hours count from first sending: a message never sent, because the
  other side was away, keeps waiting.
- **Order.** Messages to one name are handed on in the order sent. A sender may have several messages to one name in
  flight. When a receiver answers `busy` or `unknown-name` to a message, it answers `busy` to every later message to
  that name on this connection, until that message comes again; the sender sends them again from that message on.
  Other names go on.
- **Busy.** A sender waits before sending again to a name that answered `busy`: 1 s, doubling to at most 30 s.
- **Names not offered.** A sender may hold messages to a name not in the other side's last `offers` until it is
  offered. A receiver answers `unknown-name` to a message to a name it does not take.
- **Acknowledge when taken.** A server acknowledges once the message is in a flow; an app once its handler has
  returned (an event's taker: once it is on disk). A handler that fails is acknowledged `refused` with its words.
- **Calls.** A call carries `timeoutMs`, the time left when it was sent. The receiver counts it from the call's
  arrival and hands the call on only while time is left; otherwise it acknowledges `expired`. A call is never handed
  on after its connection closed: a receiver drops what it holds of a closed connection, untaken. If the caller has
  no `ack` when its time is up, it sends `withdraw`; the receiver acknowledges the call `expired` if it has not
  handed it on (and then never does), or `taken` if it already has. The caller reports the call as timed out
  either way and acknowledges, then drops, an `answer` that comes after. An `answer` is matched to its call by
  `callId`; only the first is used.
- **Answers.** A callee keeps its `answer` until acknowledged. A repeat of a call it has taken is acknowledged
  `repeat` and its unacknowledged `answer` is sent again.
- **Window.** The sender has at most `windowBytes` (the smaller of the two `hello` values; default 4 MiB) of
  unacknowledged message bytes in flight, counting each `msg` or `answer`'s payload and attachments (a sender may add
  a fixed allowance per message for the rest of its frame). A message larger than the window is sent only when nothing
  else is in flight.
- **Size.** A message (JSON and attachments) larger than the other side's `maxMessageBytes` is not sent; the sender
  reports it as too large. A receiver acknowledges a larger one `too-large`. An app's default is 64 MiB.
- **JSON part.** The JSON of one frame is at most 16 MiB (16,777,216 bytes), counted as the bytes received; larger
  data goes in attachments. This is a fixed rule, not announced: a sender refuses a larger frame itself, in words, and
  a receiver that gets one ends the connection with `bye` "JSON part over 16 MB" (only a peer breaking the rule sends
  one). A side's `maxMessageBytes` is usually lower and applies first.
- **Attachments** travel as `B` chunks after their `msg` or `answer`, attachment by attachment, each in order of
  offset. Chunks of one message are not interleaved with another `msg` or `answer`; other frames may come between
  them. The message counts as received when the last chunk has arrived and every `sha256` matches; a mismatch is
  acknowledged `refused`. A message may be acknowledged `refused` or `too-large` before all its chunks have come: the
  receiver drops the chunks that still come, and the sender may leave out the chunks it has not sent.
- **Liveness.** Each side sends `ping` after 15 s without sending anything, and answers a `ping` with `pong`. No frame
  for 45 s means the other side is gone: close and, if connecting, reconnect.
- **Reconnect.** The connecting side retries with backoff: 1 s, doubling to at most 60 s, with ±20 % jitter. A newer
  connection from the same pinned key replaces an older one.
- **Offers.** A side keeps the last `offers` it received, for showing when the other side is offline.

## Sessions that carry bytes

A [purpose](#purposes) may carry plain bytes in place of messages. After the `hello`s such a session is one stream of
bytes each way. Its version is 1. No bridge has such a session: in one that carries messages, the kinds below are
unknown, as they are to every side before library 0.4.0.

| Kind | Byte | Body |
|---|---|---|
| `S` | 0x53 | 1 to 65,518 bytes, in the order sent. No id and no offset |
| `E` | 0x45 | Empty. The sender's last bytes have gone; the other direction goes on |

- **Nothing else but** `hello`, `bye`, `ping` and `pong`, each whole in one `J` frame. Any other frame, a `j` part, an
  `S` without bytes, or an `S` or `E` after an `E` ends the connection with a `bye` in words.
- `maxMessageBytes` and `windowBytes` of the `hello` mean nothing here.
- **No window.** A receiver that is not ready stops reading the connection, which holds back the sender.
- **Liveness** is as above, with two differences. A receiver does not count the time in which it does not read as
  silence: its 45 s begin when it reads again. Since library 0.4.1 it then waits longer, by the length of that time,
  for the other side to send anything, at most 120 s longer: what the kernel dropped while it did not read is sent
  again only after waits that grow with that time, and 120 s is the longest such wait of Linux unless it is set
  otherwise. A sender whose bytes are not taken waits for as long as anything comes from the other side. So a
  side sends its `ping`s also while it does not read.
- **The end.** A `bye` ends the session on purpose; a connection that ends without one was lost.
