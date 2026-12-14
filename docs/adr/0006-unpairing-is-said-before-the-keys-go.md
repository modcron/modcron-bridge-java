# 0006 Unpairing is said before the keys go
**Status:** Accepted
**Context:** When one side unpairs, the other side only notices that the next connection is refused, so it shows
`DOWN` ("away for now") and its admin is never told to pair again. A side cannot treat an unknown key's knock as
"unpaired": anyone reaching its path could unpair it. `bye` is frozen; every change raised the protocol version.
**Decision:** A side that unpairs while connected sends `bye` with `"unpaired": true` over the authenticated session,
then forgets its keys. The receiver unpairs too: it forgets the pinned key, keeps its outbox for the next pairing, and
says so, naming the other side ("'modcron-1' unpaired this app: make a new pairing code to pair again; 3 events
wait to be sent after you pair again"). A side that does not know the field ignores it, and reads a plain `bye`. So
the rule on changes gains a class: a **compatible addition** (an optional field an older side ignores, listed with
the library version that first sends it, tested against a 0.1.0 side) keeps the version; anything else changes it.
Rejected: a new frame type (a version 1 side refuses an unknown `t`); a new version for one ignorable field (every
older side refused for nothing); a refused key as "unpaired" (anyone could unpair); dropping the outbox (no loss).
**Consequences:** `bye` gains one optional field, the only change to a frozen frame. An app unpaired by Modcron stays
`UNPAIRED` with those words across restarts, until it pairs again. An app unpaired while away never hears it: a
Modcron that knows the field stops dialling with no key and no code, so the app mostly sees silence and stays `DOWN`.
Refused knocks (mainly older Modcrons dialling with a new key) leave it `DOWN`, saying the other side does not recognise
this pairing and to make a new code if it was unpaired there. Any key reaching a paired, down app sets those words:
anyone who can reach it can make an operator check their Modcron, no more, as pairing again needs a code the operator
makes and pastes.
