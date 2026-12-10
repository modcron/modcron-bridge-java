# 0002 The library runs on Java 21
**Status:** Accepted, for now (10 Dec 2026)
**Context:** The library goes into other people's applications, many on the current long-term-support Java.
**Decision:** Compile for Java 21; no preview features. Rejected: the newest Java only (would shut out most apps).
**Consequences:** The Modcron plugin, which runs on a newer Java, uses the protocol module as it is.
