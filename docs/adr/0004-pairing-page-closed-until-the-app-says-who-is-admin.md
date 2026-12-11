# 0004 The pairing page is closed until the app says who is admin
**Status:** Accepted (10 Dec 2026)
**Context:** Making a pairing code ends the current pairing, and whoever pastes the code receives the app's events. An
app's admin login is its own (sessions, a code, Spring Security or none), so the starter cannot know it.
**Decision:** The starter serves the page at `/admin/modcron-bridge`, but refuses every request until the app declares
a `ModcronBridgeAdmin` bean that checks its admin login. The other way of pairing, a code made in Modcron, is a setting
(`modcron.bridge.pair-with`), taken once. Rejected: an open page (anyone could pair their own Modcron); depending on
Spring Security (most of our apps do not use it).
**Consequences:** An app that does nothing gets a page saying how to open it, never an open door.
