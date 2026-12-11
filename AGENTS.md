# AGENTS.md

Read first: [GLOSSARY.md](GLOSSARY.md), [docs/protocol.md](docs/protocol.md), [docs/adr/](docs/adr/).

- **This repository is public.** Everything committed here is read by strangers: no internal host names, people,
  chat, ticket numbers from private trackers, file paths from build machines, or credentials. Commits are authored
  `Modcron <noreply@modcron.com>`.
- **The protocol is a promise.** Any change to a frame, a field or a rule in `docs/protocol.md` changes the protocol
  version, is written there in the same commit, and keeps a test that an older side is refused in words.
- Use the glossary's words in code, messages and docs; add a term there in the same change that brings it.
- Build and test: `mvn verify`. Linters at zero warnings; no suppression lists.
- Tests are reliability and load tests with valid input against your own processes.
- Tests use a stand-in Modcron (`modcron-bridge/src/test/.../standin`, shared with the starter as a test jar): a
  connecting side built on the protocol module. Proofs use fixed seeds; fresh seeds run with `-Pexplore` and only
  report.
