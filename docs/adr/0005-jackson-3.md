# 0005 Jackson 3, as Spring Boot 4 uses
**Status:** Accepted, for now (10 Dec 2026)
**Context:** Frames, payloads and examples are JSON; the library needs one JSON library and exposes its tree type
(`JsonNode`) in the protocol module's frames.
**Decision:** Jackson 3 (`tools.jackson`), the one Spring Boot 4 brings. Rejected: Jackson 2 (a Spring Boot 4 app would
carry two Jacksons); our own JSON code (more to get wrong, and handlers want Jackson's mapping of records anyway).
**Consequences:** An app on Jackson 2 adds Jackson 3 beside it (other packages, so they do not clash).
