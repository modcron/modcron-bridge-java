# 0003 The outbox is append-only segment files, not a file per message or a database
**Status:** Accepted (10 Dec 2026)
**Context:** `send` must return only once the event is on disk, survive a crash at any point, keep order per name,
and stay bounded (10,000 messages or 100 MiB), without bringing a database into other people's apps.
**Decision:** Segment files of checksummed records (`M` message, `S` first sent, `D` done), appended and forced to
disk once for all senders waiting (group commit); a torn tail is cut off at start. Only the oldest segment is deleted;
a mostly done oldest segment is compacted by copying what still waits into the newest. Payloads are read back from
disk when sent, so memory holds only headers. Attachments are files of their own beside it. Rejected: a file per
message (a file and a directory force per event, many small files); an embedded database (a dependency and a format
we do not own); one JSON file rewritten (slow, and a crash mid-write loses it).
**Consequences:** The on-disk format is ours to keep readable across versions. A message whose `D` record is lost in
a crash is sent again and answered `repeat`. Reading stops at the first record whose checksum fails, wherever it is,
and what follows it is cut off: right for a torn tail (the only damage a crash makes), but a record damaged mid-file by
the disk loses the records after it.
