# How fast one name takes messages

About 880 a second on a quiet local disk, about 330 a second while other programs sync to the same disk. The
disk sync before each acknowledgement is almost the whole cost.

## What ran

The outbox test in `ProofTest` (`theOutboxKeepsEventsThroughADayOfflineAndRefusesWhenFullInWords`): the replay of
5,000 small messages to one name, received by the library's `Intake`, over an in-memory link inside one Java process. Linux, a
local disk with real syncs, the Java process pinned to 4 CPUs, 5 runs in a row.

- **Quiet:** no other load to speak of; one sync took about 1 ms.
- **Busy:** other test suites ran on the same disk and the same 4 CPUs (load 10–23); one sync took about 2 ms.
- **Syncs off:** the same code with the sync skipped, for comparison only.

## Figures

Seconds to take all 5,000, and messages a second at the median.

| syncs | disk  | min s | median s | max s | messages a second |
|-------|-------|------:|---------:|------:|------------------:|
| on    | quiet |   5.4 |      5.7 |   5.8 |               880 |
| on    | busy  |   7.9 |     15.0 |  18.1 |               330 |
| off   | quiet |  0.28 |     0.34 |  0.37 |            14,700 |
| off   | busy  |  0.31 |     0.42 |  0.52 |            11,900 |

With syncs on, the syncs take 97–99% of the time. One name took 5,000 messages with 5,000 syncs, one for each.

## Why

`Intake.send` calls `mark.force()` (`SeenIds`, which syncs through `RecordFile.force`) before the acknowledgement
goes out, and a name's worker does not take its next message until that has returned. The sync is the promise that a
message taken is not handed on again: once acknowledged, the sender drops it, so its id has to be on disk by then.

A sync is shared only by those waiting for it at the same moment. One name has one worker, so it pays one sync a
message however many are waiting behind it; workers of several names share syncs.

## The traps when measuring

The figures here are from a local disk. Two other kinds of disk mislead:

- A container disk mounted with `fsync=volatile` makes syncs free, so timings there are far too good.
- A network disk such as NFS puts the network into every file operation, so timings there are slow and noisy, and
  do not show what the syncs cost on a local disk.

Check what holds the data, and its mount options, before you trust a figure.
