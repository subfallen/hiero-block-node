# BN publisher manager map: LiveStreamPublisherManager / StreamPublisherPlugin (multi-publisher coordination)

Scope: `block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/` at BN HEAD 232ca055.
Abbreviations: `LSPM` = LiveStreamPublisherManager.java, `PH` = PublisherHandler.java, `SPP` = StreamPublisherPlugin.java,
`PC` = PublisherConfig.java, `MSG` = facility-messaging/.../BlockMessagingFacilityImpl.java. All paths are `BN:` unless prefixed `CN:`.

## 1. Components

| Component | Responsibility | Where |
|---|---|---|
| `StreamPublisherPlugin` | gRPC service `publishBlockStream` (bidi). Overrides `open()` to parse requests as `PublishStreamRequestUnparsed` (items stay as bytes). One `PublisherHandler` per stream via `manager.addHandler`. Declares `ThrottleExempt` (no admission throttle, no auth in this module). Reads `hiero-correlation-id` header (truncated to 64 chars). | SPP:145-168, 210-213, 50-51 |
| `LiveStreamPublisherManager` | Singleton arbiter: which handler may stream which block number (`getActionForBlock`), per-block queues, single forwarder task to the messaging block-item ring, ack fan-out on `PersistedNotification`, verification-failure policy, resend bookkeeping, stall detection, flow-control budgets. Registered as a `BlockNotificationHandler` (gating, own platform thread `MessageHandler:LiveStreamPublisherManager`). | LSPM:77, SPP:187-195, MSG:975-1012 |
| `PublisherHandler` | Per-connection protocol state machine; runs on the PBJ/Helidon connection thread (`onNext`). Parses only the `BlockHeader`. Offers batches into the block's queue, sends Skip/Resend/Behind/EndOfStream/Ack. | PH:84, 228-261 |
| `MessagingForwarderTask` | Single virtual thread that drains `queueByBlockMap` in block order into `blockMessaging().sendBlockItems()` (Disruptor ring, `ProducerType.SINGLE`, size 512, blocking publish). | LSPM:1504-1639, MSG:254-259, 414-415 |

## 2. Manager state (all in-memory, rebuilt at start)

| Field | Meaning | Mutated by |
|---|---|---|
| `nextUnstreamedBlockNumber` | lowest block number no handler has been granted yet. "First header wins" is a CAS N -> N+1 on this. | `resolveActionForHeader` LSPM:1220-1228, `ensureNextGreaterThanPersisted` 1133-1144, `streamBeforeEmbOrElse` 1203-1217, `endAllHandlersAndClearTracking` 676 (plain `set`, can lower it) |
| `lastPersistedBlockNumber` | the **ack watermark** (not the storage watermark): highest block acknowledged to publishers. | init 915, `handlePersisted` 627 |
| `lastForwardedBlockNumber` | block the forwarder is working on; reset to -1 whenever the queue map is empty (1628). | forwarder only |
| `queueByBlockMap` | blockNumber -> `ConcurrentLinkedDeque<BlockItemSetUnparsed>` owned by the ACCEPT winner. Unbounded in count and size (per block cap = `server.maxMessageSizeBytes`, default 131,072,000 bytes, PH:185, 818). | `registerQueueForBlock` 315, forwarder 1588, `blockIsEnding` 357, `endStalledBlock` 882, `clearObsoleteQueueItems` 766, `discardIfInconsistent` 1044, resets 690/417 |
| `activeStreamHandlerByBlock` | blockNumber -> handlerId holding ACCEPT and not yet at `endOfBlock`. Input to stall detection. | 318, 339, 362, 678, 771, 845-858 |
| `blockProofs` | blockNumber -> proof item held back by the forwarder until `BlockEnd` is received. | forwarder 1541/1582, `clearCollectedBlockEnd` 1018 |
| `endBlocksReceived` | blocks for which the winning handler delivered `BlockEnd`. | `endOfBlock` 329, forwarder 1589 |
| `blocksToResend` | blocks the manager wants a publisher to send again (sorted). Clamps acks. | `scheduleResend` 1003-1011, `getActionForHeader` 1102, `handlePersisted` 605, `pruneStaleResendEntries` 1062, reset 687 |
| `activeResendBlocks` | blockNumber -> **`lastPersistedBlockNumber` at the moment the resend was claimed** (1107). Clamps acks; exempts block from normal stall rule. | 1107, 337, 359, 859, 688 |
| `persistedAheadOfAck` | range set of blocks persisted (any source) above the ack watermark; suppresses pointless resends. | 598, 639 |
| `latestAckedBlock` | (number, rootHash) of last ack, for `AcknowledgeOnly` / SKIP_AND_ACK replies. | 626 |
| `handlers`, `handlerFlowState` | connected handlers and their penalty state. | `addHandler` 240-241, `removeHandler` 266-267 |
| `resetIsActive` | spin gate (park 10 us) for `addHandler`, `getActionForBlock`, forwarder during `endAllHandlersAndClearTracking`. | 178, 211, 674, 698, `awaitReset` 255-262 |

## 3. Config knobs (`@ConfigData("producer")`, PC:47-60; env prefix `PRODUCER_`)

| Property | Default | Bounds | Effect |
|---|---|---|---|
| `batchForwardLimit` | Long.MAX_VALUE | >= 100,000 | batches per forwarder task before it exits and is relaunched |
| `publisherUnavailabilityTimeout` | 300 s | >= 0 | no handlers for this long -> `PUBLISHER_UNAVAILABILITY_TIMEOUT` status notification (consumed elsewhere, e.g. backfill) |
| `MaxFutureBlocksBeforeStalled` (env `PRODUCER__MAX_FUTURE_BLOCKS_BEFORE_STALLED`) | 3 | 3..50 | stall rule K: block N is stalled when some block M > N+K completes |
| `staleResendPruneBuffer` | 100 | 0..200 | resend entries more than this far behind a newly persisted block are dropped (gap handed to backfill) |
| `perHandlerMessageBudget` | 100 | 10..100,000 | `onNext` calls per handler per refresh interval |
| `totalMessageBudgetPerInterval` | 1000 | >= 10 | aggregate consumed budget that triggers "withhold all" |
| `flowControlRefreshIntervalNanos` | 10,000,000 (10 ms) | 0.1..100 ms | refresh cadence, also the park quantum in `onNext` |
| `consecutiveFullBudgetIntervalsForPenalty` | 15 | >= 10 | exhausted intervals in a row before a penalty |
| `penaltyDurationSeconds` | 30 | 2..600 | penalty = 30 s x penaltyCount (escalating) |
| `penaltyResetIntervalSeconds` | 3600 | 600..86400 | tumbling reset of penalty counts |
| `duplicateBlockSkipWindow` | 5 | 1..10 | header <= ack watermark by at most this -> SkipBlock + Ack, else `EndOfStream(DUPLICATE_BLOCK)` |
| `port` | null (shares `server.port` 40840) | | dedicated publisher port |

Related: `node.earliestManagedBlock` default 0 (app-config NodeConfig:22); `server.maxMessageSizeBytes` 131,072,000; `messaging.blockItemQueueSize` 512, `messaging.blockNotificationQueueSize` 32 (MessagingConfig:43-44); `verification.allSourcesRequireOrdering` true, `activeSessionsBufferSize` 101. Helm chart (`charts/block-node-server/values.yaml`) overrides none of the `PRODUCER_*` flow-control/stall values.
Hard-coded: forwarder idle wait 5 ms (LSPM:78), handler shutdown delay 10 ms (PH:96), scheduled executor threads = clamp(cores/2, 2, 12) virtual (LSPM:215-224).

## 4. Threading model

- **PBJ connection thread per publisher**: `PH.onNext` -> `getActionForBlock`, `registerQueueForBlock`, `endOfBlock` (incl. `checkForStalledHandlers`, which may send `EndOfStream(TIMEOUT)` on *another* handler's reply pipeline), `closeBlock` (may launch forwarder). Flow-control parking happens on this thread (`while (budget <= 0) parkNanos(10 ms)`, PH:233-236), i.e. the socket stops being read -> HTTP/2/TCP back pressure to the CN.
- **Forwarder**: one virtual thread (`threadManager.getVirtualThreadExecutor()`, LSPM:1328). Only producer of the block-item ring (`ProducerType.SINGLE`). `sendBlockItems` blocks when the 512-slot ring is full behind a gating consumer (verification etc.). There is no back pressure from the forwarder to handlers: queues simply grow (todo at PH:257-259).
- **Notification thread** (`MessageHandler:LiveStreamPublisherManager`, platform): `handleVerification`, `handlePersisted`. Ack fan-out uses `handlers.values().parallelStream()` on the common ForkJoinPool and joins before returning (LSPM:628-632); the handler is gating on the 32-slot notification ring, so a blocked ack write delays every other notification consumer once the ring fills.
- **Scheduled executor** (virtual threads): flow-control refresh every 10 ms (also restarts a dead forwarder if any queue is non-empty, LSPM:1374-1381), publisher-unavailability timeout, delayed handler shutdowns.
- No lock protects the composite state; consistency relies on CAS on `nextUnstreamedBlockNumber`, concurrent collections, and ordering comments. `handlePersisted`/`handleVerification` are serialized with each other but race with all handler threads and the forwarder.

## 5. Startup

`StreamPublisherPlugin.start()` builds the manager from `applicationStateFacility().storedBlocks()` (SPP:187-190). `initializeBlockNumbers` (LSPM:905-934):

| Storage at start | lastPersisted | nextUnstreamed | First acceptable header |
|---|---|---|---|
| empty | -1 | `earliestManagedBlock` (0) | exactly EMB; or any B < EMB (one-shot pre-EMB accept, 1207-1213); B > EMB -> `BehindPublisher(-1)` (wire uint64 max; CN computes -1+1 = 0, CN:BlockNodeStreamingConnection:472) |
| last stored L < EMB | L | EMB | any B with L < B <= EMB (first one wins; creates an unmanaged gap L+1..B-1) |
| last stored L >= EMB | L | L+1 | exactly L+1. Uses only `storedBlocks.getLast().rangeEnd()`: interior gaps are ignored. |

There is no handshake: the BN learns the publisher's position from the first header and answers Skip / Behind / EndOfStream(DUPLICATE_BLOCK).

## 6. Arbitration: `getActionForBlock` (per batch, LSPM:286-303)

Called with `previousAction` = the handler's last action for the block (null on a header).

Header (`getActionForHeader`, 1099-1130), evaluated in this order:
1. N in `blocksToResend` -> remove (one winner) -> `activeResendBlocks.put(N, lastPersisted)` -> **ACCEPT**; loser of the remove -> SKIP.
2. N <= lastPersisted: within `duplicateBlockSkipWindow` (5) -> **SKIP_AND_ACK** (SkipBlock(N) then Ack(latest)); else **END_DUPLICATE** (`EndOfStream(DUPLICATE_BLOCK)`, connection closed).
3. lastPersisted < N < nextUnstreamed -> **SKIP** (someone else has/had it), except the one-shot pre-EMB accept.
4. N == nextUnstreamed -> CAS N -> N+1: winner **ACCEPT**, loser SKIP (or SEND_BEHIND if it moved backwards).
5. N > nextUnstreamed -> **SEND_BEHIND**: `BehindPublisher(lastPersisted)` (note: lastPersisted, not nextUnstreamed-1), stream stays open, `NextExpectedPublisherBlockNotification` emitted (PH:1193-1197).

Mid-block batch (`previousAction == ACCEPT`, 1173-1182): ACCEPT while the block's queue is still in `queueByBlockMap`, else SKIP (the queue was taken away: stall, persisted elsewhere, reset).

Consequences:
- Exactly one publisher supplies each block; every other publisher that sends header N gets `SkipBlock(N)` and its already-sent items are dropped (`blockItemSetsDropped`, PH:575-584). No redundant copy is retained.
- Different blocks can be owned by different publishers concurrently (N by A, N+1 by B...). The forwarder is strictly head-of-line on the lowest in-flight block.
- A winner that goes silent keeps the block until one of: its connection drops (`blockIsEnding`), stall detection fires, or the block is persisted from another source.

```mermaid
stateDiagram-v2
    [*] --> Unstreamed
    Unstreamed --> InFlight: header N == nextUnstreamed, CAS won (ACCEPT)
    InFlight --> EndReceived: BlockEnd(N) (endOfBlock)
    EndReceived --> Forwarded: forwarder sends held proof, removes queue
    Forwarded --> Acked: PersistedNotification success, not clamped
    InFlight --> ToResend: owner disconnects / new header / AcknowledgeOnly (blockIsEnding)
    InFlight --> ToResend: stall (some M > N+K completed) -> EndOfStream(TIMEOUT) to owner
    InFlight --> Dropped: same block persisted from another source -> EndOfStream(TIMEOUT) to owner
    Forwarded --> ToResend: verification failure (BAD_BLOCK_PROOF, parse/missing, CANCELLED)
    EndReceived --> ToResend: proof collected but queue not empty (discardIfInconsistent)
    ToResend --> InFlight: any handler sends header N (claims resend)
    ToResend --> Abandoned: > staleResendPruneBuffer behind a persisted block (gap left to backfill)
    Forwarded --> Reset: persistence failure / END_ALL verification failure (all tracking cleared)
    EndReceived --> Wedged: BlockEnd received but no batch ended with a proof (no exit, see findings)
```

## 7. Handler -> messaging transfer

1. `handleAccept` (PH:808-833): on header create a new `ConcurrentLinkedDeque`, `registerQueueForBlock` (clears stale proof/end markers, publishes the queue, records the owner; LSPM:306-319). Every accepted batch: byte ceiling check, `offer`, `signalDataReady()`.
2. Forwarder loop (LSPM:1517-1607): `determineCurrentBlockNumber` = keep `lastForwarded` while its queue exists, else lowest key of `queueByBlockMap`. Drain batches with `poll` -> `sendBlockItems(BlockItems(items, N, isStart = first item is header, isEnd = false))`. A batch whose **last item** is a BlockProof is split: preceding items forwarded, the proof parked in `blockProofs`.
3. `BlockEnd(N)` (PH:648-692) -> `endOfBlock` (LSPM:327-351): mark `endBlocksReceived`, drop from resend/stall tracking, run stall check, return `RESEND(lowest blocksToResend)` or ACCEPT; then `closeBlock` (ensures forwarder is running).
4. Forwarder, seeing proof + end marker and an empty queue: remove queue and markers, `sendBlockItems(proof, N, isEnd = true)` (1579-1599). If the queue still holds batches at that point the block is discarded and rescheduled (`discardIfInconsistent`, 1031-1052).

Ordering guarantees actually provided: batches within one queue are FIFO; blocks are forwarded lowest-in-flight first, but **not** globally ascending (a resent block N is forwarded after N+1.. that were already forwarded; a new attempt at N re-sends a header for N after partial items of the old attempt). Downstream must tolerate a new header before the previous block's end (verification cancels the old session, VerificationServicePlugin:248-251) and relies on verification result ordering (`allSourcesRequireOrdering=true`) to keep persistence in order.

## 8. Acknowledgement fan-out (`handlePersisted`, LSPM:586-656)

On success for block P (any provider, any source; provider priority is ignored):
1. `checkForStalledHandlers(P)`.
2. If P > ack watermark: `persistedAheadOfAck.add(P)`; `blocksToResend.remove(P)`.
3. If P > ack watermark: prune resend entries <= P-100; `ack = correctForResendAndStreaming(P)` = min(P, lowest key of `queueByBlockMap` - 1, lowest `activeResendBlocks` - 1, lowest `blocksToResend` - 1) (715-728); drop obsolete incomplete queues <= ack; if ack > watermark: set `latestAckedBlock`, `lastPersistedBlockNumber = ack`, and send `BlockAcknowledgement(ack, rootHash or empty)` to **every** handler (active and passive) in parallel; finally `ensureNextGreaterThanPersisted(P)` (uses P, not ack).

The ack is cumulative ("everything <= N", proto block_stream_publish_service.proto:279-288, CN prunes on it, CN:BlockNodeStreamingConnection:278-291) but is computed from in-memory bookkeeping of *known* in-flight/resend blocks, not from contiguous storage (comment 724-726 admits this).

On failure with `blockSource == PUBLISHER` (from **any** persistence provider: recent files, historic zip, cloud archive, cloud expanded): `endAllHandlersAndClearTracking(P, PERSISTENCE_FAILED)` (649-650).

`AcknowledgeOnly(n)` from a passive publisher: if n <= watermark reply immediately with the latest ack, else nothing until the next fan-out (PH:484-523).

## 9. Verification failure policy (`handleVerification`, LSPM:478-561, 1791-1838)

Only failures with `source == PUBLISHER` and `lastPersisted < N < nextUnstreamed` are handled.

| FailureType | Resend scheduled | Streams |
|---|---|---|
| BAD_BLOCK_PROOF | yes | only the handler that has N in `unacknowledgedStreamedBlocks` gets `EndOfStream(BAD_BLOCK_PROOF)`; it shuts down on its next `onNext` (`immediate=false`, PH:345-360, 385-387) |
| UNABLE_TO_PARSE, MISSING_MANDATORY_FIELD, MISSING_MANDATORY_ITEM, UNSUPPORTED_STREAM_FORMAT | yes | none |
| CANCELLED (complete block evicted) | yes | none |
| CANCELLED_INCOMPLETE | no | none |
| MISSING_VERIFICATION_DATA, UNKNOWN_ERROR, UNRECOGNIZED_PROOF_TYPE, UNSUPPORTED_HAPI_VERSION, UNSUPPORTED_ITEM_TYPE | no | END_ALL: every handler gets `EndOfStream(ERROR)`, all tracking cleared, `nextUnstreamed = N` |

Informational failures (block recently verified OK) never schedule a resend.

Resend delivery: a `ResendBlock(N)` is only ever sent as the *reply to some handler's next `BlockEnd`* (LSPM:345-347, PH:685); there is no push. The CN then rewinds `streamingBlockNumber` to N if still buffered, else closes with TOO_FAR_BEHIND/ERROR (CN:BlockNodeStreamingConnection:410-433). The whole block is resent; there is no partial resume. After N the CN re-walks N+1.. and gets one SkipBlock per already-held block.

## 10. Stall detection (`checkForStalledHandlers`, LSPM:836-864)

Purely event driven: runs on every `endOfBlock(M)` and every successful `PersistedNotification(M)`; no timer.
For each (N, owner) in `activeStreamHandlerByBlock` without an end marker:
- M == N (same block completed/persisted elsewhere): drop N's queue, `EndOfStream(TIMEOUT)` to owner, no resend.
- M > N + K (K=3) and N is not a live resend: drop queue, `EndOfStream(TIMEOUT)` to owner, `scheduleResend(N)`.
- N is a live resend and M > `activeResendBlocks[N]` + K: same, resend rescheduled. `activeResendBlocks[N]` is the ack watermark at claim time (<= N-1), while M is a tip block number.

Timing with CN `blockStream.blockPeriod` = 2 s (CN BlockStreamConfig:53): a silent winner is detected no sooner than the completion of N+4 by other publishers (>= ~8 s live), and never if no other publisher completes blocks.

## 11. Flow control (`refreshFlowControl`, LSPM:1394-1484)

Every 10 ms: (1) hourly penalty-count reset; (2) snapshot budgets, `consumed_h = clamp(perHandler - budget_h, 0, perHandler)`; (3) if sum >= `totalMessageBudgetPerInterval`: set every positive budget to 0 and **return without refreshing anyone**; (4) else per handler: exhausted -> streak++; streak >= 15 -> penalty (budget = -1 for 30 s x count); otherwise CAS budget back to `perHandlerMessageBudget`.
Budget is per `onNext` call (messages, not bytes). `Long.MIN_VALUE` marks a handler in delayed shutdown.

## 12. Failure paths summary

| Event | What the code does |
|---|---|
| Owner disconnects mid-block / sends new header / AcknowledgeOnly / EndStream mid-block | `blockIsEnding`: queue removed; resend scheduled if lastPersisted < N < nextUnstreamed (LSPM:354-370) |
| Owner silent mid-block, other publishers active | head-of-line block until N+4 completes; then TIMEOUT + resend |
| Owner silent, no other publisher | nothing (no timer) |
| Block exceeds 131 MB cumulative | `EndOfStream(INVALID_REQUEST)`, `blockIsEnding` -> resend |
| Empty item set / unparsable header | `EndOfStream(INVALID_REQUEST)` |
| `BlockEnd` for block with no proof-terminated batch | not validated; see findings (forwarder wedge) |
| Messaging ring full | forwarder blocks; handler queues grow without bound |
| Forwarder task throws | polled batch is lost; relaunched at next `closeBlock` or 10 ms tick |
| Persistence failure (PUBLISHER source, any provider) | all handlers `EndOfStream(PERSISTENCE_FAILED)`; tracking cleared; `nextUnstreamed = N` |
| Ack write fails | that handler shuts down (PH:329-333) |
| Plugin stop | unregister notifications; each handler gets `EndOfStream(SUCCESS)` and is completed; forwarder `cancel(true)` (the loop ignores interrupts, LSPM:1250-1252, 1522); queues cleared; scheduler `shutdownNow` (LSPM:397-427). No drain of in-flight blocks, no final acks. |

## 13. Invariants the code relies on (and where they are not enforced)

1. A block's BlockProof is the last item of a batch and nothing follows it before `BlockEnd` (forwarder 1536-1556; not validated in PH).
2. Every `BlockEnd` follows a proof (not validated).
3. Only one thread publishes to the block-item ring (`ProducerType.SINGLE`); holds because `forwarderRestarting` + `isDone` guard a single forwarder.
4. `PersistedNotification`s for publisher blocks arrive in ascending order with no holes (provided indirectly by verification ordering; not checked here).
5. A failed `PersistedNotification` means the block is not durably stored (false when a secondary provider fails).
6. `activeResendBlocks.get(N)` is non-null between `containsKey` and `get` (LSPM:856-857; racy).
7. The reply `Pipeline.onNext` is safe to call concurrently from the connection thread, the notification thread/FJ pool and other handlers' threads (stall TIMEOUT); not established in this module.

## 14. Message flow: normal block with two publishers

```mermaid
sequenceDiagram
    participant A as CN A
    participant B as CN B
    participant HA as Handler A
    participant HB as Handler B
    participant M as Manager
    participant F as Forwarder
    participant R as Messaging ring
    A->>HA: items[header N,...]
    HA->>M: getActionForBlock(N,null) -> CAS N->N+1 -> ACCEPT
    HA->>M: registerQueueForBlock(N)
    B->>HB: items[header N,...]
    HB->>M: getActionForBlock(N,null) -> SKIP
    HB-->>B: SkipBlock(N)
    F->>R: BlockItems(N, start)
    A->>HA: items[..., proof]
    F->>R: BlockItems(N) (proof parked)
    A->>HA: BlockEnd(N)
    HA->>M: endOfBlock(N) -> ACCEPT (or RESEND(x))
    F->>R: BlockItems(N, proof, end)
    Note over R: verification -> persistence -> PersistedNotification(N)
    M-->>A: BlockAcknowledgement(N)
    M-->>B: BlockAcknowledgement(N)
```
