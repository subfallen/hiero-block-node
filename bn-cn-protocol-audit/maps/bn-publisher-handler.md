# BN `PublisherHandler` — per-publisher connection handler (technical map)

Scope: `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java` (1365 lines), read in full,
plus the parts of `LiveStreamPublisherManager.java` (the manager, "LSPM"), `StreamPublisherPlugin.java`, `PublisherConfig.java`,
PBJ `PbjProtocolHandler` (pbj-grpc-helidon sources, v0.14.0 from the local gradle cache; BN builds with PBJ 0.16.4, so PBJ details are
"medium confidence"), Helidon 4.3.4 `Http2ServerStream`/`Http2ConnectionWriter`, and the CN peer
(`CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java`,
`BlockNodePublisherConnection.java`).

Abbreviations: PH = PublisherHandler, LSPM = LiveStreamPublisherManager, BNSC = BlockNodeStreamingConnection (CN),
BNPC = BlockNodePublisherConnection (CN). Line refs are `file:line` at BN HEAD 232ca055 / CN HEAD 5c0d5a8c.

---

## 1. Where the handler sits

```
CN worker thread ──gRPC bidi (HTTP/2, one stream per CN<->BN connection)──► Helidon conn thread
                                                                             │ inboundData (ArrayBlockingQueue(32) per stream)
                                                                             ▼
                                              Helidon per-stream virtual thread ── PbjProtocolHandler.data()
                                                                             │ Pipelines.bidiStreaming: bytes -> PublishStreamRequestUnparsed
                                                                             ▼
                                                       PublisherHandler.onNext()   (one PH per stream)
                                                          │  getActionForBlock / registerQueueForBlock / endOfBlock / blockIsEnding
                                                          ▼
                                                 LiveStreamPublisherManager (singleton)
                                                   queueByBlockMap ──► MessagingForwarderTask (1 virtual thread) ──► BlockMessagingFacility.sendBlockItems
                                                   handleVerification / handlePersisted  ◄── messaging notification thread
                                                          │ (parallelStream over handlers)
                                                          ▼
                                       PublisherHandler.sendAcknowledgement / endStreamWithCode ──► replies.onNext (blocking socket write)
```

* Handler creation: `StreamPublisherPlugin.open()` builds a bidi pipeline whose request mapper is
  `standardParse(PublishStreamRequestUnparsed.PROTOBUF, bytes, maxMessageSize)` and whose method is
  `publisherManager.addHandler(replies, handlerMetrics, correlationId)` (StreamPublisherPlugin.java:145-167, 210-213).
  Only the *first* item of each `BlockItemSet` is ever inspected by the handler (to see whether it is a `BlockHeader`); block items
  stay as unparsed `Bytes` (the "unparsed" optimisation, StreamPublisherPlugin.java:136-142).
* `hiero-correlation-id` request header is truncated to 64 chars and used only for logging (StreamPublisherPlugin.java:155-156, 222-236).
* The plugin is `ThrottleExempt` and has no authentication / publisher identity of its own (StreamPublisherPlugin.java:47-51).
  Any client that can reach the publisher port gets a handler.
* `LSPM.addHandler` (LSPM:227-248): `awaitReset()`, allocate id, `new PublisherHandler`, cancel the
  publisher-unavailability timer, `handlers.put`, `handlerFlowState.put`, publish `PUBLISHER_CONNECTED`. There is **no cap on the number
  of handlers** (only `server.maxTcpConnections`=1000 x `server.http2.maxConcurrentStreams`=100).

## 2. Handler state

| Field (PH line) | Type | Meaning | Written by |
|---|---|---|---|
| `currentStreamingBlockNumber` (112) | AtomicLong, `-1` = none | block whose header was last seen on this stream | onNext thread; `resetState()` from *any* thread |
| `currentBlockQueue` (114) | AtomicReference<Deque<BlockItemSetUnparsed>> | the `ConcurrentLinkedDeque` registered with LSPM for the block (only non-null after ACCEPT of a header) | same |
| `blockAction` (143) | AtomicReference<BlockAction> | last action LSPM returned for the current block; passed back as `previousAction` | same |
| `currentBlockBytes` (135) | volatile long | cumulative `measureRecord()` bytes accepted for current block | onNext thread; `resetState()` |
| `unacknowledgedStreamedBlocks` (116) | ConcurrentSkipListSet<Long> | blocks this handler streamed through `EndOfBlock` and that are not yet acked; used only to pick the "supplier" for `BAD_BLOCK_PROOF` | onNext (add, 671), messaging thread (remove 308/352) |
| `isActive` (118) | AtomicBoolean | `false` = "an EndOfStream was sent, shut down on next onNext" (`scheduleShutdown`, 385-387) | any |
| `shutdownActive` (119) | AtomicBoolean | shutdown already started (non-atomic check-then-set, 391/397) | any |
| `messageBudget` (124) | AtomicLong | flow-control tokens. `>0` run; `0` parked (budget used / aggregate pause); `-1` penalty; `Long.MIN_VALUE` delayed shutdown pending | onNext (decrement 241), LSPM refresh task, shutdown |
| `handlerMode` (150) | ACTIVE / PASSIVE / CLOSED | gauge bookkeeping only (`publisher_active_handlers` / `publisher_passive_handlers`) | onNext, shutdown |
| `maxTotalBlockBytes` (129,185) | int | = `server.maxMessageSizeBytes` (default 131_072_000) — reused as the per-block cumulative ceiling | ctor |

"Mid-block" is defined as `currentStreamingBlockNumber > -1 && currentBlockQueue != null` (PH:1013-1019) — i.e. only a block for
which this handler *won ACCEPT*.

### 2.1 Per-block state machine of one handler

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Idle: items w/o header -> drop (metric stream_sets_dropped) [575-585]
    Idle --> Idle: EndOfBlock -> log INFO, ignore [652-659]
    Idle --> Idle: AcknowledgeOnly(n) -> ack(latest) if n<=latest [484-523]
    Idle --> Streaming: header N, LSPM=ACCEPT -> new queue, registerQueueForBlock [808-815]
    Idle --> Idle: header N, LSPM=SKIP -> send SkipBlock(N), resetState [836-842,1093-1106]
    Idle --> Idle: header N, LSPM=SKIP_AND_ACK -> SkipBlock(N) + Ack(latest) [845-851,1125-1133]
    Idle --> Idle: header N, LSPM=SEND_BEHIND -> BehindPublisher(lastPersisted), resetState, notifyBehindPublisher [874-887,1188-1203]
    Idle --> Closing: header N, LSPM=END_DUPLICATE -> EndOfStream(DUPLICATE_BLOCK) [890-900]
    Idle --> Closing: LSPM=END_ERROR/RESEND -> EndOfStream(ERROR) [601-612]
    Streaming --> Streaming: items, LSPM=ACCEPT -> offer to queue, signalDataReady [816-833]
    Streaming --> Streaming: header N again (same number) -> NEW queue replaces old one in LSPM, bytes reset [558,810-815]
    Streaming --> Idle: items, LSPM=SKIP (queue gone) -> SkipBlock(N), resetState
    Streaming --> Idle: header M != N -> blockIsEnding(N), resetState, then evaluate M [558-566]
    Streaming --> Idle: AcknowledgeOnly -> blockIsEnding(N), resetState [489-500]
    Streaming --> Idle: EndOfBlock, LSPM=ACCEPT(N) -> resetState [676-683]
    Streaming --> Idle: EndOfBlock, LSPM=RESEND(R) -> ResendBlock(R), resetState [685,854-869]
    Streaming --> Closing: bytes > maxTotalBlockBytes -> EndOfStream(INVALID_REQUEST) [818-824]
    Streaming --> Closing: EndStream(any) -> blockIsEnding(N), shutdown, no reply [922-932]
    Closing --> [*]: shutdown(): removeHandler, replies.onComplete, closeConnection [959-969]
```

Things the handler does **not** validate: that `EndOfBlock.blockNumber` equals the current block (only an INFO log, PH:661-669); that
the block contained a `BlockProof`; item ordering; anything about the header other than `number` (parsed at PH:545).

## 3. Request handling in detail (`onNext`, PH:227-261)

1. **Flow-control gate** (233-241): `while (messageBudget <= 0) parkNanos(flowControlRefreshIntervalNanos)`; then `decrementAndGet`.
   The loop does not check interruption, has no deadline, and can only be released by the LSPM refresh task or by `shutdown()`
   (`messageBudget.set(1)`, PH:963).
2. If `!isActive` → `checkMidBlockAndShutdown(cur, true)` (delayed shutdown), request is discarded.
3. Else `processNextRequestUnparsed` (416-441) → a `PublisherRequestResult` object → `.handle()`. Any `RuntimeException` →
   `endStreamWithCode(ERROR, immediate=true, 0)` (251-256).

### 3.1 `block_items` (PH:530-614)

* Empty item list → `EndOfStream(INVALID_REQUEST)` (422-423).
* First item is a header: parse (`ParseException` → `INVALID_REQUEST`; null bytes → `ERROR`). If mid-block on a *different* number →
  `LSPM.blockIsEnding(old)` + `resetState()`. Then `currentStreamingBlockNumber = header.number()`.
* First item not a header and no current block → silently dropped (expected after SKIP / BEHIND, 575-585).
* `action = LSPM.getActionForBlock(blockNumber, blockAction.get(), handlerId)` (594-596), evaluated for **every** batch.

LSPM decision table (`getActionForBlock`, LSPM:286-303; `getActionForHeader`, LSPM:1099-1130), with `P = lastPersistedBlockNumber`,
`U = nextUnstreamedBlockNumber`:

| previousAction | condition | action |
|---|---|---|
| any | handler not in `handlers` map | END_ERROR |
| null (new header) | `N ∈ blocksToResend` and this thread wins the `remove` | ACCEPT (`activeResendBlocks.put(N, P)`) ; loser → SKIP |
| null | `N <= P` and `P - N <= duplicateBlockSkipWindow` (5) | SKIP_AND_ACK |
| null | `N <= P` otherwise | END_DUPLICATE |
| null | `P < N < U` | SKIP (except the pre-`earliestManagedBlock` restart edge case, LSPM:1203-1217) |
| null | `N == U` and CAS `U: N -> N+1` wins | ACCEPT ; CAS loser → SKIP or SEND_BEHIND |
| null | `N > U` | SEND_BEHIND |
| ACCEPT | `queueByBlockMap.containsKey(N)` | ACCEPT, else SKIP |
| anything else | — | END_ERROR |

So: **the first header for block `U` wins the block, with no content check, and `U` advances on every accepted header** — there is no
bound on how far ahead of persistence publishers may run and no bound on `queueByBlockMap`.

* ACCEPT (PH:808-833): on a header, new `ConcurrentLinkedDeque`, `LSPM.registerQueueForBlock` (clears any collected proof / end marker,
  `queueByBlockMap.put`, `activeStreamHandlerByBlock.put`, LSPM:306-319). `currentBlockBytes += measureRecord(itemSet)`; over the ceiling →
  `publisher_disconnected_oversize`++ and `EndOfStream(INVALID_REQUEST)`; else `queue.offer`, `signalDataReady()`.

### 3.2 `end_of_block` (PH:648-692)

* No current block (`<= -1`) → ignored (this is what happens after SKIP/BEHIND/RESEND resets).
* Else: latency counter, `unacknowledgedStreamedBlocks.add(N)`, `LSPM.endOfBlock(N)` (LSPM:327-351: mark `endBlocksReceived` if the queue
  is still mapped, remove from `activeResendBlocks` and `activeStreamHandlerByBlock`, run `checkForStalledHandlers(N)`, return
  `RESEND(lowest blocksToResend)` if any else `ACCEPT(N)`), then `LSPM.closeBlock` (restarts the forwarder if dead, LSPM:373-378).
* ACCEPT(N) → `resetState`; RESEND(R) → `ResendBlock(R)` + `resetState`; anything else → `EndOfStream(ERROR)`.

### 3.3 `end_stream` (PH:617-645, 703-753, 922-942)

| Code from publisher | Valid when | Handler behaviour |
|---|---|---|
| ERROR | always | log INFO; if mid-block `blockIsEnding`; shutdown immediately, no response |
| RESET / TIMEOUT / UNKNOWN | `earliest >= 0 && latest >= earliest` | same (log level differs) |
| TOO_FAR_BEHIND | same | additionally `LSPM.notifyTooFarBehind(latest)` iff `latest > lastPersisted` → `NewestBlockKnownToNetworkNotification` (backfill trigger) |
| any non-ERROR with invalid numbers | — | INFO log, shutdown, **no backfill notification** (todo 2536) |

CN fills `earliest = bufferService.getEarliestAvailableBlockNumber()`, `latest = bufferService.getHighestAckedBlockNumber()`
(CN:BlockNodePublisherConnection.java:474-481) — i.e. "latest" is the highest *acked* block, not the latest block the CN holds, which
is what the proto says (`block_stream_publish_service.proto` EndStream.latest_block_number).

### 3.4 `acknowledge_only` (PH:484-523)

Marks the handler PASSIVE (gauge only); cancels any in-progress block (`blockIsEnding`); if `request.blockNumber <= lastPersisted`
responds immediately with `BlockAcknowledgement(lastPersisted, rootHash-if-cached)`, otherwise nothing. A passive handler stays in
`handlers` and receives every subsequent broadcast ack.

## 4. Responses and what the CN does with them

| BN response (where built) | Fields | CN reaction (BNSC) |
|---|---|---|
| `BlockAcknowledgement` (PH:312-335) from `handlePersisted` broadcast, SKIP_AND_ACK, AcknowledgeOnly | `block_number` = LSPM ack watermark; `block_root_hash` = hash only when the ack is for exactly the notified block, else empty (LSPM:624-626, 280-283) | `acknowledgeBlocks(n, true)`: records a *cumulative* ack watermark for this BN in the buffer, may jump `streamingBlockNumber` to `n+1`; evaluates high-latency (30s x 5). **`block_root_hash` is never read** anywhere in the CN streaming package (BNSC:204-234, 278-320). |
| `SkipBlock(N)` | N | if `N == streamingBlockNumber` → CAS to `N+1`, else ignored (BNSC:383-401) |
| `ResendBlock(R)` | R = lowest entry of `blocksToResend` | if block R still in buffer → `streamingBlockNumber = R`; else close with `EndStream(TOO_FAR_BEHIND)` if `R < earliest` or `ERROR` (BNSC:410-433) |
| `BehindPublisher(P)` | `lastPersisted` (not `U-1`) | ignore window 5s / limit 3 per 30s; else `streamingBlockNumber = P+1` if buffered, else close TOO_FAR_BEHIND/ERROR (BNSC:442-494) |
| `EndOfStream(code, block_number=lastPersisted, proximate_block_number)` (PH:761-772) | | **always** first `acknowledgeBlocks(lastPersisted, false)` (BNSC:341); then >5 EoS in 30s → close w/ cooldown; `TIMEOUT, DUPLICATE_BLOCK, BAD_BLOCK_PROOF, INVALID_REQUEST` → "transient", close, **no cooldown**; everything else (`ERROR, PERSISTENCE_FAILED, SUCCESS, BEHIND...`) → close with cooldown (BNSC:327-377) |

EndOfStream codes actually emitted by BN code: `ERROR` (handler exception, END_ERROR, BN-fault verification failures → all handlers),
`INVALID_REQUEST` (empty set, unparseable header, oversize block), `DUPLICATE_BLOCK`, `TIMEOUT` (stall detection, LSPM:885),
`BAD_BLOCK_PROOF` (verification, supplier only), `PERSISTENCE_FAILED` (all handlers, LSPM:650), `SUCCESS` (plugin stop, LSPM:405).

`sendResponse` (PH:778-805) calls `replies.onNext` synchronously and maps any exception to `false` (+`publisher_block_send_response_failed`).
`replies.onNext` → PBJ `SendToClientSubscriber.onNext` → Helidon `Http2ConnectionWriter.writeData` (per-connection `ReentrantLock`,
then a blocking socket write; blocks up to `server.http2.flowControlTimeout` = 10 s when the HTTP/2 send window is exhausted; a full TCP
send buffer blocks without any timeout).

## 5. Verification and persistence failure reporting (LSPM → PH)

`LSPM.handleVerification` only reacts to **failed** notifications with `source == PUBLISHER` and `P < N < U` (LSPM:478-491):

| FailureType | resend scheduled | streams ended | code |
|---|---|---|---|
| BAD_BLOCK_PROOF | yes | only the handler with `N ∈ unacknowledgedStreamedBlocks` (`handleFailedVerification`, PH:345-360) | BAD_BLOCK_PROOF, **non-immediate**: EoS is sent, `isActive=false`, handler stays registered until the next inbound message / client close |
| UNABLE_TO_PARSE, MISSING_MANDATORY_FIELD/ITEM, UNSUPPORTED_STREAM_FORMAT, CANCELLED | yes | none | publisher learns only through a later `ResendBlock` |
| MISSING_VERIFICATION_DATA, UNKNOWN_ERROR, UNRECOGNIZED_PROOF_TYPE, UNSUPPORTED_HAPI_VERSION, UNSUPPORTED_ITEM_TYPE | no | **all** (`endAllHandlersAndClearTracking`) | ERROR |
| CANCELLED_INCOMPLETE | no | none | — |

`LSPM.handlePersisted` (LSPM:586-656):
* success and `N > P`: prune stale resends, `ack = correctForResendAndStreaming(N)` (clamped below the lowest of
  `queueByBlockMap.firstKey()`, `activeResendBlocks.firstKey()`, `blocksToResend.first()`), `clearObsoleteQueueItems(ack)`,
  and if `ack > P`: `lastPersisted = ack` then `handlers.values().parallelStream().forEach(h -> h.sendAcknowledgement(ack, hash))`
  **on the messaging notification thread, joined before returning**. A failed ack write shuts that handler down immediately from the
  messaging thread (PH:329-333).
* failure with `source == PUBLISHER`: `endAllHandlersAndClearTracking(N, PERSISTENCE_FAILED)` — every publisher gets
  `EndOfStream(PERSISTENCE_FAILED)`, all tracking maps cleared, `U = N`.
* Note `P` is initialised from `storedBlocks.getLast().rangeEnd()` (LSPM:910-915) and advances for any persisted `N > P` regardless of
  source (backfill included), so `P` is "highest known", not "highest contiguous".

## 6. Lifecycle, shutdown and cleanup

```mermaid
sequenceDiagram
    participant T as some thread (onNext / messaging / other handler / conn thread)
    participant PH as PublisherHandler
    participant M as LSPM
    participant S as scheduledExecutor
    T->>PH: endStreamWithCode(code, immediate, proximate)
    PH->>PH: sendEndOfStream(code)  (replies.onNext, blocking)
    alt immediate == true
        PH->>PH: checkMidBlockAndShutdown(cur, delay=true)
        PH->>M: blockIsEnding(cur) if mid-block (may scheduleResend)
        PH->>PH: shutdownActive=true, messageBudget=MIN_VALUE
        PH->>S: schedule(shutdown, 10 ms)   (SHUTDOWN_DELAY_TIME, PH:96)
        PH->>PH: resetState()
        S->>PH: shutdown(): closeMode, M.removeHandler, replies.onComplete (trailers), messageBudget=1, replies.closeConnection (socket close)
    else immediate == false (BAD_BLOCK_PROOF, plugin stop)
        PH->>PH: isActive=false; real shutdown happens on the next onNext / clientEndStreamReceived / onComplete / failed write
    end
```

Entry points into shutdown: `onError` (PBJ parse/size errors → EoS(ERROR)), `onComplete` (client RST_STREAM, delivered on the Helidon
**connection** thread), `clientEndStreamReceived` (END_STREAM flag, stream thread), failed response write (any thread), `EndStream`
request, error results, stall detection from another handler's thread (`LSPM.endStalledBlock` → `endStreamWithCode(TIMEOUT, true)`),
`LSPM.shutdown()`.

`LSPM.removeHandler` (LSPM:265-277): remove from `handlers`/`handlerFlowState`; if now empty arm the
`publisherUnavailabilityTimeout` (300 s) → `PUBLISHER_UNAVAILABILITY_TIMEOUT` status update; publish `PUBLISHER_DISCONNECTED`.

What is **not** there:
* no per-handler idle timer, no mid-block wall-clock timer, no keep-alive. A silent handler is only removed when (a) a response write
  fails, (b) the client sends END_STREAM/RST_STREAM, (c) stall detection fires (requires *another* handler to complete block `> N +
  MaxFutureBlocksBeforeStalled(3)`, or a persisted notification for `N` itself / a later block, LSPM:836-864), or (d) Helidon's idle
  connection reaper (`server.idleConnectionTimeoutMinutes` = 120).
* an abrupt TCP loss without END_STREAM/RST_STREAM produces no callback into the handler (PBJ handler only reacts to `data()` and
  `rstStream()`), which is why the code calls a failed write "the standard way to end a stream" (PH:787-797).

## 7. Threading model

| Thread | Calls into PH | Notes |
|---|---|---|
| Helidon per-stream virtual thread | `onNext`, `clientEndStreamReceived`, `onError` | parks inside `onNext` under flow control; while parked nothing queued behind (incl. `EndStream`, END_STREAM flag) is seen. Inbound frames back up in a 32-frame queue, HTTP/2 WINDOW_UPDATEs stop, the CN's `sendRequest` blocks. |
| Helidon connection thread | `onComplete` (via `rstStream`) | concurrent with the stream thread |
| Messaging notification thread + ForkJoin common pool (`parallelStream`) | `sendAcknowledgement`, `handleFailedVerification`, `endStreamWithCode` (END_ALL / PERSISTENCE_FAILED) | blocking socket writes |
| Other handlers' stream threads | `endStreamWithCode(TIMEOUT)` through `LSPM.checkForStalledHandlers` (called from `endOfBlock`) | cross-handler `resetState()` |
| LSPM scheduled executor (2..12 virtual-thread workers, LSPM:215-224) | `shutdown()` after 10 ms; `get/set/clearMessageBudget` from the refresh task every `flowControlRefreshIntervalNanos` (10 ms) | |
| `MessagingForwarderTask` (single virtual thread) | none directly; drains the deque the handler registered | holds back the last `BlockProof` item until `EndOfBlock` was recorded (LSPM:1527-1604) |

Shared-state hazards: `resetState()` (PH:950-955) is called from foreign threads while the owning stream thread may be between
`currentBlockQueue.set` and `currentBlockQueue.get().offer` (PH:813/826 → NPE, caught at 251, becomes a second `EndOfStream(ERROR)`);
`shutdownActive` is check-then-set (double `shutdown()` possible: two `removeHandler`, two `PUBLISHER_DISCONNECTED`, two `onComplete`).
`replies.onNext` is serialised only by Helidon's per-connection writer lock.

## 8. Flow control (handler side + LSPM refresh task, LSPM:1394-1484)

Every `flowControlRefreshIntervalNanos` (10 ms):
1. Every `penaltyResetIntervalSeconds` (3600) zero all penalty counts.
2. Snapshot budgets; `totalConsumed = Σ min(perHandlerBudget, max(0, perHandlerBudget - budget))`. A handler at `0`, `-1` or
   `MIN_VALUE` therefore counts as a full `perHandlerBudget` consumed.
3. If `totalConsumed >= totalMessageBudgetPerInterval` (1000): set every positive budget to 0, **return without refilling anything**.
4. Else per handler: budget `<= 0` and not penalised → streak++; streak `>= consecutiveFullBudgetIntervalsForPenalty` (15) →
   penalty of `penaltyDurationSeconds(30) x penaltyCount` seconds (budget `-1`); otherwise CAS budget back to `perHandlerMessageBudget` (100).

Consequences: sustained per-handler limit = 10 000 msgs/s; aggregate limit = 100 000 msgs/s; a penalised or paused handler keeps
whatever ACCEPT it holds. Step 3 has no way out when `handlers x perHandlerBudget >= totalMessageBudgetPerInterval`, i.e. with the
defaults whenever >= 10 handlers are connected (see finding 1).

## 9. Config knobs that govern this area

`producer.*` (`PublisherConfig.java:47-60`):

| Property | Default | Bounds | Used for |
|---|---|---|---|
| `batchForwardLimit` | Long.MAX_VALUE | >= 100 000 | forwarder task recycling |
| `publisherUnavailabilityTimeout` | 300 s | >= 0 | status update when no handlers |
| `MaxFutureBlocksBeforeStalled` (env `PRODUCER__MAX_FUTURE_BLOCKS_BEFORE_STALLED`) | 3 | 3..50 | progress-based stall detection |
| `staleResendPruneBuffer` | 100 | 0..200 | prune `blocksToResend` / `persistedAheadOfAck` |
| `perHandlerMessageBudget` | 100 | 10..100 000 | flow control |
| `totalMessageBudgetPerInterval` | 1000 | >= 10 | flow control |
| `flowControlRefreshIntervalNanos` | 10 000 000 | 0.1..100 ms | flow control + onNext park quantum |
| `consecutiveFullBudgetIntervalsForPenalty` | 15 | >= 10 | penalty |
| `penaltyDurationSeconds` | 30 | 2..600 | penalty (multiplied by penalty count) |
| `penaltyResetIntervalSeconds` | 3600 | 600..86400 | penalty |
| `duplicateBlockSkipWindow` | 5 | 1..10 | SKIP_AND_ACK vs END_DUPLICATE |
| `port` | null (share `server.port` 40840) | | dedicated publisher port |

Others: `server.maxMessageSizeBytes` 131 072 000 (PBJ max message **and** per-block cumulative ceiling; PBJ allocates `new byte[length]`
as soon as the 5-byte gRPC prefix is read); `server.http2.flowControlTimeout` 10 000 ms; `server.http2.initialWindowSize` 8 388 608;
`server.http2.maxFrameSize` 8 388 608; `server.http2.maxConcurrentStreams` 100; `server.maxTcpConnections` 1000;
`server.idleConnectionTimeoutMinutes` 120; hard-coded `SHUTDOWN_DELAY_TIME` 10 ms (PH:96), `DATA_READY_WAIT_MICROSECONDS` 5000 (LSPM:78).

CN counterparts that interact (`BlockNodeConnectionConfig`): op timeout `2000 ms + 250 µs/KB`, max 30 s, 3 timeouts / 60 s → close;
on a single timeout the CN restarts the **same block from its header on the same stream** (BNSC:1071-1077, 1155-1168);
`maxEndOfStreamsAllowed` 5 / 30 s; `maxBehindPublishersAllowed` 3 / 30 s, ignore 5 s; `highLatencyThreshold` 30 s x 5 events;
`maxRequestDelay` 100 ms; `blockStream.blockPeriod` 2 s; `blockStream.buffer.maxBlocks` 150, `minAcksRequiredPerBlock` 1.

## 10. Memory held per in-flight block

* One `ConcurrentLinkedDeque<BlockItemSetUnparsed>` per accepted block; each element pins the whole gRPC message `byte[]`
  (PBJ wraps `entityBytes`). The forwarder `poll()`s batches of the block it is currently forwarding, so only the *lowest* in-flight
  block drains; every block ahead of it is buffered whole until its turn.
* Per-block ceiling = `maxTotalBlockBytes` (125 MB) counted on accepted bytes; no ceiling on the number of buffered blocks
  (`queueByBlockMap` grows with every accepted header), no global byte budget.
* Dropped paths hold nothing: SKIP/BEHIND/unknown-block batches are discarded after parsing the envelope.
* `unacknowledgedStreamedBlocks`: one `Long` per completed-but-unacked block.

## 11. Metrics (all un-labelled, shared by all handlers; PH:1261-1364)

`publisher_block_items_received`, `publisher_blocks_ack_sent`, `publisher_stream_sets_dropped`, `publisher_stream_errors` (END_ERROR
paths only), `publisher_blocks_skips_sent`, `publisher_blocks_resend_sent`, `publisher_block_endofstream_sent` (no code label),
`publisher_block_node_behind_sent`, `publisher_block_send_response_failed`, `publisher_block_endstream_received` (no code label),
`publisher_receive_latency_ns` (a *counter* of summed header→EndOfBlock nanoseconds), `publisher_flow_control_individual_pauses`,
`publisher_disconnected_oversize`, gauges `publisher_active_handlers` / `publisher_passive_handlers`. Manager side:
`publisher_open_connections`, `publisher_stall_timeouts_sent`, `publisher_flow_control_aggregate_pauses`,
`publisher_flow_control_penalties_applied`, `publisher_latest_block_number_acknowledged`, lowest/highest inbound.
Missing: per-publisher labels, EndOfStream-by-code, time spent parked, mid-block abandons, in-memory queued bytes/blocks, ack write latency.

## 12. Invariants the code relies on (and whether they are enforced)

| Invariant | Enforced? |
|---|---|
| A publisher sends header → items → proof (last item of a batch) → `EndOfBlock(N)` | No. Only the header number is read. `EndOfBlock` without a proof, or with a different number, is accepted (PH:661-672). |
| Only one handler streams a given block | Yes via CAS on `nextUnstreamedBlockNumber` / `blocksToResend.remove`. |
| A handler that holds ACCEPT keeps making progress | Only by progress-relative stall detection; not while parked by flow control. |
| `ack N` means all blocks `<= N` are verified and persisted (CN treats it as cumulative) | Not strictly: `P` is the last stored range end at start-up and follows any persisted block above it. |
| The refresh task always eventually refills budgets | No — see aggregate latch. |
| `replies.onNext` returns promptly | No timeout on a blocked socket write. |
| The peer processes `EndOfStream` within 10 ms before the socket is closed | Assumed by `SHUTDOWN_DELAY_TIME`; close happens with unread inbound data on a WAN link. |

## 13. Failure-path cheat sheet

| Event | What happens |
|---|---|
| CN closes cleanly mid-block (END_STREAM) | `clientEndStreamReceived` → `blockIsEnding(N)` → resend scheduled if `P < N < U` → next handler to finish a block gets `ResendBlock(N)` |
| CN vanishes mid-block (no FIN/RST, or FIN while handler never writes) | nothing until stall detection (another publisher completes `N+4`) or a write fails; with a single publisher: until Helidon idle reaper (120 min) |
| CN send timeout (2 s) while BN is slow/parked | CN re-sends the block from its header on the same stream; BN swaps in a fresh queue for the same block number, the forwarder re-emits the header (verification supersedes the session); 3 timeouts/60 s → CN closes with `EndStream(ERROR)` |
| Block fails verification with BAD_BLOCK_PROOF | supplier gets EoS(BAD_BLOCK_PROOF) (CN: transient, immediate reconnect); block put in `blocksToResend` |
| Block fails with a "BN fault" type, or persistence fails | every publisher gets EoS(ERROR / PERSISTENCE_FAILED) (CN: cooldown), all tracking cleared |
| Ack write fails | that handler is shut down from the messaging thread; `blockIsEnding` if mid-block |
| Handler exception | EoS(ERROR), delayed shutdown |
| Oversize block (> `server.maxMessageSizeBytes` cumulative) | EoS(INVALID_REQUEST) (CN: transient → reconnect and resend the same block) |
| Flow-control budget exhausted | handler thread parks in `onNext` in 10 ms steps until refilled |
| Plugin stop | each handler: EoS(SUCCESS) then immediate shutdown |
