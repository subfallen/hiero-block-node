## The protocol from the inside out, part 3: block node internals

This part follows one published block through the block node (BN) at HEAD 232ca055: socket, HTTP/2 stream,
`PublisherHandler`, `LiveStreamPublisherManager`, messaging rings, verification, persistence, acknowledgement,
and then the recovery paths (resend, backfill, bucket download) and process start/stop. Everything is from
production code (`src/main`) read for this section unless marked otherwise.

Citation aliases (all under `BN:block-node/`; a citation `BN:PH:233` means line 233 of the aliased file):

| Alias | File |
|---|---|
| `PH` | `stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java` |
| `LSPM` | `stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java` |
| `SPP` | `stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/StreamPublisherPlugin.java` |
| `PCFG` | `stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherConfig.java` |
| `APP` | `app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java` |
| `SB` | `app/src/main/java/org/hiero/block/node/app/ServiceBuilderImpl.java` |
| `TPM` | `app/src/main/java/org/hiero/block/node/app/DefaultThreadPoolManager.java` |
| `SCFG` / `H2CFG` | `app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java` / `WebServerHttp2Config.java` |
| `MSG` / `MCFG` | `facility-messaging/src/main/java/org/hiero/block/node/messaging/BlockMessagingFacilityImpl.java` / `MessagingConfig.java` |
| `VSP` | `block-verification/src/main/java/org/hiero/block/node/block/verification/VerificationServicePlugin.java` |
| `VER/` | `block-verification/src/main/java/org/hiero/block/node/block/verification/` (sub-paths given) |
| `REC` | `blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileRecentPlugin.java` |
| `HIS` | `blocks-file-historic/src/main/java/org/hiero/block/node/blocks/files/historic/BlockFileHistoricPlugin.java` |
| `ASF` | `facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java` |
| `BFP` / `BFR` / `BFA` | `backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java` / `BackfillRunner.java` / `BackfillPersistenceAwaiter.java` |
| `SSP` | `server-status/src/main/java/org/hiero/block/node/server/status/ServerStatusServicePlugin.java` |
| `HEALTH` | `health/src/main/java/org/hiero/block/node/health/HealthServicePlugin.java` |

**Library caveat.** The BN builds against Helidon 4.5.6 and PBJ 0.16.4. Statements tagged **[lib]** come from
library sources, not BN code: Helidon 4.3.4 (`helidon-webserver-http2`, the only version in the local Gradle
cache) and PBJ files that an earlier auditor extracted as 0.16.4 (`PbjProtocolHandler`, `GrpcDeframer`).
Helidon statements must be re-checked against 4.5.6 before being relied on.

Symbols used throughout: `P` = `lastPersistedBlockNumber` (which is really the **ack watermark**, LSPM:148,
627), `U` = `nextUnstreamedBlockNumber` (lowest block number no handler has been granted, LSPM:147),
`EMB` = `block.node.earliestManagedBlock` (default 0).

---

### 1. Layer map and thread inventory

```
CN ──TCP/h2c──► accept thread ─► connection vthread ─► stream vthread ─► PublisherHandler.onNext
                 (platform)        (frame reader)        (PBJ deframe)        │ getActionForBlock / registerQueueForBlock / endOfBlock
                                                                              ▼
                                                              LiveStreamPublisherManager.queueByBlockMap  (one deque per accepted block)
                                                                              │ MessagingForwarderTask (1 vthread, lowest in-flight block only)
                                                                              ▼
                                                              block-item ring (512, SINGLE producer) ──► live subscribers (non-gating, unverified)
                                                                              │ MessageHandler:VerificationServicePlugin (gating, O(1) per batch)
                                                                              ▼
                                                              verification session vthread: hash ─► verify proofs ─► wait for order ─► result
                                                                              │ sendBlockVerification = messageForwarder.submit (unbounded queue)
                                                                              ▼
                                                              notification ring (32, SINGLE producer = messageForwarder thread)
                                                  ┌───────────────────────────┼─────────────────────────────┐
                                     MessageHandler:BlocksFilesRecent   Blocks Files Historic        MessageHandler:LiveStreamPublisherManager
                                     write <N>.blk.zstd, then           write staging copy            handleVerification (failures only)
                                     sendBlockPersisted ───────────────────────────────────────────►  handlePersisted ─► ack fan-out (parallelStream)
                                                                                                              │ replies.onNext (blocking socket write)
                                                                                                              ▼
                                                                                                             CN
```

| Thread | Kind | Created at | Runs |
|---|---|---|---|
| listener accept thread, 1 per port **[lib]** | platform | Helidon | `accept()` after acquiring the `maxTcpConnections` semaphore |
| connection thread, 1 per TCP connection **[lib]** | virtual | Helidon | HTTP/2 frame read loop; `PH.onComplete` on RST_STREAM (PBJ `rstStream`) |
| stream thread, 1 per HTTP/2 stream **[lib]** | virtual | Helidon | PBJ deframing, `PH.onNext`, `PH.clientEndStreamReceived`, `PH.onError` |
| `MessagingForwarderTask` | virtual, single instance | BN:LSPM:1326-1334 via `getVirtualThreadExecutor()` | drains `queueByBlockMap` into `sendBlockItems` |
| LSPM scheduled executor | `ScheduledThreadPoolExecutor(n)` with virtual workers, `n = clamp(cpus/2, 2, 12)` | BN:LSPM:215-224, BN:TPM:105-120 | flow-control refresh every 10 ms, delayed handler shutdown (10 ms), publisher-unavailability timeout |
| `MessageHandler:<name>`, 1 per registered handler per ring | platform daemon | BN:MSG:976-1013 | one Disruptor `BatchEventProcessor` each |
| `messageForwarder` | platform, 1 thread, **unbounded** `LinkedBlockingQueue` | BN:MSG:290, BN:TPM:85-98 | sole producer of the notification ring |
| `VerificationSession` executor | virtual thread per session | BN:VSP:108-110 | hasher, verifier, ordering wait, result handler |
| `ApplicationStateDispatcher` | platform, single, unbounded queue | BN:ASF:176-178 | StoredBlocks/AvailableBlocks notifications, state persistence |
| common ForkJoinPool | shared | JDK | ack fan-out and END_ALL fan-out (`parallelStream`, BN:LSPM:628, 681), plugin `start()` (BN:APP:407) |
| `BackfillPluginRunner`, `BackfillHistoricalExecutor`, `BackfillLiveTailExecutor` | platform, single each | BN:BFP:232-263 | gap scan; one gap at a time per lane |

Virtual threads share the default scheduler (parallelism = available processors, 4 with the base chart's CPU
limit); see bn-server-runtime-9 for the consequences for the 10 ms refresh timer.

---

### 2. Server runtime and HTTP/2 settings

**Assembly.** `BlockNodeApp` builds one Helidon `Http2Config` from `server.http2.*` (BN:APP:218-228) and one
PBJ config with `maxMessageSizeBytes = server.maxMessageSizeBytes` (BN:SB:290-293, 338-341). Every listener gets
`backlog`, `maxTcpConnections`, `idleConnectionPeriod`, `idleConnectionTimeout` from `server.*`
(BN:SB:407-411, 431-435); `SO_RCVBUF` is also set on the listen socket when configured so the TCP window scale
is right at handshake (BN:SB:456-462). `TCP_NODELAY` is on by default (BN:SCFG:48, BN:APP:278).

**Ports.** `StreamPublisherPlugin.init` registers the gRPC service on `producer.port`; `null` (default) means the
shared `server.port` 40840 (BN:SPP:176-178). Each distinct port is a separate listener with its own accept
thread, connection semaphore and idle reaper **[lib]**. With the base chart all services share one listener and
one 1000-connection budget; the LFH override gives the publisher its own port 40984
(BN:charts/block-node-server/values-overrides/lfh-values.yaml:66). There is no TLS and no authentication in
process (x-security-1).

**Service wiring.** The plugin is `ThrottleExempt` (BN:SPP:47-51): no rate or concurrency admission. `open()`
builds a bidi pipeline whose request mapper is `standardParse(PublishStreamRequestUnparsed.PROTOBUF, bytes,
maxMessageSize)` and whose method is `publisherManager.addHandler(replies, handlerMetrics, correlationId)`
(BN:SPP:145-167, 210-213). Block items stay as unparsed `Bytes`; only the header of the first item of a batch is
ever parsed by the handler. The `hiero-correlation-id` request header is truncated to 64 characters and used
only in logs (BN:SPP:155-156, 222-236).

**Inbound path per message [lib].**

1. Connection thread reads a frame (up to `maxFrameSize` 8 MiB, fully into heap), debits the stream window and
   puts it on the stream's `ArrayBlockingQueue(32)`; `put` blocks when the queue is full.
2. Stream thread takes the frame, credits the window (with `maxFrameSize * 4 > initialWindowSize` Helidon 4.3.4
   selects the per-frame WINDOW_UPDATE strategy, see bn-server-runtime-13), and hands the bytes to PBJ.
3. PBJ `GrpcDeframer` reads the 5-byte prefix, rejects `length > maxMessageSizeBytes` with `INVALID_ARGUMENT`,
   and allocates `new byte[length]` when the **first payload byte** arrives (0.16.4 `GrpcDeframer.java:180-203`;
   in 0.14.0 the allocation followed the prefix directly). When the message is complete it is decompressed if
   flagged and `pipeline.onNext` is called synchronously on the stream thread.
4. On the DATA frame carrying END_STREAM PBJ calls `pipeline.clientEndStreamReceived()`; on RST_STREAM it calls
   `pipeline.onComplete()` (0.16.4 `PbjProtocolHandler.java:343-349, 376-387`); a deframing/parse exception calls
   `outgoing.fail(e)` then `pipeline.onError(e)` (`:389-394`).

**Back-pressure chain.** A stream thread that parks inside `PH.onNext` (flow control, section 3.2) stops taking
frames; after 32 queued frames the connection thread blocks in `put`. From then on that TCP connection processes
nothing: no PING ack, no RST_STREAM, no inbound WINDOW_UPDATE. The CN sees no protocol message, only closed
windows.

**Outbound path.** Every response is `replies.onNext(response)` (BN:PH:778-805) called on whatever thread decided
to respond: the stream thread (Skip/Resend/Behind/EndOfStream), the publisher manager's notification thread or a
ForkJoin worker (acks, END_ALL), another handler's stream thread (stall `TIMEOUT`). The write is serialised by
Helidon's per-connection writer lock and blocks; with the peer's HTTP/2 window at zero it waits up to
`server.http2.flowControlTimeout` (10 000 ms) and then fails the connection **[lib]**. There is no BN-side write
deadline other than that (bn-publisher-handler-3).

**Connection liveness [lib 4.3.4].**

- Helidon sets `SO_KEEPALIVE` but the server never originates HTTP/2 PING. A peer that vanishes without FIN/RST
  is noticed only by OS keepalive or by a failed BN write.
- Idle reaper: every `idleConnectionPeriodMinutes` (5) each connection whose `idleTime()` exceeds
  `idleConnectionTimeoutMinutes` (120) gets `close(false)`. `idleTime` is measured from the last frame on a
  non-zero stream, so PINGs do not reset it. `close(false)` sets `canRun = false` and interrupts the reader only
  when the connection has no streams (`Http2Connection.java:287-318`); with an open publish stream the read loop
  exits after the next frame it reads (for a CN: the next PING) and writes GOAWAY "Idle timeout"
  (`:339-359`). So a publish stream that carries no block frames for 120-125 minutes is closed by the BN
  (gap-x-quiescence-idle-windows-2). One auditor map stated the opposite ("never reaped while a stream is
  open"); the 4.3.4 source does not support that.
- When the connection thread exits (abrupt close, reaper) nothing notifies the open stream's PBJ pipeline: the
  `PublisherHandler` stays in `handlers`, and if it holds ACCEPT it stays the block's owner, until a BN write to
  it fails (BN:PH:787-797, 329-333) or stall detection removes it (bn-server-runtime-6).

---

### 3. PublisherHandler

One instance per publish stream, created in `LSPM.addHandler` (BN:LSPM:227-248): `awaitReset()`, allocate id,
construct, cancel the publisher-unavailability timer, `handlers.put`, `handlerFlowState.put`, publish
`PUBLISHER_CONNECTED`. No cap on handler count.

#### 3.1 State

| Field (BN:PH line) | Meaning | Writers |
|---|---|---|
| `currentStreamingBlockNumber` (112) | block of the last header seen, `-1` = none | stream thread; `resetState()` from any thread |
| `currentBlockQueue` (114) | the `ConcurrentLinkedDeque` registered with the manager; non-null only after ACCEPT of a header | same |
| `blockAction` (143) | last action the manager returned for the current block; passed back as `previousAction` | same |
| `currentBlockBytes` (135) | cumulative `measureRecord` bytes accepted for the block | stream thread, `resetState()` |
| `unacknowledgedStreamedBlocks` (116) | blocks this handler ended with `EndOfBlock` and not yet acked; used only to find the supplier for `BAD_BLOCK_PROOF` | stream thread (add, 671), ack path (clear, 308), verification path (remove, 352) |
| `isActive` (118) | `false` = EndOfStream was sent with `immediate=false`; shut down on next `onNext` | any |
| `shutdownActive` (119) | shutdown started; plain get-then-set (391/397) | any |
| `messageBudget` (124) | `>0` run, `0` parked, `-1` penalty, `Long.MIN_VALUE` delayed shutdown pending | stream thread (decrement), refresh task, shutdown |
| `handlerMode` (150) | ACTIVE/PASSIVE/CLOSED, gauges only | stream thread, shutdown |
| `maxTotalBlockBytes` (129, 185) | `= server.maxMessageSizeBytes` (131 072 000), reused as the **per-block cumulative** ceiling | ctor |

"Mid-block" means `currentStreamingBlockNumber > -1 && currentBlockQueue != null` (BN:PH:1013-1019), i.e. only a
block this handler won.

#### 3.2 `onNext` gate (BN:PH:227-261)

1. `while (messageBudget <= 0) parkNanos(flowControlRefreshIntervalNanos)` (10 ms). No interrupt check, no
   deadline. Released only by the refresh task or by `shutdown()` setting the budget to 1 (BN:PH:963).
2. `decrementAndGet`.
3. If `!isActive`: `checkMidBlockAndShutdown(current, delay=true)`; the request is discarded.
4. Else `processNextRequestUnparsed(request).handle()`; any `RuntimeException` becomes
   `endStreamWithCode(ERROR, immediate=true, 0)`.

Dispatch by oneof (BN:PH:416-441): `block_items`, `end_stream`, `end_of_block`, `acknowledge_only`; an empty oneof
is `EndOfStream(ERROR)`.

#### 3.3 State machine

```mermaid
stateDiagram-v2
    [*] --> Idle: addHandler (budget = 100)

    Idle --> Idle: items without header -> drop, stream_sets_dropped++ (PH 575-585)
    Idle --> Idle: EndOfBlock -> INFO log, ignored (PH 652-659)
    Idle --> Idle: AcknowledgeOnly(n) -> Ack(P) iff n and P are known and n is at most P (PH 484-523)
    Idle --> Streaming: header N, ACCEPT -> new deque, registerQueueForBlock (PH 808-815)
    Idle --> Idle: header N, SKIP -> SkipBlock(N), resetState (PH 1093-1106)
    Idle --> Idle: header N, SKIP_AND_ACK -> SkipBlock(N) then Ack(P) (PH 1125-1133)
    Idle --> Idle: header N, SEND_BEHIND -> BehindPublisher(P), resetState, notifyBehindPublisher(P+1, N) (PH 1188-1203)
    Idle --> Closing: header N, END_DUPLICATE -> EndOfStream(DUPLICATE_BLOCK) (PH 890-900)
    Idle --> Closing: END_ERROR -> EndOfStream(ERROR) (PH 608-612)
    Idle --> Closing: empty item set / unparseable header -> EndOfStream(INVALID_REQUEST) (PH 422-423, 546-551)

    Streaming --> Streaming: items, manager still maps queue -> offer, signalDataReady (PH 826-830)
    Streaming --> Streaming: header N again -> new deque replaces the mapped one, bytes reset (PH 558, 810-815)
    Streaming --> Idle: items, queue no longer mapped -> SKIP -> SkipBlock(N), resetState
    Streaming --> Idle: header M != N -> blockIsEnding(N), resetState, then evaluate M (PH 558-566)
    Streaming --> Idle: AcknowledgeOnly -> blockIsEnding(N), resetState (PH 489-500)
    Streaming --> Idle: EndOfBlock, manager returns ACCEPT(N) -> resetState (PH 676-683)
    Streaming --> Idle: EndOfBlock, manager returns RESEND(R) -> ResendBlock(R), resetState (PH 685, 854-869)
    Streaming --> Closing: cumulative bytes > maxTotalBlockBytes -> EndOfStream(INVALID_REQUEST) (PH 818-824)
    Streaming --> Closing: EndStream(any code) -> blockIsEnding(N), no reply (PH 922-932)

    Idle --> Closing: EndStream(any code), no reply
    Idle --> Draining: EndOfStream sent with immediate=false (BAD_BLOCK_PROOF, plugin stop) -> isActive=false
    Streaming --> Draining: same
    Draining --> Closing: next onNext / END_STREAM / RST_STREAM / failed write

    Closing --> [*]: budget=MIN_VALUE, then after 10 ms removeHandler, replies.onComplete, budget=1, replies.closeConnection (PH 390-413, 959-969)
```

`Closing` is entered with a 10 ms delay (`SHUTDOWN_DELAY_TIME`, BN:PH:96) whenever the handler itself sent an
EndOfStream with `immediate=true`; the paths that send nothing (`EndStream` from the CN, END_STREAM/RST_STREAM,
failed write) call `shutdown()` synchronously (BN:PH:405-408). `replies.closeConnection()` closes the server
socket directly **[lib 0.16.4 `PbjProtocolHandler.java:741-743`]**, so the EndOfStream has 10 ms to leave before a
hard close (bn-publisher-handler-9). The shutdown path's races are in bn-publisher-handler-7.

#### 3.4 `block_items` (BN:PH:530-614)

1. Empty list -> `INVALID_REQUEST`.
2. First item is a header: parse it (`ParseException` -> `INVALID_REQUEST`; null bytes -> `ERROR`). If mid-block
   on a different number: `blockIsEnding(old)` + `resetState()`. Then `currentStreamingBlockNumber =
   header.number()`. A repeated header for the **same** number skips the reset, so `blockAction` is still
   `ACCEPT` and the manager is asked the mid-block question (bn-publisher-handler-11).
3. First item is not a header and no current block: drop the batch and continue (normal after Skip/Behind).
4. `action = manager.getActionForBlock(N, blockAction.get(), handlerId)` on **every** batch (BN:PH:594-596).
5. ACCEPT (BN:PH:808-833): on a header, new deque + `registerQueueForBlock` (clears any collected proof/end
   marker for N, `queueByBlockMap.put`, `activeStreamHandlerByBlock.put`, BN:LSPM:306-319). Add
   `measureRecord(itemSet)` to `currentBlockBytes`; above the ceiling -> `publisher_disconnected_oversize++` and
   `INVALID_REQUEST`; else `queue.offer` and `signalDataReady()`.

Not validated here: item order, presence of a proof, any header field other than `number`.

#### 3.5 `end_of_block` (BN:PH:648-692)

- No current block: logged at INFO and ignored. This is the normal outcome after Skip/Behind/Resend.
- `EndOfBlock.blockNumber != current`: INFO log only; the **current** number is used (BN:PH:661-672).
- `unacknowledgedStreamedBlocks.add(N)`; `manager.endOfBlock(N)`; `manager.closeBlock(handlerId)`.
- `endOfBlock` (BN:LSPM:327-351): if N's queue is still mapped add N to `endBlocksReceived`, else drop any
  collected proof; remove N from `activeResendBlocks` and `activeStreamHandlerByBlock`;
  `checkForStalledHandlers(N)`; return `RESEND(lowest blocksToResend)` if the set is non-empty, else `ACCEPT(N)`.
- `closeBlock` only makes sure the forwarder task and the refresh task are alive (BN:LSPM:373-378, 1261-1275). It
  does **not** call `signalDataReady()`, so the forwarder notices the end marker on its next 5 ms wake-up
  (section 4.3).
- Result: `ACCEPT(N)` -> `resetState`; `RESEND(R)` -> send `ResendBlock(R)`, `resetState`; anything else ->
  `EndOfStream(ERROR)`.

A `ResendBlock` is therefore only ever delivered as the reply to some handler's `EndOfBlock`; nothing pushes it.
`EndOfBlock` is accepted whether or not a proof was received (bn-publisher-handler-2).

#### 3.6 `end_stream` (BN:PH:617-645, 703-753, 922-942)

| Code from CN | Considered valid when | Behaviour |
|---|---|---|
| `ERROR` | always | log INFO; `blockIsEnding` if mid-block; synchronous shutdown; no reply |
| `RESET`, `TIMEOUT`, `UNKNOWN` | `earliest >= 0 && latest >= earliest` | same (log level differs) |
| `TOO_FAR_BEHIND` | same | additionally, iff `latest > P`: `notifyTooFarBehind(latest)` -> `NewestBlockKnownToNetworkNotification(latest)` (BN:LSPM:381-387), the on-demand backfill trigger |
| any non-`ERROR` with invalid numbers | n/a | INFO log, shutdown, **no backfill trigger** (todo 2536) |

`latest` is taken from the wire with no cross-check (x-security-13); the CN's sentinel values can make the
message "invalid" here (spec-conformance-10, cn-streaming-connection-4).

#### 3.7 `acknowledge_only` (BN:PH:484-523)

Gauge flips to PASSIVE; any in-progress block is cancelled with `blockIsEnding`. If `0 <= request.blockNumber <=
P` the handler replies at once with `BlockAcknowledgement(P, rootHash if cached for P)`; otherwise nothing. The
handler stays in `handlers`, so it receives every broadcast ack and counts toward flow-control totals exactly
like a streaming handler (gap-x-multi-ack-observer-mode-6).

#### 3.8 Responses

| Response | Built at | Fields | Sent when |
|---|---|---|---|
| `BlockAcknowledgement` | BN:PH:312-335 | `block_number` = ack watermark; `block_root_hash` = hash only when the ack equals the block of the triggering notification, else empty (BN:LSPM:624-626, 280-283) | fan-out from `handlePersisted`; after `SKIP_AND_ACK`; `AcknowledgeOnly` |
| `SkipBlock(N)` | BN:PH:1093-1106 | N | header lost the race, or the queue was taken away mid-block |
| `ResendBlock(R)` | BN:PH:854-869 | lowest entry of `blocksToResend` | reply to an `EndOfBlock` |
| `BehindPublisher(P)` | BN:PH:874-887 | **`P`**, not `U - 1` | header `N > U` |
| `EndOfStream(code, block_number = P, proximate_block_number)` | BN:PH:761-772 | | see below |

`EndOfStream` codes actually emitted: `ERROR` (handler exception, END_ERROR, PBJ `onError`, END_ALL verification
failures), `INVALID_REQUEST` (empty set, bad header, oversize block), `DUPLICATE_BLOCK`, `TIMEOUT` (stall rules,
BN:LSPM:885), `BAD_BLOCK_PROOF` (supplier only), `PERSISTENCE_FAILED` (all handlers, BN:LSPM:650), `SUCCESS` (plugin
stop, BN:LSPM:405). A failed ack write shuts the handler down from the acking thread (BN:PH:329-333); a failed
Skip/Resend/Behind write does the same from the stream thread.

#### 3.9 Flow control (BN:LSPM:1394-1484, every `flowControlRefreshIntervalNanos` = 10 ms)

1. Every `penaltyResetIntervalSeconds` (3600) zero all penalty counts.
2. Snapshot budgets; `totalConsumed = sum(min(100, max(0, 100 - budget)))`. A handler at `0`, `-1` or
   `MIN_VALUE` counts as 100 consumed.
3. If `totalConsumed >= totalMessageBudgetPerInterval` (1000): set every positive budget to 0, count an aggregate
   pause, **return without refilling anyone**.
4. Otherwise per handler (skipping `MIN_VALUE`): snapshot `<= 0` and not penalised -> streak++; streak `>=
   consecutiveFullBudgetIntervalsForPenalty` (15) -> penalty of `penaltyDurationSeconds (30) x penaltyCount`
   seconds; then CAS the budget from its snapshot value to `-1` (penalised) or 100.

Budget is counted in `onNext` calls (messages, not bytes): 10 000 msg/s per handler, 100 000 msg/s aggregate at
defaults. Step 2 infers consumption from the remaining budget, so handlers zeroed by step 3 are counted as
having consumed 100 in the next interval; with ten or more handlers step 3 re-fires indefinitely
(bn-publisher-handler-1). A parked or penalised handler keeps any ACCEPT it holds (bn-publisher-handler-6). The
refresh task also restarts a dead forwarder when any queue is non-empty and reschedules itself if its future
died (BN:LSPM:1351-1392).

---

### 4. LiveStreamPublisherManager

Singleton created in `StreamPublisherPlugin.start()` from `applicationStateFacility().storedBlocks()` and
registered as a `BlockNotificationHandler` (gating; thread `MessageHandler:LiveStreamPublisherManager`)
(BN:SPP:182-196). All state is in memory and rebuilt at start. No lock guards the composite state; consistency
rests on CAS on `U`, concurrent collections and call ordering.

#### 4.1 State

| Field | Meaning |
|---|---|
| `nextUnstreamedBlockNumber` (`U`) | "first header wins" is a CAS `N -> N+1` (BN:LSPM:1220-1228); also raised by `ensureNextGreaterThanPersisted` (1133-1144) and **set down** by END_ALL/PERSISTENCE_FAILED (676) |
| `lastPersistedBlockNumber` (`P`) | ack watermark; init from the end of the last stored range (915), then only `handlePersisted` (627) |
| `queueByBlockMap` | block -> deque owned by the ACCEPT winner; unbounded in entries; per-block byte cap only |
| `activeStreamHandlerByBlock` | block -> handler id holding ACCEPT and not yet at `EndOfBlock`; input to stall detection |
| `blockProofs` | block -> proof item held back by the forwarder |
| `endBlocksReceived` | blocks whose owner delivered `EndOfBlock` while the queue was still mapped |
| `blocksToResend` | sorted set of blocks the manager wants again; clamps acks |
| `activeResendBlocks` | block -> value of `P` when the resend was claimed (1107); clamps acks; switches stall rule |
| `persistedAheadOfAck` | ranges persisted (any source) above `P`; suppresses pointless resends (598, 1008) |
| `latestAckedBlock` | (number, rootHash) of the last ack |
| `resetIsActive` | spin gate (park 10 µs) for `addHandler`, `getActionForBlock` and the forwarder during END_ALL |

#### 4.2 Arbitration (`getActionForBlock`, BN:LSPM:286-303)

Handler not in `handlers` -> `END_ERROR`. `previousAction == null` (new header) -> `getActionForHeader`
(BN:LSPM:1099-1130), evaluated in this order:

| # | Condition | Action |
|---|---|---|
| 1 | `N ∈ blocksToResend` | winner of `remove(N)`: `activeResendBlocks.put(N, P)`, **ACCEPT**; loser: SKIP |
| 2 | `N <= P` and `P - N <= duplicateBlockSkipWindow` (5) | SKIP_AND_ACK |
| 3 | `N <= P` otherwise | END_DUPLICATE |
| 4 | `P < N < U` | SKIP, except the one-shot pre-EMB accept: `N < EMB`, nothing forwarded yet, CAS `U: EMB -> N` (BN:LSPM:1203-1217) |
| 5 | `N == U` | CAS `U: N -> N+1`; winner ACCEPT; loser SKIP if `N < U` now, else SEND_BEHIND |
| 6 | `N > U` | SEND_BEHIND |

Before rows 2-6, `ensureNextGreaterThanPersisted(P)` lifts `U` to `P + 1` if needed. `previousAction == ACCEPT`
(mid-block batch): ACCEPT while N's queue is still in `queueByBlockMap`, else SKIP (BN:LSPM:1173-1182). Any other
previous action -> `END_ERROR`.

Consequences:

- Exactly one publisher supplies each block; the others get `SkipBlock(N)` and their bytes are dropped. No
  redundant copy is kept.
- Different blocks can be owned by different publishers at once. `U` advances on every accepted **header**
  with no content check and no bound on `U - P` (x-security-4, x-security-10).
- Each successful CAS on `U` also publishes `nextExpectedBlock` to app state (`-1` if below EMB)
  (BN:LSPM:1153-1170); `serverStatus` reports that value, falling back to the highest value learned from a
  `BehindPublisher` reply, and `-1` when below EMB (BN:SSP:343-348). After a restart it is `-1` until the first
  CAS (gap-bn-optional-plugins-ack-path-8).

#### 4.3 Forwarder (`MessagingForwarderTask`, BN:LSPM:1504-1639)

Single virtual thread, the only caller of `sendBlockItems` (the item ring is `ProducerType.SINGLE`, BN:MSG:258).
Loop:

1. `current = lastForwarded` while its queue is still mapped, else the lowest key of `queueByBlockMap`, else `-1`
   (BN:LSPM:1609-1630). So the forwarder finishes the block it started before looking at a lower one.
2. `awaitReset()`.
3. Queue mapped **and** no proof collected: `poll` batches and `sendBlockItems(batch, current, isStart = first
   item is a header, isEnd = false)`. A batch whose **last item** is a `BlockProof` is split: the preceding items
   are forwarded, the proof goes to `blockProofs`, and draining stops. When the queue is empty,
   `waitForDataReady()` (condition wait, timeout 5 ms, BN:LSPM:78, 1246-1255).
4. Otherwise (proof collected, or no queue): if `endBlocksReceived` contains `current` and
   `discardIfInconsistent(current)` is false, remove the proof, remove the queue and the end marker, and
   `sendBlockItems(proof, current, isStart=false, isEnd = true)`. Then `waitForDataReady()`.

Notes on exact behaviour:

- `discardIfInconsistent` (BN:LSPM:1031-1052): proof collected + end marker + queue still non-empty -> drop
  everything for the block and `scheduleResend`. Any batch that follows a proof-terminated batch triggers this.
- A block whose `EndOfBlock` arrived without any proof-terminated batch stays in branch 3 forever: the queue is
  never removed, `activeStreamHandlerByBlock` no longer lists it (removed by `endOfBlock`), so no stall rule
  sees it (bn-publisher-handler-2).
- Head-of-line: only one block is forwarded at a time; blocks ahead of it are buffered whole in their deques
  until their turn (x-performance-12). There is no back-pressure from the forwarder to handlers (todo at
  BN:PH:257-259).
- `sendBlockItems` publishes on the caller thread and blocks while the 512-slot ring is full behind a gating
  consumer (BN:MSG:414-415).
- An exception ends the task; the polled batch is lost; the task is relaunched on the next `closeBlock` or
  refresh tick (bn-publisher-manager-14). The idle wait swallows interrupts (BN:LSPM:1250-1252).
- Ordering actually provided: FIFO within a queue; lowest-in-flight-first across blocks, but not globally
  ascending (a resent N is forwarded after N+1.. that already went through).

#### 4.4 Block lifecycle as the manager sees it

```mermaid
stateDiagram-v2
    [*] --> Unstreamed
    Unstreamed --> InFlight: header N == U, CAS won
    InFlight --> EndReceived: EndOfBlock(N) while queue mapped
    EndReceived --> Forwarded: forwarder sends held proof (isEnd=true), removes queue
    Forwarded --> Acked: PersistedNotification(success), ack not clamped below N
    InFlight --> ToResend: owner ends mid-block (new header, AcknowledgeOnly, EndStream, END_STREAM, failed write) and P < N < U
    InFlight --> ToResend: stall rule -> EndOfStream(TIMEOUT) to owner
    InFlight --> Dropped: same block persisted from another source -> EndOfStream(TIMEOUT) to owner, no resend
    EndReceived --> ToResend: discardIfInconsistent
    Forwarded --> ToResend: verification failure with resend (BAD_BLOCK_PROOF, parse/missing, CANCELLED)
    ToResend --> InFlight: any handler sends header N (row 1)
    ToResend --> Abandoned: N at least staleResendPruneBuffer (100) behind a persisted block, entry pruned, gap left to backfill
    ToResend --> Acked: N persisted from any source (entry removed)
    Forwarded --> Reset: persistence failure or END_ALL verification failure (all tracking cleared, U = N)
    EndReceived --> Wedged: no proof-terminated batch was ever received
```

`blockIsEnding` (BN:LSPM:354-370) removes the queue, the active-resend entry and the owner entry, and schedules a
resend only if a queue was actually removed and `P < N < U`. `scheduleResend` (BN:LSPM:1003-1011) ignores blocks
below EMB and removes the entry again if the block is already in `persistedAheadOfAck` or `<= P`.

#### 4.5 Stall detection (`checkForStalledHandlers(M)`, BN:LSPM:836-864)

Event driven only: called from every `endOfBlock(M)` (on that handler's stream thread) and from every successful
`PersistedNotification(M)` (notification thread). No timer. For each `(N, owner)` in
`activeStreamHandlerByBlock` without an end marker:

| Rule | Condition | Effect |
|---|---|---|
| replaced | `M == N` | drop N's queue and markers, `EndOfStream(TIMEOUT)` to owner, **no** resend (bn-publisher-manager-12) |
| stalled | `M > N + MaxFutureBlocksBeforeStalled` (3) and N is not a live resend | same, plus `scheduleResend(N)` |
| resend stalled | N is a live resend and `M > activeResendBlocks[N] + 3` | same, plus `scheduleResend(N)`; the baseline is `P` at claim time, not N (bn-publisher-manager-4) |

`endStalledBlock` calls `owner.endStreamWithCode(TIMEOUT, immediate=true, N)` on the **detecting** thread, i.e. a
blocking write to another publisher's socket and a cross-thread `resetState()`. With no other publisher
completing later blocks and no persisted notifications, nothing fires
(gap-x-quiescence-idle-windows-1, cn-block-production-4).

---

### 5. Messaging facility

Three LMAX Disruptor rings created in `init` (BN:MSG:252-290); sizes from `messaging.*` (BN:MCFG:43-47).

| Ring | Size | Producer | Publish call | Consumers |
|---|---|---|---|---|
| block items | 512 | SINGLE (the publisher forwarder) | `sendBlockItems`: `publishEvent` on the caller, blocks when full (BN:MSG:414-415) | verification (gating); each live subscriber session (non-gating) |
| notifications | 32 | SINGLE (the `messageForwarder` thread) | every `sendXxx` is `forward(() -> publishEvent(...))` = submit to a single-thread executor with an unbounded queue (BN:MSG:537-546, 552-667) | all `BlockNotificationHandler`s and `ApplicationStateNotificationHandler`s |
| unvalidated blocks | 32 | MULTI | `sendBackfilledBlockNotification`: `publishEvent` on the caller, blocks when full (BN:MSG:591-595) | verification |

Mechanics:

- One platform thread and one `BatchEventProcessor` per registered handler (BN:MSG:976-1013). The
  `cpuIntensiveHandler` argument is not used.
- Gating: `GatingHandler.isGating()` defaults to `true`; a gating handler's sequence is added to the ring's
  gating set, so the producer cannot pass the slowest gating handler (BN:MSG:997-1005).
  `ApplicationStateNotificationHandler.isGating()` returns `false`
  (BN:block-node/spi-plugins/src/main/java/org/hiero/block/node/spi/blockmessaging/ApplicationStateNotificationHandler.java:49-52),
  and that override also applies to a class implementing both interfaces: `BackfillPlugin` and
  `CloudStorageDownloadPlugin` are non-gating for their block notifications too (gap-x-concurrency-2-5).
- Gating notification handlers in the default chart profile: files-recent, files-historic, app-state facility,
  verification, publisher manager, and the two `BackfillPersistenceAwaiter`s (when backfill is configured).
  Optional profiles add cloud-storage-archive, cloud-storage-expanded and state-management.
- Subscribers (`registerNoBackpressureBlockItemHandler`, BN:MSG:465-516): start at the ring cursor, drop batches
  until the first block start, are evicted with `onTooFarBehindError()` when more than 80% of the ring behind.
  They receive items **before** verification (bn-messaging-verify-persist-ack-7).
- A handler exception is logged at ERROR, counted in `messaging_handler_failures`, and that message is skipped
  for that handler (BN:MSG:995, 1083-1123). No retry.

Back-pressure as built:

- Item ring: its only gating consumer does O(1) work per batch (`offer` into the session's unbounded deque,
  BN:VER/session/BlockSessionHandler.java:113-136), so the ring rarely fills and does not slow the forwarder.
- Notification ring: a slow gating handler fills 32 slots; the `messageForwarder` thread then blocks in
  `publishEvent`; senders keep succeeding because they only enqueue a `Runnable`. Each queued
  `VerificationNotification` pins a whole `BlockUnparsed`. Nothing upstream slows down
  (bn-messaging-verify-persist-ack-5). `VerificationOutbox`'s comment that a full ring makes the send wait
  (BN:VER/VerificationOutbox.java:12-17) does not match `sendBlockVerification` (BN:MSG:552-565).
- Per live block the notification ring carries a `VerificationNotification`, a `PersistedNotification` from
  files-recent, and a `StoredBlocksNotification` plus an `AvailableBlocksNotification` (the range end changes
  with every block, BN:ASF:471-477, 524-563): at least 4 events, so 32 slots is roughly 8 blocks of slack.

---

### 6. Verification

Registered in `start()` on all three rings after the TSS native library warm-up; if warm-up fails the plugin
calls `serverHealth().shutdown` (BN:VSP:148-168). `lastVerifiedBlock` starts at the end of the last stored range
(BN:VSP:158, 219-234).

**Ingress.**

- Live: `handleBlockItemsReceived` on `MessageHandler:VerificationServicePlugin` of the item ring, source
  `PUBLISHER` (BN:VSP:255-268). A `RuntimeException` here becomes a failure notification of type `UNKNOWN_ERROR`
  (BN:VSP:263-267), which is an END_ALL type for the publisher manager.
- Whole blocks (backfill, bucket): `handleBackfilled` on the unvalidated ring's thread (BN:VSP:283-306); a
  notification tagged `PUBLISHER` is dropped.
- `validateAndProcess` (BN:VSP:356-376): on a block start the first item must be a header whose `number` equals
  `BlockItems.blockNumber` (else `MISSING_MANDATORY_ITEM`, no session) and whose `hashAlgorithm` is SHA2-256
  (else `UNSUPPORTED_STREAM_FORMAT`, no session). Non-start batches go straight to the session handler.

**Session handling for the live stream** (BN:VER/session/BlockSessionHandler.java:113-136):

- Start batch: cancel the *active* publisher session if any (counted as superseded), start a new session, admit
  it. "Active" = the latest publisher session that has **not** received its end batch
  (BN:VER/session/ActiveSessionsBuffer.java:130-139); a complete block still verifying is not cancelled.
- Other batches: offered to the active publisher session; dropped if there is none. Batches of a block whose
  start batch was rejected therefore land in an older unfinished session if one exists
  (gap-x-concurrency-2-7).
- End batch: `markEndOfBlockReceived()` before the offer.

**Admission** (BN:VER/session/ActiveSessionsBuffer.java:101-121): under one lock, clear sessions whose result was
handled; if `size() >= verification.activeSessionsBufferSize` (101, both lanes together) evict one session chosen
by `OrderAwareEvictionPolicy`; add. Admission never waits. An evicted complete session reports `CANCELLED`, which
the publisher manager turns into a scheduled resend (bn-messaging-verify-persist-ack-8).

**Pipeline per session** (BN:VER/session/CompletableVerificationSession.java:134-168), all on the session's
virtual thread unless cancelled (then the result handler runs on the cancelling thread):

1. `BlockHasher` (BN:VER/hasher/BlockHasher.java:176-214): poll the session deque, park 200 µs when empty
   (`:48`), hash items into the sub-trees while accumulating **all** items in memory for the `BlockUnparsed`
   handed to persistence. No timeout: an incomplete live block ends only by supersede or plugin stop. Side
   effect: for block 0 with no TSS data, a `LedgerIdPublication` found while hashing is installed as the node's
   TSS data before the proof is checked (`:266-275`, bn-backfill-recovery-1).
2. `BlockVerifier` (BN:VER/verifier/BlockVerifier.java:60-136): one verifier per recognised proof kind
   (`signedBlockProof` -> TSS, `signedRecordFileProof` -> RSA, `blockStateProof` -> state proof). Unrecognised
   proofs are skipped with a WARNING; zero verifiers -> `MISSING_MANDATORY_ITEM` (a resend type, see
   x-lifecycle-upgrade-9); every verifier must pass. TSS calls go through one process-wide fair lock
   (BN:VER/NativeVerificationLibrary.java:44, 84-91; bn-messaging-verify-persist-ack-9). The RSA verifier accepts
   when at least one known-node signature is valid and none of the present known-node signatures fails
   (BN:VER/verifier/RSAProofVerifier.java:206-211; bn-messaging-verify-persist-ack-3).
3. `ResultOrderingManager` (BN:VER/session/ResultOrderingManager.java:45-61; rule in
   `OrderingRules.java:97-106`): if `lastVerified < 0`, adopt this block's number as `lastVerified`. Then a
   success waits in a 500 µs park loop while `subjectToOrdering && lastVerified >= 0 && block >=
   firstOrderedBlock && block > lastVerified + 1`. `subjectToOrdering` is always true for `PUBLISHER`, and for
   other sources iff `verification.allSourcesRequireOrdering` (default true). No timeout; the wait ends only by
   cancellation/eviction. Failures are never ordered.
4. `SessionResultHandler` (BN:VER/session/SessionResultHandler.java:115-294): success -> `outbox.send` (returns
   immediately), add to `recentlyVerifiedBlocks` (100), then `if (block > lastVerified) CAS(lastVerified,
   lastVerified + 1)`. Failure -> failure notification, flagged *informational* when the block is in
   `recentlyVerifiedBlocks`. Cancellation -> `CANCELLED` if the end batch was received, else
   `CANCELLED_INCOMPLETE`.

`lastVerifiedBlock` also rolls forward to the end of the last stored range on every `StoredBlocksNotification`
(BN:VSP:207-234), which fires for every block files-recent writes (section 7), including backfilled ones.

The ordering gate is what makes `PersistedNotification`s for the live stream arrive in ascending order. It also
means: a block N that failed and awaits a resend holds N+1.. in the ordering stage (no acks), and a cold start
whose first verified block is a historical one parks the live tail behind it (bn-backfill-recovery-2,
gap-x-concurrency-2-6).

---

### 7. Persistence

All persistence handlers run on their own notification-ring thread inside `handleVerification`.

**blocks-file-recent** (priority 2000; the tier whose notification normally produces the ack):

1. `writeBlockToLivePath` (BN:REC:381-416): first item must be a header whose number matches the notification;
   otherwise `PersistedNotification(N, false)`.
2. `writeBlockOrFail` (BN:REC:434-454): `Files.newOutputStream(finalPath)` (create/truncate in place) -> zstd ->
   `BufferedOutputStream(16384)` -> protobuf write -> flush -> close. No fsync, no temp file, no rename, no
   cleanup of a partial file (bn-messaging-verify-persist-ack-1, -10). Then `availableBlocks.add` and
   `applicationStateFacility.addAvailableBlockRange` (which also adds to the add-only `storedBlocks`,
   BN:ASF:471-477).
3. `sendBlockPersisted(PersistedNotification(N, success, 2000, source, success ? rootHash : EMPTY))`
   (BN:REC:400-421).
4. Retention on the same thread after every success when `blockRetentionThreshold > 0` (default 96 000): delete
   up to 1000 of the lowest blocks (BN:REC:324-358, 113).

At `init` it scans `liveRootPath` and counts every file named `*.blk.zstd` as available and stored, without
opening it (BN:REC:182-197).

**blocks-file-historic** (priority 1000): on success writes the same block a second time to `staging` with the
same write pattern (BN:HIS:352-363, 447-462) and then `attemptZipping()`; a failed staging write sends
`PersistedNotification(N, false)`; success notifications are per zip batch of `10^powersOfTenPerZipFileContents`
(10^4) unless `stagedBlockNotificationsEnabled` (default false) (bn-messaging-verify-persist-ack-12).

**What the publisher manager does with the result** is independent of provider and priority: any success acks,
any failure for a `PUBLISHER`-sourced block ends every stream (section 8; bn-publisher-manager-3,
gap-bn-optional-plugins-ack-path-1, -2, -4).

---

### 8. Acknowledgement generation

`LSPM.handlePersisted` (BN:LSPM:586-656) on `MessageHandler:LiveStreamPublisherManager`. `blockProviderPriority`
is never read.

Success for block `B` (any source, any provider):

1. `checkForStalledHandlers(B)`.
2. If `B > P`: `persistedAheadOfAck.add(B)`. Always: `blocksToResend.remove(B)`.
3. If `B > P`:
   1. `pruneStaleResendEntries(B)`: drop resend entries `<= B - staleResendPruneBuffer` (100) with a WARNING.
   2. `ack = correctForResendAndStreaming(B)` (BN:LSPM:715-728): `g = min(lowest key of queueByBlockMap, lowest key
      of activeResendBlocks, lowest of blocksToResend)`; `ack = (g <= B) ? g - 1 : B`.
   3. `clearObsoleteQueueItems(ack)`: remove queues `<= ack` that hold no proof and are not a live resend.
   4. If `ack >= 0 && ack > P`: `latestAckedBlock = (ack, ack == B ? notification.rootHash : EMPTY)`; `P = ack`;
      `handlers.values().parallelStream().unordered().forEach(h -> h.sendAcknowledgement(ack, hash))`; gauge.
   5. Trim `persistedAheadOfAck` through `max(P, B - 100)`.
   6. `ensureNextGreaterThanPersisted(B)` (uses `B`, not `ack`): lifts `U` to `B + 1` and republishes
      `nextExpectedBlock`.

Failure with `blockSource == PUBLISHER`: `endAllHandlersAndClearTracking(B, PERSISTENCE_FAILED)`
(BN:LSPM:673-700): raise `resetIsActive`; `U = B`; publish expected block; clear `activeStreamHandlerByBlock`;
`parallelStream` `endStreamWithCode(code, immediate=true, B)` to every handler; clear `blocksToResend`,
`activeResendBlocks`, `blockProofs`, `queueByBlockMap`, `endBlocksReceived`; lower the gate. The node's health
state is untouched (todo 2240/2236; bn-messaging-verify-persist-ack-11).

Properties of the ack that follow directly from this code:

- It is a single cumulative number broadcast to **every** connected handler, streaming or passive, whichever
  publisher supplied the block.
- The fan-out is a blocking fork/join on the common pool; the notification thread, which is gating on the
  32-slot ring, does not return until every handler's `replies.onNext` has returned or thrown
  (bn-publisher-handler-3).
- The clamp knows only about blocks the manager is tracking (in flight, resend scheduled, resend active). `P`
  starts from the end of the last stored range and follows any persisted `B > P` from any source, so it is
  "highest known", not "highest contiguous" (comment at BN:LSPM:724-726; bn-publisher-handler-4,
  gap-bn-optional-plugins-ack-path-3).
- A duplicate block number is never compared with what is stored: `N <= P` is answered Skip(+Ack) or
  `DUPLICATE_BLOCK` (gap-cn-iss-fatal-path-1).

Verification failures (`handleVerification`, BN:LSPM:478-561, 1791-1838) are handled only when `!success &&
source == PUBLISHER && P < N < U`:

| FailureType | Resend scheduled (unless informational) | Streams |
|---|---|---|
| `BAD_BLOCK_PROOF` | yes | the first handler with N in `unacknowledgedStreamedBlocks` gets `EndOfStream(BAD_BLOCK_PROOF)` with `immediate=false`: it stays registered until its next inbound message or close (BN:PH:345-360, 385-387) |
| `UNABLE_TO_PARSE`, `MISSING_MANDATORY_FIELD`, `MISSING_MANDATORY_ITEM`, `UNSUPPORTED_STREAM_FORMAT` | yes | none; publishers learn through a later `ResendBlock` |
| `CANCELLED` | yes | none |
| `CANCELLED_INCOMPLETE` | no | none |
| `MISSING_VERIFICATION_DATA`, `UNKNOWN_ERROR`, `UNRECOGNIZED_PROOF_TYPE`, `UNSUPPORTED_HAPI_VERSION`, `UNSUPPORTED_ITEM_TYPE` | no | END_ALL: every handler gets `EndOfStream(ERROR)`, tracking cleared, `U = N` (x-security-2, spec-conformance-3, gap-x-tss-proof-liveness-5) |

End-to-end happy path, with the thread that performs each hop:

```mermaid
sequenceDiagram
    participant CN
    participant ST as stream vthread (PublisherHandler)
    participant FW as MessagingForwarderTask
    participant VT as MessageHandler Verification (item ring)
    participant VS as session vthread
    participant MF as messageForwarder
    participant RT as MessageHandler BlocksFilesRecent
    participant PM as MessageHandler LiveStreamPublisherManager
    CN->>ST: BlockItems(header N, ...)
    ST->>ST: getActionForBlock, CAS U from N to N+1, ACCEPT, registerQueueForBlock
    ST->>FW: offer + signalDataReady
    FW->>VT: sendBlockItems(start)
    VT->>VS: start session, admit, offer
    CN->>ST: BlockItems(..., proof)
    FW->>VT: items before proof (proof parked)
    CN->>ST: EndOfBlock(N)
    ST->>ST: endOfBlock(N), mark end, stall check, ACCEPT or RESEND(R)
    FW->>VT: proof batch, isEnd=true (seen on next wake, up to 5 ms)
    VS->>VS: root hash, verify proofs, wait while N > lastVerified+1
    VS->>MF: VerificationNotification(success) via unbounded executor
    MF->>RT: notification ring
    RT->>RT: write N.blk.zstd at final path (no fsync)
    RT->>MF: PersistedNotification(N, true, 2000, rootHash)
    MF->>PM: notification ring
    PM->>PM: clamp, P = ack
    PM-->>CN: BlockAcknowledgement(ack, hash) to all handlers (parallelStream, blocking writes)
```

---

### 9. Gap recovery and its coupling to live publishing

Three recovery mechanisms exist; all of them end in the same verification -> persistence -> `handlePersisted`
path as live blocks.

**9.1 In-protocol resend.** Covered in 4.4/4.5. A resend entry clamps every ack below it until one of: a
publisher sends that header (row 1), the block is persisted from any source, or it falls 100 blocks behind a
persisted block and is pruned (bn-publisher-manager-8).

**9.2 Backfill from peer BNs.** Inert unless `backfill.blockNodeSourcesPath` points at a parsable file
(BN:BFP:166-189); the base chart leaves it unset.

- Periodic scan on `BackfillPluginRunner` (first after `initialDelay` 15 s, then every `scanInterval` 60 s):
  `known = cached stored ranges ∪ live available`; lower bound `backfill.startBlock` (default 0, **not** EMB;
  bn-backfill-recovery-12); upper bound = peers' newest block when `greedy` (default true), else own newest,
  capped by `endBlock`; boundary = last known block (or `EMB - 1` on an empty store). Holes at or below the
  boundary are HISTORICAL, above are LIVE_TAIL (BN:BFP:375-437).
- Two independent lanes, one gap at a time each, each with its own fetcher and `BackfillPersistenceAwaiter`
  (BN:BFP:288-313). LIVE_TAIL gaps are deduplicated through `liveTailHighWaterMark` (BN:BFP:560-593) and the mark
  is lowered when a gap ends early (BN:BFP:720-742; exception path in bn-backfill-recovery-7).
- On-demand trigger: `NewestBlockKnownToNetworkNotification(latest)` from a publisher's
  `EndStream(TOO_FAR_BEHIND)` schedules LIVE_TAIL `[max(lastKnown + 1, startBlock), min(latest, endBlock)]`
  (BN:BFP:686-706).
- Per chunk (`fetchBatchSize` 10): fetch the whole chunk into heap, then for each block `trackBlock` +
  `sendBackfilledBlockNotification` (blocks while the 32-slot unvalidated ring is full), then wait for
  persistence: up to `maxRetries` (3) rounds of `perBlockProcessingTimeout` (1 s) per pending block with
  `initialRetryDelay x round` (5 s, 10 s) between rounds, then `delayBetweenBatches` (1 s) (BN:BFR:287-338). The
  awaiter is released only by a `BACKFILL`-sourced `PersistedNotification` or a failed `BACKFILL`
  `VerificationNotification` (BN:BFA:150-198).
- A failed `BACKFILL` persistence re-queues that single block as a LIVE_TAIL gap, or lowers the mark if the
  queue is full (BN:BFP:632-664).

**9.3 Bucket download** (`cloud-storage-download`, optional profile only): polls every `pollIntervalMs` (10 s)
for block `lastStored + aheadThresholdBlocks` (10) and pulls `lastStored + 1 ..` in windows of `downloadWindow`
(10) through the same unvalidated ring, source `CLOUD_STORAGE`
(BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/CloudStorageDownloadConfig.java:31-43;
algorithm per the auditors' map, not re-read for this section; see bn-backfill-recovery-9, -13).

**9.4 Coupling points with the live stream.**

| Point | Mechanism | Effect on CNs |
|---|---|---|
| Shared ordering gate | with `allSourcesRequireOrdering=true`, backfilled successes above `lastVerified + 1` wait exactly like live ones; live and backfill sessions share the 101-session buffer and the single TSS lock | a missing contiguous block stalls both; overload evicts sessions and turns into `ResendBlock` |
| Any persisted block moves `P` and `U` | `handlePersisted` does not look at `source`; `ensureNextGreaterThanPersisted(B)` lifts `U` | backfill progress produces acks to every connected CN and moves `serverStatus.nextExpectedBlock`; a CN that offers a block backfill has passed gets Skip+Ack or `DUPLICATE_BLOCK` |
| Replacement persistence | stall rule `M == N` | a CN mid-way through block N gets `EndOfStream(TIMEOUT)` when backfill persists N first |
| Resend suppression | `persistedAheadOfAck`, `blocksToResend.remove(B)` | a block backfill supplied is no longer requested from CNs |
| `BehindPublisher` / `TOO_FAR_BEHIND` | header `N > U` -> `BehindPublisher(P)`; CN either rewinds to `P + 1` or ends with `TOO_FAR_BEHIND`, which triggers 9.2 | the only in-band way a CN starts BN catch-up; fires on contact, not continuously |
| Duplicate work | no coordination between live stream, greedy backfill and bucket poller; a duplicate at or below `lastVerified` does not wait and is rewritten in place | tail blocks can be fetched, verified and written more than once (bn-backfill-recovery-11, bn-messaging-verify-persist-ack-10) |
| Failure scope | a failed persistence of a `BACKFILL`/`CLOUD_STORAGE` block does not touch publishers; a failed persistence of a `PUBLISHER` block from **any** provider ends all streams | |

Catch-up rate with defaults is bounded by one chunk of 10 blocks per (fetch + persist + 1 s) per lane
(bn-backfill-recovery-10).

---

### 10. Startup and shutdown

**Startup** (BN:APP:116-269, 304-328):

1. Constructor: load facilities and plugins via `ServiceLoader`; build config (env vars via
   `AutomaticEnvironmentVariableConfigSource`, then system properties, then `app.properties`); call
   `init()` on every plugin **serially**; an exception aborts the process. Routes are registered in `init`
   (`StreamPublisherPlugin.init`, BN:SPP:171-179). files-recent scans its directory and reports ranges here.
2. `start()`: messaging facility, then app-state facility, serially and unguarded (BN:APP:307-309). All other
   plugins start in a `parallelStream`; a `Throwable` from a plugin's `start()` is logged at WARNING and ignored
   (BN:APP:402-413). State becomes `RUNNING` unconditionally (BN:APP:313), then `serviceBuilder.startAll()` opens
   the general server and then the health server (BN:SB:301-306). No port is bound before that.
3. `StreamPublisherPlugin.start()` builds the manager (BN:SPP:182-196). If it throws, `publisherManager` stays
   `null` while the route exists and health reports OK (bn-server-runtime-5).

`initializeBlockNumbers` (BN:LSPM:905-934), with `L` = end of the last stored range:

| Stored at start | `P` | `U` | First acceptable header |
|---|---|---|---|
| nothing | -1 | EMB | exactly EMB, or one block below EMB (one-shot); above EMB -> `BehindPublisher(-1)` |
| `L < EMB` | L | EMB | any `L < N <= EMB` (first wins; the range `L+1..N-1` is not requested) |
| `L >= EMB` | L | L + 1 | exactly `L + 1`; interior gaps are not considered |

There is no handshake: the BN learns a publisher's position from its first header. `L` comes from file names
(files-recent) and from the persisted `block-ranges.json` (bn-messaging-verify-persist-ack-1,
gap-bn-optional-plugins-ack-path-3).

**Health.** `/healthz/livez` and `/healthz/readyz` are the same predicate, `state == RUNNING`
(BN:HEALTH:112-149). The state leaves `RUNNING` only through `shutdown()`.

**Shutdown through `HealthFacility.shutdown(className, reason)`** (BN:APP:338-369), on the calling plugin's
thread, not idempotent, catching only `IOException` (bn-server-runtime-11):

1. `state = SHUTTING_DOWN`; park `server.shutdownDelayMillis` (500 ms).
2. `serviceBuilder.stopAll()`: additional servers (health) in parallel, then the general server, then the
   throttle sweeper (BN:SB:309-316). Publish sockets are closed here.
3. `stop()` on every non-facility plugin in load order; failures logged and skipped.
   `StreamPublisherPlugin.stop()` unregisters the manager and calls `LSPM.shutdown()` (BN:SPP:199-202), which for
   each handler sends `EndOfStream(SUCCESS)` with `immediate=false` and then `onComplete()`; sets `stopped`;
   cancels the forwarder; clears `queueByBlockMap` and `activeStreamHandlerByBlock`; cancels the refresh task;
   `scheduledExecutor.shutdownNow()` (BN:LSPM:397-427). Because step 2 already closed the sockets, the
   `EndOfStream(SUCCESS)` cannot reach a CN (bn-server-runtime-4). In-flight blocks are not drained and no final
   ack is sent.
4. app-state facility `stop()` (persists state), then messaging `stop()` (halts processors, interrupts handler
   threads, shuts the forwarder executor down; later sends are dropped, BN:MSG:537-546, 905-961).
5. Close metrics; `System.exit(0)`.

Callers of `shutdown` found: files-recent and files-historic when they cannot create their root directory
(BN:REC:174-176, BN:HIS:199), `ZipBlockArchive` (lines 188, 245, 394 of `ZipBlockArchive.java` in the historic
module), and verification when the TSS library cannot verify (BN:VSP:163-168).

**SIGTERM.** BN code registers no JVM shutdown hook, so `BlockNodeApp.shutdown` does not run on SIGTERM. The
default image's entrypoint is `/bin/bash -c "${BN_WORKDIR}/app-${VERSION}/bin/app || sleep 30d"`
(BN:block-node/app/docker/Dockerfile:95), which keeps bash as PID 1 (bn-server-runtime-2). What a CN sees on a pod
replacement is a TCP close or reset with no `EndOfStream`, possibly mid-block, then connection refused until the
new process has finished every plugin `start()`.

---

### 11. Latency floor inside the BN (no load)

Fixed waits a block passes through, from code constants:

| Stage | Wait | Source |
|---|---|---|
| handler -> forwarder | woken by `signalDataReady`; otherwise up to 5 ms | BN:LSPM:78, 1246-1255 |
| `EndOfBlock` -> proof forwarded | not signalled; up to 5 ms (forwarder's next wake) | BN:PH:672-673, BN:LSPM:1575-1603 |
| item ring -> hasher | poll, 200 µs park when empty | BN:VER/hasher/BlockHasher.java:48, 182 |
| ordering | 500 µs park loop while not next | BN:VER/session/ResultOrderingManager.java:45-61 |
| verification -> notification ring | executor hop on `messageForwarder` | BN:MSG:537-565 |
| recent write | synchronous serialise + zstd + write on the handler thread | BN:REC:434-454 |
| persisted -> ack | second executor hop, then fork/join over all handlers | BN:MSG:571-582, BN:LSPM:628-632 |
| flow control | none unless a budget is exhausted; then 10 ms quanta | BN:PH:233-236 |

---

### 12. BN configuration affecting the protocol

Keys are `<prefix>.<property>`; the environment variable form is the upper-snake-case of the key (for example
`SERVER_MAX_MESSAGE_SIZE_BYTES`, `PRODUCER_PORT`). "Chart" = `BN:charts/block-node-server/values.yaml`; no
`PRODUCER_*` flow-control or stall value is set by any chart file read.

**`producer.*`** (BN:PCFG:46-60)

| Property | Default | Bounds | Effect |
|---|---|---|---|
| `port` | null (share `server.port`) | | dedicated publisher listener; LFH override 40984 |
| `batchForwardLimit` | `Long.MAX_VALUE` | >= 100 000 | batches per forwarder task before it exits and is relaunched |
| `publisherUnavailabilityTimeout` | 300 s | >= 0 | no handlers for this long -> `PUBLISHER_UNAVAILABILITY_TIMEOUT` status notification (gap-x-quiescence-idle-windows-8) |
| `MaxFutureBlocksBeforeStalled` (env `PRODUCER__MAX_FUTURE_BLOCKS_BEFORE_STALLED`, double underscore, BN:docs/block-node/configuration.md:378) | 3 | 3..50 | stall rule K |
| `staleResendPruneBuffer` | 100 | 0..200 | resend entries this far behind a persisted block are dropped; also trims `persistedAheadOfAck` |
| `duplicateBlockSkipWindow` | 5 | 1..10 | header `<= P` within the window -> Skip+Ack, else `EndOfStream(DUPLICATE_BLOCK)` |
| `perHandlerMessageBudget` | 100 | 10..100 000 | `onNext` calls per handler per refresh interval |
| `totalMessageBudgetPerInterval` | 1000 | >= 10 | aggregate consumption that withholds all refills |
| `flowControlRefreshIntervalNanos` | 10 000 000 | 0.1..100 ms | refresh cadence and `onNext` park quantum |
| `consecutiveFullBudgetIntervalsForPenalty` | 15 | >= 10 | exhausted intervals in a row before a penalty |
| `penaltyDurationSeconds` | 30 | 2..600 | penalty = value x penalty count |
| `penaltyResetIntervalSeconds` | 3600 | 600..86400 | tumbling reset of penalty counts |

**`server.*`** (BN:SCFG:38-50)

| Property | Default | Bounds | Effect |
|---|---|---|---|
| `port` | 40840 | 1024..65535 | default listener (publisher included unless `producer.port` is set) |
| `maxMessageSizeBytes` | 131 072 000 | 1 MiB..1.5 GiB | PBJ max wire and decompressed message size; request parse limit (BN:SPP:152-162); **also** the per-block cumulative byte ceiling in the handler (BN:PH:185, 818) |
| `socketSendBufferSizeBytes` / `socketReceiveBufferSizeBytes` | 0 / 0 (kernel autotune) | 0..Integer.MAX | explicit `SO_SNDBUF` / `SO_RCVBUF`; receive also on the listen socket |
| `tcpNoDelay` | true | | `TCP_NODELAY` on accepted sockets |
| `backlogSize` | 8192 | | listen backlog |
| `maxTcpConnections` | 1000 | | per-listener connection semaphore **[lib]**; the only cap on publisher count (x `maxConcurrentStreams`) |
| `idleConnectionPeriodMinutes` / `idleConnectionTimeoutMinutes` | 5 / 120 | 1..60 / 1..1440 | idle reaper; closes a publish connection after 120 min without stream frames **[lib]** |
| `shutdownDelayMillis` | 500 | | park before sockets are closed in `shutdown()` |
| `writeQueueLength` | 8192 | | HTTP/1.1 only |

**`server.http2.*`** (BN:H2CFG:24-33, applied at BN:APP:218-228)

| Property | Default | Effect |
|---|---|---|
| `flowControlTimeout` | 10 000 ms | longest a BN write (ack, Skip, EndOfStream) waits on a zero peer window before the connection is failed **[lib]** |
| `initialWindowSize` | 8 388 608 | per-stream receive window advertised to the CN |
| `maxFrameSize` | 8 388 608 | advertised max DATA frame; each frame is read fully into heap |
| `maxConcurrentStreams` | 100 | streams per connection |
| `maxHeaderListSize` | 8192 | |
| `maxEmptyFrames` | 10 | |
| `maxRapidResets` / `rapidResetCheckPeriod` | 50 / 10 000 ms | |

**`messaging.*`** (BN:MCFG:41-47)

| Property | Default | Effect |
|---|---|---|
| `blockItemQueueSize` | 512 | item ring (power of two); forwarder blocks when full |
| `blockNotificationQueueSize` | 32 | notification ring shared by every gating handler on the ack path; chart overrides: nano 16, mid-size 64, rfh 256 |
| `unvalidatedBlockQueueSize` | 32 | backfill/bucket ingress ring; senders block when full |
| `waitStrategy` / `waitStrategyYieldTimeoutMicros` | `BLOCKING` / 1000 | how idle ring handlers wait |

**`verification.*`** (BN:VER/VerificationConfig.java:35-43)

| Property | Default | Effect |
|---|---|---|
| `activeSessionsBufferSize` | 101 (min 13) | concurrent sessions across live and backfill lanes; overflow evicts and causes resends |
| `allSourcesRequireOrdering` | true | backfill/bucket successes also wait for `lastVerified + 1`; rfh override false |
| `firstOrderedBlock` | 0 | blocks below are released unordered |
| `recentlyVerifiedBlocksBufferSize` | 100 | window in which a repeated failure is informational (no resend) |
| `dumpEnabled` / `dumpDirectoryPath` / `dumpRetentionDays` | false / `/opt/hiero/block-node/verification/dumps` / 7 | bad-block dumps |

**Persistence**

| Property | Default | Effect |
|---|---|---|
| `files.recent.liveRootPath` | `/opt/hiero/block-node/data/live` | where the acked copy is written (BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/FilesRecentConfig.java:22-27) |
| `files.recent.compression` | ZSTD | |
| `files.recent.maxFilesPerDir` | 3 | digits per directory level |
| `files.recent.blockRetentionThreshold` | 96 000 | retention runs inline on the ack-path thread; 0 disables |
| `files.historic.rootPath` | `/opt/hiero/block-node/data/historic` | staging + zips (BN:block-node/blocks-file-historic/src/main/java/org/hiero/block/node/blocks/files/historic/FilesHistoricConfig.java:33-41) |
| `files.historic.powersOfTenPerZipFileContents` | 4 (1..6) | blocks per zip = 10^n; granularity of historic success notifications |
| `files.historic.stagedBlockNotificationsEnabled` | false | per-block success notifications from staging |
| `files.historic.blockRetentionThreshold` / `compression` / `maxFilesPerDir` | 0 / ZSTD / 3 | |

**Node and status**

| Property | Default | Effect |
|---|---|---|
| `block.node.earliestManagedBlock` | 0 | initial `U`, pre-EMB one-shot accept, resend floor, `nextExpectedBlock` masking (BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/node/NodeConfig.java:20-22) |
| `server.status.port` | null | port of `serverStatus`, which CNs query before connecting |
| `throttle.serverStatus.ratePerSecond` / `burstTolerance` / `maxConcurrentPerClient` / `maxPermitHoldSeconds` | 50 / 20 / 5 / 10 | throttle on the CN's status probe, keyed by remote IP per the auditors' map (bn-server-runtime-8) |
| `health.port` | 40983 | separate web server for `/healthz/*`, `/statusz/*` |

**`backfill.*`** (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillConfiguration.java:38-62)

| Property | Default | Bounds | Effect |
|---|---|---|---|
| `blockNodeSourcesPath` | "" | | blank/missing/unparsable -> plugin inert |
| `startBlock` / `endBlock` | 0 / -1 | >= 0 / >= -1 | gap-scan bounds |
| `greedy` | true | | scan up to the peers' newest block |
| `scanInterval` / `initialDelay` | 60 000 / 15 000 ms | >= 100 / >= 5 | periodic scan |
| `fetchBatchSize` | 10 | 1..1024 | blocks per chunk |
| `delayBetweenBatches` | 1000 ms | >= 100 | sleep after every persisted chunk |
| `maxRetries` | 3 | 1..10 | fetch attempts and persistence-wait rounds per chunk |
| `initialRetryDelay` | 5000 ms | >= 500 | linear retry delay; first peer backoff |
| `perBlockProcessingTimeout` | 1000 ms | >= 500 | persistence wait per block per round |
| `grpcOverallTimeout` / `grpcInactivityTimeout` | 900 000 / 60 000 ms | | per batch request |
| `maxIncomingBufferSize` / `maxProtobufMessageSizeBytes` | 104 857 600 / 131 072 000 | | client limits |
| `enableTLS` | false | | peer channel is plaintext by default |
| `historicalQueueCapacity` / `liveTailQueueCapacity` | 20 / 10 | | gap queues |
| `healthPenaltyPerFailure` / `maxBackoffMs` | 1000.0 / 300 000 | | peer selection and backoff |

**Optional plugins on the same path**

| Property | Default | Effect |
|---|---|---|
| `cloud.storage.download.pollIntervalMs` / `aheadThresholdBlocks` / `downloadWindow` / `persistWaitTimeoutMs` / `requestTimeoutMs` | 10 000 / 10 / 10 / 90 000 / 10 000 | bucket tail recovery; idle unless endpoint, region, bucket and keys are all set |
| `roster.bootstrap.tss.queryPeerInterval` / `enableTLS` | 60 000 ms / false | polling peers for TSS data, the root of trust for `signedBlockProof` (bn-backfill-recovery-1) |

**Hard-coded constants on the path**

| Constant | Value | Where |
|---|---|---|
| handler shutdown delay after EndOfStream | 10 ms | BN:PH:96 |
| forwarder idle wait | 5 ms | BN:LSPM:78 |
| reset gate park | 10 µs | BN:LSPM:93 |
| scheduled executor threads | clamp(cpus/2, 2, 12) | BN:LSPM:86, 215-224 |
| hasher empty-queue park | 200 µs | BN:VER/hasher/BlockHasher.java:48 |
| ordering park | 500 µs | BN:VER/session/ResultOrderingManager.java:54 |
| subscriber eviction threshold | 80% of item ring | BN:MSG:480 |
| recent-tier retention round | 1000 files | BN:REC:113 |
| inbound frame queue per stream **[lib]** | 32 frames | Helidon 4.3.4 |

---

### 13. Invariants the BN code relies on

| Invariant | Enforced? |
|---|---|
| A publisher sends header, items, a proof as the last item of a batch, then `EndOfBlock(N)` with nothing in between | No. Only the header number is read by the handler; the forwarder assumes the rest. |
| Only one handler streams a given block | Yes: CAS on `U`, `blocksToResend.remove`. |
| An ACCEPT holder keeps making progress | Only by the progress-relative stall rules; not by time, and not while the handler is parked by flow control. |
| Only one thread publishes to the item ring | Yes while a single forwarder task exists (`forwarderRestarting` + `isDone`). |
| Persisted notifications for live blocks arrive ascending without holes | Indirectly, through verification ordering; not checked by the manager. |
| Ack N means every block `<= N` is verified and stored here | Only against gaps the manager is tracking in memory. |
| A failed `PersistedNotification` means the block is not stored | No: any provider's failure counts, even when another provider succeeded. |
| The refresh task always refills budgets | No: step 3 returns before refilling. |
| `replies.onNext` returns promptly | No deadline other than Helidon's 10 s flow-control timeout; none on a full TCP send buffer. |
| The peer has processed `EndOfStream` within 10 ms | Assumed by `SHUTDOWN_DELAY_TIME`. |
| A file named `<N>.blk.zstd` is block N, complete and verified | Assumed at startup; never checked. |
| `plugin.start()` succeeded if the node reports healthy | No. |
