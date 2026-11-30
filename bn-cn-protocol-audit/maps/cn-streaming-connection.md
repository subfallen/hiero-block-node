# CN per-connection publish state machine (map)

Scope: `BlockNodeStreamingConnection` (BNSC), `BlockNodePublisherConnection` (BNPC), `AbstractBlockNodeConnection` (ABNC)
in `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`, checked against
`BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java` (PH) and
`LiveStreamPublisherManager.java` (LSPM), and the proto `BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto`.

Citations are `file:line` at CN HEAD 5c0d5a8c / BN HEAD 232ca055. Short names: `Mgr` = `BlockNodeConnectionManager.java`,
`BN.java` = `BlockNode.java`, `Buf` = `BlockBufferService.java`, `Cfg` = `hedera-config/.../BlockNodeConnectionConfig.java`.

Caveat on third-party code: CN builds against PBJ 0.16.2 / Helidon 4.5.4 (`CN:settings.gradle.kts:8`,
`CN:hiero-dependency-versions/build.gradle.kts:17`). Only PBJ 0.14.0 / Helidon 4.3.4 sources were available locally;
statements about `PbjGrpcCall` / `Http2ClientStream` / `Http2ConnectionWriter` were read from those versions.

---

## 1. Class layering and responsibilities

| Class | Role |
|---|---|
| `BlockStreamingBase` | config accessors (`bncConfig()`, `bufferConfig()`), `connectionManagementTimeoutMillis()` (3 s fallback), `isBackpressureEnabled()` = `streamMode==BLOCKS && writerMode==GRPC` |
| `AbstractBlockNodeConnection` | `ConnectionId`, `AtomicReference<ConnectionState>`, forward-only state CAS (`ABNC:222-266`), create/active/close timestamps, close reason, correlation ids |
| `BlockNodePublisherConnection` | owns the PBJ client + `GrpcCall`, implements `Pipeline<PublishStreamResponse>` (`onSubscribe/onError/onComplete`), `initialize()`, `sendRequest()` with per-request timeout, `close(reason, callOnComplete, endStreamCode)`, `sendEndStream()` |
| `BlockNodeStreamingConnection` | `onNext()` dispatch for the five response kinds, the block cursor `streamingBlockNumber`, the worker thread (`ConnectionWorkerLoopTask`) that batches items into requests, `closeAtBlockBoundary()`, periodic-reset timestamp |
| `BlockNodeObservingConnection` (sibling, out of scope) | sends `AcknowledgeOnly` only; has an idle-receive watchdog (`IDLE_RECEIVE`) which the streaming connection does not have |

One `BlockNodeStreamingConnection` = one TCP connection = one HTTP/2 stream = one `publishBlockStream` bidi call. Nothing is
reused: a new `PbjGrpcClient` (new socket) is built per connection (`BlockNodeClientFactory.java:70-106`, `BNPC:172-180`).

## 2. Connection state machine

`ConnectionState` (`ConnectionState.java`): `UNINITIALIZED(0) -> READY(1) -> ACTIVE(2) -> CLOSING(3, terminal) -> CLOSED(4, terminal)`.
`canTransitionTo` allows any forward or same-step move; a backwards move throws `IllegalConnectionStateTransition` (`ABNC:228-235`).

```mermaid
stateDiagram-v2
    [*] --> UNINITIALIZED: new (Mgr:1204)
    UNINITIALIZED --> READY: initialize() ok (BNPC:189)
    UNINITIALIZED --> CLOSING: initialize() threw -> Mgr close(INTERNAL_ERROR) (Mgr:1221)
    READY --> ACTIVE: Mgr.updateConnectionState(ACTIVE) (Mgr:1225)
    ACTIVE --> CLOSING: close(reason, callOnComplete, endStreamCode) (BNPC:329)
    CLOSING --> CLOSED: teardown finished (BNPC:352)
    CLOSED --> [*]
```

Side effects on transition (`ABNC:253-263`):
* -> ACTIVE: `onActiveStateTransition()` (`BNPC:207-219`): start worker thread, then `Mgr.notifyConnectionActive` -> `BlockNode.onActive`
  (registers as the node's active connection, closes a previous one at block boundary, `BN.java:362-396`).
  Note `Mgr.activeStreamingConnectionRef.set(newConnection)` happens only after this returns (`Mgr:1225-1226`).
* -> terminal: `onTerminalStateTransition()` is a no-op for publisher connections.

Triggers for `close(...)` (all go through `BNPC:309-360`):

| Trigger | Thread | CloseReason (cool-down) | EndStream sent | `callOnComplete` |
|---|---|---|---|---|
| `EndOfStream` TIMEOUT / DUPLICATE_BLOCK / BAD_BLOCK_PROOF / INVALID_REQUEST (`BNSC:366-370`) | gRPC reader | TRANSIENT_END_STREAM_RECEIVED (NONE) | none | true |
| `EndOfStream` any other code incl. SUCCESS, ERROR, PERSISTENCE_FAILED, UNKNOWN (`BNSC:371-375`) | gRPC reader | END_STREAM_RECEIVED (BASIC 15 s) | none | true |
| more than `maxEndOfStreamsAllowed`=5 EOS in `endOfStreamTimeFrame`=30 s, counted per block node across connections (`BNSC:349-363`) | gRPC reader | TOO_MANY_END_STREAM_RESPONSES (EXTENDED 30 s) | none | true |
| 5 consecutive acks slower than 30 s (`BNSC:227-233`) | gRPC reader | BLOCK_NODE_HIGH_LATENCY (BASIC) | TIMEOUT | true |
| `ResendBlock`/`BehindPublisher` for a block older than buffer (`BNSC:426-428`, `487-489`) | gRPC reader | BLOCK_NODE_BEHIND (BASIC) | TOO_FAR_BEHIND | true |
| `ResendBlock`/`BehindPublisher` for a block not in buffer but not older (`BNSC:430`, `491`) | gRPC reader | INTERNAL_ERROR (BASIC) | ERROR | true |
| more than `maxBehindPublishersAllowed`=3 in 30 s (`BNSC:459-469`) | gRPC reader | BLOCK_NODE_BEHIND (BASIC) | RESET | true |
| `onError` (`BNPC:263-282`) | gRPC reader | CONNECTION_ERROR (BASIC) | none | true |
| `onComplete` not self-initiated (`BNPC:285-299`) | gRPC reader | CONNECTION_ERROR (BASIC) | none | true |
| wanted block older than buffer (`BNSC:1199-1206`) | worker | BLOCK_NODE_BEHIND (BASIC) | TOO_FAR_BEHIND | true |
| item or request above hard limit (`BNSC:734-759`, `1018-1029`) | worker | INTERNAL_ERROR (BASIC) | ERROR | true |
| exception from send (`BNSC:1088-1132`, `898-901`) | worker | CONNECTION_ERROR (BASIC) | ERROR | false for `UncheckedIOException` and BlockEnd, true otherwise |
| `opTimeoutMaxAttemptsPerWindow`=3 send timeouts in 60 s (`BNPC:756-766`) | whichever thread sent | TIMEOUT (BASIC) | ERROR | true |
| block boundary reached after `closeAtBlockBoundary(reason)` (`BNSC:685-693`, `933-939`) | worker | the pending reason: PERIODIC_RESET, CONFIG_UPDATE, HIGHER_PRIORITY_FOUND, NEW_CONNECTION (NONE), BUFFER_SATURATION (BASIC) | RESET | true |

Cool-down durations: BASIC `basicNodeCoolDownSeconds`=15, EXTENDED `extendedNodeCoolDownSeconds`=30 (`BN.java:627-631`), applied in
`BlockNode.onCloseSteaming` (`BN.java:508-510`).

### close() sequence (`BNPC:309-360`)

1. Read state; return if terminal.
2. If `endStreamCode != null`: `sendEndStream()` **while still ACTIVE** (`BNPC:321-327`). It goes through `sendRequest` and so blocks
   up to `calculateRequestTimeout` (about 2 s). `isEndStreamSent` is set before the attempt (`BNPC:495`).
   Payload: `earliest_block_number = Buf.getEarliestAvailableBlockNumber()`, `latest_block_number = Buf.getHighestAckedBlockNumber()` (`BNPC:475-483`); both are -1 when unset.
3. CAS `expected -> CLOSING`; if another thread won, return (`BNPC:329-332`). If the other thread already reached CLOSED the CAS helper throws `IllegalConnectionStateTransition` instead (`ABNC:228-235`).
4. `closeRequestClient(callOnComplete)`: `call.completeRequests()` on the I/O executor, bounded by `connectionManagementTimeout`=3 s (`BNPC:409-458`).
5. `client.close()` (socket), then `blockingIoExecutor.shutdown()` + `awaitTermination(5 s)` + `shutdownNow()` (`BNPC:384-402`).
6. state -> CLOSED, then `Mgr.notifyConnectionClosed(this)` (`BNPC:352-353`): clears `Mgr.activeStreamingConnectionRef` by CAS,
   `Buf.notifyBlockNodeDisconnected`, `BlockNode.onClose` (cool-down). Only now can the monitor pick a replacement.
7. `postClose()` logs per-connection counters.

Worst case from "decide to close" to "manager notified": about 2 s + 3 s + 5 s.

## 3. Threading model

| Thread | Created at | Does |
|---|---|---|
| connection monitor (single, in `Mgr`) | `Mgr.start()` | every `connectionMonitorCheckIntervalMillis`=200 ms: `updateConnectionIfNeeded` (`Mgr:549-635`); constructs connections, calls `initialize()` (blocking up to 3 s) and activates them; calls `closeAtBlockBoundary` |
| worker `bn-conn-worker-<id>` (platform daemon thread, one per streaming connection) | `BNSC:149-155` | `ConnectionWorkerLoopTask.run()` (`BNSC:631-669`): the only thread that reads `BlockState` items and builds requests |
| `blockingIoExecutor` (a new `Executors.newVirtualThreadPerTaskExecutor()` per connection, `BlockStreamModule.java:79-83`, `Mgr:1210`) | per task | one virtual thread per `call.sendRequest`, per `completeRequests`, and for client creation. Not a single-writer queue: two callers can have tasks in flight at once |
| gRPC reader (Helidon WebClient executor, `PbjGrpcCall` ctor) | `client.publishBlockStream(this)` | `receiveRepliesLoop` -> `onNext` / `onError` / `onComplete`. All response handling, including `close()` calls made from handlers, runs here |

Shared state between worker and reader: `streamingBlockNumber` (AtomicLong, the only cursor both sides write), `stateRef`,
`closeAtNextBlockBoundary` / `pendingCloseReason` (written by monitor, read by worker only), `requestCallRef`.
Worker-private (not thread safe, never touched elsewhere): `block`, `itemIndex`, `pendingRequestItems`, `pendingRequestBytes`,
`lastSendTimeMillis`, `blockAttemptNumber`.

Write path: `PbjGrpcCall.sendRequest` serializes, compresses (ZSTD by default, `Cfg grpcCompressionType`), and calls
`Http2ClientStream.writeData`, which splits into frames of at most the peer's MAX_FRAME_SIZE (16384 default) and takes the
connection write lock per frame, blocking in `flowControl.blockTillUpdate()` between frames when the window is exhausted
(`Http2ConnectionWriter.splitAndWrite`). There is no per-message lock.

## 4. Stream establishment

```mermaid
sequenceDiagram
    participant Mon as Monitor thread
    participant C as BNSC
    participant IO as I/O executor (vthread)
    participant BN as Block node
    Mon->>C: new(..., initialBlock = BlockNode.wantedBlock())
    Mon->>C: initialize() [synchronized]
    C->>IO: createStreamingClient + publishBlockStream(this)
    IO->>BN: TCP/TLS connect, HTTP/2 HEADERS (hiero-correlation-id)
    IO-->>C: GrpcCall stored in requestCallRef
    Note over C: future.get(connectionManagementTimeout = 3 s)
    C->>C: state READY
    Mon->>C: updateConnectionState(ACTIVE)
    C->>C: startWorkerThread(); Mgr.notifyConnectionActive
    Mon->>Mon: activeStreamingConnectionRef.set(C); old.closeAtBlockBoundary(reason); global cool-down 10 s
```

* `grpcOverallTimeout`=30 s is the Helidon connect timeout and the PBJ read timeout (`BNPC:168-177`, `BlockNodeClientFactory.java:93-103`).
  The effective connect bound is the 3 s future timeout (`BNPC:182-185`).
* There is no in-stream handshake. The start block is `BlockNode.wantedBlock()` = the `nextExpectedBlock` from the last
  server-status call if it is younger than `wantedBlockExpirationMillis`=2000, else -1 (`BN.java:560-575`). With -1 the worker
  starts at `Buf.getLastBlockNumberProduced()` (`BNSC:1175-1184`), i.e. the block currently being produced, not the earliest
  unacknowledged block. The BN then corrects the cursor with SkipBlock / BehindPublisher / ack / EndOfStream(DUPLICATE_BLOCK).
* `autoResetTimestamp = now + streamResetPeriod(24 h) - random[0, streamResetPeriodJitter(30 m))` (`BNSC:179-197`).

## 5. Worker loop (`BNSC:605-1225`)

```
while true:
    if state terminal: break
    shouldSleep = doWork()
    if state terminal: break
    if shouldSleep: Thread.sleep(connectionWorkerSleepDuration = 10 ms)
  catch InterruptedException: re-set interrupt flag, log, continue   (no exit)
  catch Exception: log, continue                                     (no sleep, no exit; Errors are not caught)
```

`doWork()` (`BNSC:678-804`):
1. `recordHeartbeat(now)`.
2. `switchBlockIfNeeded()` (`BNSC:1174-1224`): if cursor is -1, CAS to last produced block. If `block` is not the cursor block,
   load `Buf.getBlockState(cursor)`; if null and cursor < earliest buffered -> `close(BLOCK_NODE_BEHIND, TOO_FAR_BEHIND)`;
   else `resetForBlockStart(false)` (itemIndex=0, pending cleared, attempt=1).
3. If `block == null`: if `closeAtNextBlockBoundary` -> close with RESET; return true (sleep 10 ms, poll again).
4. Drain loop `while ((item = block.bufferedItem(itemIndex)) != null)`:
   * `itemSize = item.size() + streamingRequestItemPaddingBytes(5)`; pending starts at `streamingRequestPaddingBytes(100)`.
   * `itemSize > hardLimit` (default `defaultMessageHardLimitBytes`=131,072,000 unless set per node in block-nodes.json): flush pending, then close INTERNAL_ERROR / EndStream ERROR.
   * `pending + itemSize >= softLimit` (default 2 MiB, `BlockNodeConfiguration.java:17`): flush pending, then start a new request with this item (an item between soft and hard limit travels alone).
   * else append.
   The loop does not re-read `streamingBlockNumber`, so a jump requested by a response is honoured only after the drain ends.
5. `maybeSendPendingRequest()` (`BNSC:829-852`): send if block closed and all items consumed, or if `now - lastSendTimeMillis >= maxRequestDelay(100 ms)`.
6. `maybeAdvanceBlock()` (`BNSC:911-956`): when pending is empty, block closed, all items sent: `sendBlockEnd()` (separate
   `end_of_block` request). On success: if `closeAtNextBlockBoundary` -> close with RESET; else CAS cursor `N -> N+1`
   (fails harmlessly if a response moved it) and `switchBlockIfNeeded()`.
7. Return `block == null || block.itemCount() == itemIndex` (sleep only when caught up).

Latency consequences of the sleep/poll model: there is no signal from the block producer to the worker. A new item waits up to
10 ms to be seen, and for an open block up to `maxRequestDelay` = 100 ms before it is flushed; the block proof and BlockEnd leave
within one poll (10 ms) of `closeBlock`. During catch-up (closed blocks) the loop does not sleep and pipelines whole blocks:
one `block_items` request per 2 MiB plus one `end_of_block` per block, without waiting for any response.

Request building (`trySendPendingRequest`, `BNSC:966-1135`): builds `PublishStreamRequestBytes{block_items}` from the
pre-serialized item bytes, measures the real size, drops trailing items while above the soft limit, closes on hard-limit
breach, then `sendRequest(...)` with `timeout = min(opTimeoutBaseMillis(2000) + (bytes/1024 + 1) * opTimeoutMicrosPerKilobyte(250) / 1000, opTimeoutMaxMillis(30000))` (`BNPC:232-243`); 2 MiB -> about 2.5 s.

`sendRequest` (`BNPC:510-616`): if not ACTIVE or no call -> `CONNECTION_CLOSED`. Otherwise submit `call.sendRequest(req, false)`
to the I/O executor and `future.get(timeout)`. Outcomes:

| Outcome | Result | Worker reaction |
|---|---|---|
| ok | `SUCCESS` | `resetForNextRequest()`; `lastSendTimeMillis = now` |
| `TimeoutException` | `future.cancel(true)`; record timeout; fewer than 3 in 60 s -> `TIMEOUT`; else `close(TIMEOUT, true, ERROR)` -> `TIMEOUT_CLOSE` | on `TIMEOUT`: `resetForBlockStart(true)`: the whole block is re-sent from its header **on the same stream** (`BNSC:1071-1077`, `884-889`) |
| exception while ACTIVE | rethrown as `RuntimeException` | `close(CONNECTION_ERROR, ..., ERROR)` |
| exception / interrupt while not ACTIVE | `FAILURE` / `WAIT_INTERRUPT` | logged, loop continues until terminal |

A "successful send" means the bytes were handed to the socket. There is no application-level confirmation other than the
eventual `BlockAcknowledgement`.

## 6. Response handling (`onNext`, `BNSC:520-567`)

Dropped if state is CLOSED (still processed in CLOSING).

### 6.1 `BlockAcknowledgement{block_number, block_root_hash}` (`BNSC:204-234`, `278-320`)
* BN sends it from `PH.sendAcknowledgement` after verify+persist (`PH:299-310`), after SKIP_AND_ACK (`PH:1125-1133`) and in reply to
  `AcknowledgeOnly` (`PH:501-512`). Semantics: all blocks `<= block_number` are stored.
* CN: `Buf.acknowledgeBlock(n, endpoint)`: per-endpoint watermark `max(current, n)`; with `minAcksRequiredPerBlock`=1 (default)
  the global `highestAckedBlockNumber = max(current, n)` directly (`Buf:531-546`, `updateAcknowledgementHighWatermark`).
  No upper bound check against `lastProducedBlockNumber`; `block_root_hash` is never read anywhere in the streaming package.
* Cursor jump: if `n > streamingBlockNumber` (or `> lastProduced`), `streamingBlockNumber = max(current, n + 1)` (`BNSC:302-319`).
  This is how a CN that lags the network, or one whose blocks the BN got from another publisher, stops re-sending.
* High latency: latency = ack time - time the request containing the proof for exactly block `n` was written
  (`BNSC:160-165`, `BlockNodeStats.java:218-255`). `> highLatencyThreshold(30 s)` `highLatencyEventsBeforeSwitching(5)` times in a row
  -> close HIGH_LATENCY. Evaluated only when an ack arrives.

### 6.2 `EndOfStream{status, block_number, proximate_block_number}` (`BNSC:327-377`)
* `acknowledgeBlocks(block_number, maybeJump=false)`: the BN's last persisted block is fed into the same ack watermark.
* Rate limit, then classification (table in section 2). The connection always closes without sending an EndStream.
* BN sources: `INVALID_REQUEST` empty item set / unparsable header / block above cumulative size ceiling (`PH:423`, `550`, `824`);
  `ERROR` unexpected action or handler exception (`PH:255`, `910`); `DUPLICATE_BLOCK` header more than `duplicateBlockSkipWindow`(5)
  behind last persisted (`LSPM:1113-1122`); `TIMEOUT` stalled ACCEPT holder (`LSPM:836-862`, `MaxFutureBlocksBeforeStalled`=3);
  `BAD_BLOCK_PROOF` / `PERSISTENCE_FAILED` via `handleFailedVerification` / persistence failure paths.
* BN closes its side 10 ms after sending (`PH:96`, `390-413`).

### 6.3 `SkipBlock{block_number}` (`BNSC:383-401`)
* BN: header for a block another handler is already streaming, or one below `nextUnstreamed` (`LSPM:1110`, `1124`, `1180`, `1226`); handler state reset after send (`PH:1093-1106`).
* CN: only if `block_number == streamingBlockNumber`, CAS to `+1`; otherwise ignored. In catch-up mode (pipelined closed
  blocks) the cursor has usually moved on, so skips are ignored and the skipped block has already been uploaded in full.

### 6.4 `ResendBlock{block_number}` (`BNSC:410-433`)
* BN: returned from `endOfBlock` when `blocksToResend` is non-empty (`LSPM:327-351`, `PH:685`, `1139-1166`), i.e. always right
  after this publisher's `end_of_block`.
* CN: if the block is in the buffer, `streamingBlockNumber.set(n)` unconditionally (rewind). The cursor then advances
  `n+1, n+2, ...` from there; there is no "return to where I was". Forward progress is regained only through SkipBlock for
  each intermediate block or an ack-jump. If not in buffer: close TOO_FAR_BEHIND or ERROR.

### 6.5 `BehindPublisher{block_number}` (`BNSC:442-494`)
* BN: header `> nextUnstreamed` (`LSPM:1128`); value is `lastPersisted` (not `nextUnstreamed - 1`) (`PH:874-887`); handler state
  reset; later non-header batches are dropped (`PH:575-585`).
* CN: ignore if within `behindPublisherIgnorePeriod`(5 s) of the previously accepted one (dedupes responses to pipelined
  headers; `BlockNodeStats.java:150-183`); more than 3 in 30 s -> close RESET + BASIC cool-down; else rewind cursor to
  `block_number + 1` if buffered, else close TOO_FAR_BEHIND (older than buffer) or ERROR.

### 6.6 Unknown oneof: metric + warn, nothing else.

## 7. Request kinds CN sends and how BN treats them

| CN request | Built at | BN handling |
|---|---|---|
| `block_items` | `BNSC:973-979` | `PH:530-614`: header -> `getActionForBlock` -> ACCEPT / SKIP / SKIP_AND_ACK / SEND_BEHIND / END_DUPLICATE / END_ERROR. A header for the **same** block number while mid-block does not call `blockIsEnding` (`PH:558`); a fresh queue replaces the old one (`LSPM:306-319`) although earlier batches may already have been forwarded downstream |
| `end_of_block` | `BNSC:859-867` | `PH:648-692`: marks block complete, may answer ResendBlock |
| `end_stream` | `BNPC:468-508` | `PH:617-645`, `703-753`: non-ERROR codes are valid only if `earliest >= 0 && latest >= earliest`; an invalid one is logged and the handler still shuts down, but `TOO_FAR_BEHIND` then skips `notifyTooFarBehind`. For a valid TOO_FAR_BEHIND, BN starts catch-up only if `latest_block_number > lastPersisted` (`PH:936-942`) |
| HTTP/2 END_STREAM (`completeRequests`) | `BNPC:423` | `PH.clientEndStreamReceived` / `onComplete` -> shutdown, mid-block -> `blockIsEnding` -> resend scheduled |
| `acknowledge_only` | observing connection only | `PH:484-523` |

## 8. Block boundary close and periodic reset

`closeAtBlockBoundary(reason)` only sets two atomics (`BNSC:577-587`); the first reason wins. It is acted on solely by the
worker: at `block == null` (`BNSC:685-693`) or right after a successful BlockEnd (`BNSC:933-939`). Callers: periodic reset
(`Mgr:895-911`), replacement by a new connection (`Mgr:1228-1230`), `BlockNode.onActiveStreaming` for a second connection to the
same node (`BN.java:366-374`), config update / terminate (`BN.java:262-268`, `327-330`).

During a switch the new connection is ACTIVE and streaming from its own start block while the old one finishes its current
block, so the two overlap for up to one block. If the old connection's worker is no longer running, the flag is never read.

Monitor stall check (`Mgr:864-885`): compares `lastHeartbeatMillis` with `connectionStallThresholdMillis`=500 and only logs a
warning. It does not close or replace the connection.

## 9. Timers, timeouts and limits (defaults)

| Knob (`blockNode.*` unless noted) | Default | Used at |
|---|---|---|
| `connectionWorkerSleepDuration` | 10 ms | worker poll (`BNSC:654-656`) |
| `maxRequestDelay` | 100 ms | flush of open-block items (`BNSC:840-842`) |
| `operationTimeout.baseMillis` / `microsPerKilobyte` / `maxMillis` | 2000 / 250 / 30000 | per-request send timeout (`BNPC:232-243`) |
| `operationTimeout.maxTimeoutsPerWindow` / `timeoutWindowDuration` | 3 / 60 s | close on repeated timeouts (`BNPC:743-766`) |
| `slowRequestThresholdMillis` | 250 | warn only (`BNPC:589-599`) |
| `connectionManagementTimeout` | 3 s | `initialize()` and `completeRequests()` (`BNPC:182`, `419`) |
| executor `awaitTermination` | 5 s (hard-coded) | `BNPC:387` |
| `grpcOverallTimeout` | 30 s | Helidon connect timeout, PBJ read-poll timeout (PING sent on expiry, reply not checked) |
| `grpcCompressionType` | ZSTD | per-message compression |
| `streamResetPeriod` / `streamResetPeriodJitter` | 24 h / 30 m | `BNSC:179-197` |
| `highLatencyThreshold` / `highLatencyEventsBeforeSwitching` | 30 s / 5 | `BNSC:210-233` |
| `maxEndOfStreamsAllowed` / `endOfStreamTimeFrame` | 5 / 30 s | `BNSC:346-363` |
| `maxBehindPublishersAllowed` / `behindPublisherTimeFrame` / `behindPublisherIgnorePeriod` | 3 / 30 s / 5 s | `BNSC:446-470` |
| `streamingRequestPaddingBytes` / `streamingRequestItemPaddingBytes` | 100 / 5 | size estimate (`BNSC:624-627`, `717`) |
| message soft limit (per node, block-nodes.json) | 2 MiB | `BlockNodeConfiguration.java:17`, `308` |
| `defaultMessageHardLimitBytes` (per node override) | 131,072,000 | `BNSC:734`, `1018` |
| `connectionMonitorCheckIntervalMillis` / `connectionStallThresholdMillis` | 200 / 500 | `Mgr:518`, `870` |
| `globalCoolDownSeconds` / `basicNodeCoolDownSeconds` / `extendedNodeCoolDownSeconds` | 10 / 15 / 30 | `Mgr:1244`, `BN.java:627-631` |
| `wantedBlockExpirationMillis` | 2000 | `BN.java:568-572` |
| `blockStream.buffer.maxBlocks` / `actionStageThreshold` / `actionGracePeriod` / `ackedBlocksToRetain` / `minAcksRequiredPerBlock` | 150 / 50 % / 20 s / 10 / 1 | buffer; drives BUFFER_SATURATION switch and pruning |
| `blockStream.streamMode` / `writerMode` / `blockPeriod` / `maxBlockSizeBytes` | BLOCKS / FILE_AND_GRPC / 2 s / 20,971,520 | back pressure is on only for BLOCKS + GRPC |
| BN `server.maxMessageSizeBytes` | 131,072,000 (min 1,048,576) | per-message limit and per-block cumulative ceiling (`PH:185`, `818`) |
| BN `producer.perHandlerMessageBudget` / `flowControlRefreshIntervalNanos` / `penaltyDurationSeconds` | 100 / 10 ms / 30 | BN parks the handler's `onNext` thread (`PH:233-236`), which shows up on CN as HTTP/2 window exhaustion -> send timeouts |

## 10. Invariants the code relies on

1. Only the worker thread sends `block_items` / `end_of_block`. Not enforced for `end_stream` and `completeRequests`, which are
   sent by whichever thread calls `close()` while the worker may have a write in flight.
2. A timed-out `call.sendRequest` wrote either nothing or the whole message. Not guaranteed: the write is cut per HTTP/2 frame
   and `future.cancel(true)` interrupts it between frames (or closes the socket when the virtual thread is blocked in the socket write).
3. Acks are monotonic and truthful: any `block_number` from any connected BN is accepted as proof of durable storage of all earlier blocks.
4. `BlockState.itemCount()` is `lastIndex + 1` and items become visible in index order (`BlockState.java:160-161`); the proof is the last item and `closeBlock` follows it.
5. The worker thread stays alive for as long as the connection is ACTIVE (it catches `Exception`, not `Throwable`).
6. `streamingBlockNumber` is the single source of truth for "what to send next"; response handlers may move it at any time and the worker reconciles at the top of `doWork` and after BlockEnd.

## 11. Failure paths at a glance

| Failure | What happens | Time to recover (defaults) |
|---|---|---|
| BN process dies, RST received | reader `onError` -> close CONNECTION_ERROR -> BASIC cool-down 15 s on that node; monitor (200 ms) selects another node, or the same one after cool-down | sub-second if another node exists; about 15 s with a single node |
| BN host black-holed (no RST) | sends succeed until the HTTP/2 window (65,535 default) or TCP buffer fills; then 3 send timeouts (about 2 s each) -> close TIMEOUT; teardown adds up to about 10 s before the manager is notified | about 8 to 17 s |
| BN accepts data but never acks (wedged verification/persistence, or dead BN->CN direction) | nothing on the connection reacts; switch happens only when the buffer reaches the action stage (50 % of 150 blocks) and only to a different node | about 150 s plus grace with 2 s blocks; never with a single configured node |
| BN replies `EndOfStream(BAD_BLOCK_PROOF / INVALID_REQUEST / DUPLICATE_BLOCK / TIMEOUT)` | close, no cool-down, reconnect on next monitor tick with `wantedBlock` from status | about 200 ms plus connect; capped by 5 EOS / 30 s -> 30 s cool-down |
| BN behind buffer | EndStream TOO_FAR_BEHIND, BASIC cool-down | BN must backfill from peers |
| worker throws `Error` | thread dies, connection stays ACTIVE; monitor only logs "stalled" | until buffer-saturation switch; the old connection is never closed |
| item above hard limit | close INTERNAL_ERROR; same item fails again on every reconnect | no recovery without config change |
