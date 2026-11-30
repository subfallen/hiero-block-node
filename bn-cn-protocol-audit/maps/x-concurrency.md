# Cross-cutting map: concurrency and thread-safety of the CN <-> BN publish protocol

Scope: CN `BlockNodeConnectionManager`, `BlockNode`, `AbstractBlockNodeConnection`, `BlockNodePublisherConnection`,
`BlockNodeStreamingConnection`, `BlockBufferService`, `BlockState`; BN `PublisherHandler`, `LiveStreamPublisherManager`,
`BlockMessagingFacilityImpl`; plus the transport libraries they sit on (PBJ gRPC 0.14.0, Helidon 4.3.4 HTTP/2 -
read from the sources jars in the local gradle cache, since their locking decides several races).

Citation prefixes: `CN:` = hiero-consensus-node, `BN:` = hiero-block-node. CN streaming path prefix (abbreviated `S/`):
`hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`. BN publisher prefix (abbreviated `P/`):
`block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`.

---

## 1. Thread inventory

### 1.1 Consensus node

| Thread | Created at | Runs | Touches |
|---|---|---|---|
| Handle thread (platform) | platform | `HandleWorkflow.handleRound` -> `BlockBufferService.ensureNewBlocksPermitted()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/workflows/handle/HandleWorkflow.java:319); block item production -> `GrpcBlockItemWriter` -> `BlockBufferService.openBlock/addItem/closeBlock` | `blockBuffer`, `BlockState`, backpressure future |
| `bn-conn-monitor` (1 platform daemon) | CN:S/BlockNodeConnectionManager.java:275 | `ConnectionMonitorTask` loop every `connectionMonitorCheckIntervalMillis` (200 ms) | all manager state; creates/initialises/activates connections; calls `close()` on observers; blocks on status RPCs |
| `bn-conn-worker-<id>` (1 platform daemon per streaming connection) | CN:S/BlockNodeStreamingConnection.java:149-155 | `ConnectionWorkerLoopTask` (640-669), sleeps `connectionWorkerSleepDuration` (10 ms) when idle | worker-private batching state, `streamingBlockNumber`, `BlockState` reads, calls `sendRequest`, may call `close()` |
| Blocking-IO virtual threads | per-connection `Executors.newVirtualThreadPerTaskExecutor()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/BlockStreamModule.java:79-82; a NEW executor per connection, CN:S/BlockNodeConnectionManager.java:1210,1266) | one task per `call.sendRequest`, per pipeline creation, per `completeRequests`; manager-level executor runs status RPC tasks | `GrpcCall` / Helidon stream writes |
| Helidon WebClient executor thread (per gRPC call) | PBJ `PbjGrpcCall` ctor: `grpcClient.getWebClient().executor().submit(this::receiveRepliesLoop)` | `receiveRepliesLoop` -> `pipeline.onNext/onError/onComplete` = `BlockNodeStreamingConnection.onNext` (CN:S/BlockNodeStreamingConnection.java:520) | ack handling, `streamingBlockNumber`, `BlockBufferService.acknowledgeBlock`, may call `close()` |
| Buffer worker (single-thread `ScheduledExecutorService`) | CN:S/BlockBufferService.java:214 | `BufferWorkerTask` every `blockStream.buffer.workerInterval` (1 s): `pruneBuffer`, saturation, backpressure enable/disable, `checkBlockDelays` | `blockBuffer`, `earliestBlockNumber`, `lastPruningResultRef`, backpressure future, `awaitingRecovery` |
| Platform notification threads | platform | `Hedera` status handler -> `manager.shutdown()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/Hedera.java:773,798,1256,1575); `WriteStateToDiskListener` -> `persistBuffer()` | shutdown path, buffer persistence |

### 1.2 Block node

| Thread | Runs | Touches |
|---|---|---|
| Helidon HTTP/2 connection thread (1 virtual per TCP connection) | reads frames, `Http2ServerStream.data()` -> `inboundData.put` (bounded `ArrayBlockingQueue(32)`, Helidon Http2ServerStream:95,277); also RST_STREAM / WINDOW_UPDATE / PING | blocks when the stream thread stops draining |
| Helidon stream thread (1 virtual per publishBlockStream call) | `inboundData.take()` -> PBJ `PbjProtocolHandler.data` -> `PublisherHandler.onNext` (BN:P/PublisherHandler.java:228); also `onComplete`, `clientEndStreamReceived` | handler state, manager maps, `replies.onNext` for Skip/Resend/Behind/EndOfStream |
| `MessageHandler:LiveStreamPublisherManager` (platform, Disruptor BatchEventProcessor) | `handleVerification` / `handlePersisted` (BN:P/LiveStreamPublisherManager.java:478,586) | manager maps; writes acks to EVERY handler's reply pipeline; may shut handlers down |
| ForkJoinPool.commonPool workers | `handlers.values().parallelStream()` in `handlePersisted` (628-632) and `endAllHandlersAndClearTracking` (681-683) | blocking socket writes |
| Queue forwarder (1 virtual thread, `MessagingForwarderTask`, 1504-1639) | drains `queueByBlockMap` in block order into `blockMessaging().sendBlockItems` | `queueByBlockMap`, `blockProofs`, `endBlocksReceived`, `lastForwardedBlockNumber`; the ONLY producer of the block-item ring |
| Manager scheduled executor (virtual, 2..12 threads, 215-224) | `refreshFlowControlSafely` at fixed rate `flowControlRefreshIntervalNanos` (10 ms); delayed `PublisherHandler.shutdown` (10 ms, BN:P/PublisherHandler.java:96,404); publisher-unavailability timeout (300 s) | every handler's `messageBudget`, `HandlerFlowState` |
| `messageForwarder` single-thread executor (BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/BlockMessagingFacilityImpl.java:290,537-546) | serialises all notification publishes onto the notification ring (ring is `ProducerType.SINGLE`, 260-265) | unbounded executor queue in front of a 32-slot ring |
| Other `MessageHandler:*` threads | verification, persistence, subscribers consume the item ring (512 slots, `ProducerType.SINGLE`, 254-259) | gate the forwarder when slow |

---

## 2. CN classes: shared state and guards

### 2.1 `BlockNodeConnectionManager` (CN:S/BlockNodeConnectionManager.java)

| Field | Writers | Readers | Guard |
|---|---|---|---|
| `isConnectionManagerActive` (74) | start/shutdown | monitor loop | AtomicBoolean CAS |
| `activeStreamingConnectionRef` (82) | monitor (`set` at 1226), any closing thread (`compareAndSet(conn,null)` at 463), shutdown | monitor, `hasActiveStreamingConnection()` (freeze path, Hedera.java:1873-1879) | AtomicReference, but the publish at 1226 is NOT conditional on the connection still being alive (finding F4) |
| `activeObservingConnections` (86) | monitor, closing threads (`remove(k,v)`) | monitor | ConcurrentHashMap; insert-before-activate (1280-1285) |
| `nodes` (103) | monitor only (`isConfigUpdated`, `pruneNodes`) | monitor, closing threads (`nodes.get`) | ConcurrentHashMap |
| `globalCoolDownTimestampRef`, `activeConfigRef`, `bufferSaturationRef`, `idealObserversLastAttemptTimestampRef` | monitor only | monitor | Atomics (single writer) |
| `blockingIoExecutorRef` (99) | ctor, start, shutdown (`shutdownNow`) | monitor (`fetchBlockNodeStatus`) | AtomicReference; `get()` at 1416 can return null after shutdown -> NPE caught by loop catch-all (511) |
| `suppressNoisyMonitorLogging`, `latestChanges` | monitor | monitor | volatile |

Monitor tick (`updateConnectionIfNeeded`, 549-635): compute change mask {NO_ACTIVE, CONFIG, BUFFER_ACTION_STAGE,
HIGHER_PRIORITY, AUTO_RESET, OBSERVERS}; if only OBSERVERS -> `refreshObservingConnections`; else
`selectNewStreamingBlockNode(force = NO_ACTIVE, ...)` then observers. Everything the monitor does is synchronous on the
one monitor thread: status RPC batch (`invokeAll`, timeout = `connectionManagementTimeout` 3 s + `blockNodeStatusTimeout`
1 s + 500 ms, per priority group, 1419-1435), `initialize()` (<= 3 s, CN:S/BlockNodePublisherConnection.java:182-185),
observer `close()` (EndStream send <= 2 s + `completeRequests` <= 3 s + `awaitTermination` <= 5 s). A slow BN therefore
stretches a monitor tick to many seconds.

The "stalled connection" check (`checkActiveStreamingConnectionStalled`, 864-885, threshold
`connectionStallThresholdMillis` = 500 ms) only logs a WARN. Nothing closes or replaces a connection whose worker has
stopped heart-beating.

### 2.2 `BlockNode` (CN:S/BlockNode.java)

Per-BN bookkeeping touched by the monitor (`isStreamingCandidate`, `onConfigUpdate`, `onTerminate`, `applyCoolDown`,
`onServerStatusCheck`, `onActive`) and by whichever thread finishes a `close()` (`onClose`). All fields are
Atomic/Concurrent. `onActiveStreaming` (362-396) contains an explicit dead-on-arrival undo (385-395: if the connection is
already CLOSED and CAS(conn,null) wins, undo history + counters). Residual window: `onClose` runs between `getAndSet`
(364) and `connectionHistories.put` (377) -> `onCloseSteaming` sees no history (492) and skips the decrement, then
`onActive` increments (380-381) and the undo CAS at 386 fails because `onClose` already nulled the ref -> both
`*ActiveStreamingConnectionCount` leak +1 and the history entry never gets a close timestamp (never pruned by 448-463).
Cosmetic (metric drift) only.

`applyCoolDown` (585-639): `updateAndGet(max)` then an unconditional `set(newCoolDownTimestamp)` at the end; redundant
but consistent.

### 2.3 Connection state machine (`AbstractBlockNodeConnection.updateConnectionState`, CN:S/AbstractBlockNodeConnection.java:222-266)

```mermaid
stateDiagram-v2
    [*] --> UNINITIALIZED
    UNINITIALIZED --> READY: initialize() ok (monitor thread, waits <=3s on a virtual-thread task)
    READY --> ACTIVE: monitor: updateConnectionState(ACTIVE) -> onActiveStateTransition -> start worker, node.onActive
    UNINITIALIZED --> CLOSING: close() after initialize failure
    READY --> CLOSING: onError/onComplete before activation
    ACTIVE --> CLOSING: close() from worker | response thread | monitor
    CLOSING --> CLOSED: same thread, after closeRequestClient + shutdownClient + shutdownExecutor
    CLOSED --> [*]
```

Rules: `canTransitionTo` = `lifecycleStep <= new.lifecycleStep` (ConnectionState.java) so same-state transitions are
"allowed"; a backwards request THROWS `IllegalConnectionStateTransition` (234), a lost CAS returns false (242-248).
Terminal hooks run on the transitioning thread.

`close(reason, callOnComplete, endStreamCode)` (CN:S/BlockNodePublisherConnection.java:309-360) is the only way out and is
called from three thread classes. Sequence: (1) read state, return if terminal; (2) optionally `sendEndStream` - a
network write through `sendRequest`, up to `operationTimeout.baseMillis` 2 s, performed while still ACTIVE; (3) CAS
observed-state -> CLOSING; (4) `completeRequests` on the IO executor (<= 3 s); (5) `client.close()`; (6)
`blockingIoExecutor.shutdown()` + `awaitTermination(5 s)`; (7) CLOSED; (8) `connectionManager.notifyConnectionClosed`
(clears manager ref by CAS, notifies buffer, `node.onClose`). Because (2) sits between the guard and the CAS, two
closers can both send an EndStream (`isEndStreamSent` is get-then-set, 471/495) and the loser of the CAS either returns
false (state CLOSING) or throws (state already CLOSED) (finding F9).

### 2.4 `BlockNodePublisherConnection.sendRequest` (510-616)

Called by the worker thread (block items, BlockEnd), and by ANY thread that calls `close(..., endStreamCode)` (EndStream).
Each call submits `call.sendRequest(...)` to the per-connection virtual-thread executor and waits
`future.get(timeoutMillis)`; timeout = min(`baseMillis` 2000 + (KB+1) * `microsPerKilobyte` 250 us, `maxMillis` 30000)
(232-243). On `TimeoutException`: `future.cancel(true)` (573, does not wait for the task to stop), then
`handleSendTimeout` (708-777): add to a 60 s window (`timeoutWindowDuration`); if `>= maxTimeoutsPerWindow` (3) ->
`close(TIMEOUT, true, ERROR)` and `TIMEOUT_CLOSE`, else `TIMEOUT` and the worker retries the block from item 0 ON THE
SAME gRPC CALL (CN:S/BlockNodeStreamingConnection.java:1071-1077, 884-889, 1155-1168).

There is no mutex around `call.sendRequest`. PBJ `PbjGrpcCall.sendRequest` builds one buffer and calls
`clientStream.writeData`; Helidon `Http2ConnectionWriter.writeData` -> `splitAndWrite` takes `streamLock` PER FRAME
(`lockedWrite`), and when the peer's flow-control window is short it writes the sendable prefix, then
`flowControl.blockTillUpdate()` (interruptible; throws `Http2Exception(FLOW_CONTROL)` on interrupt or after the
flow-control block timeout). So a gRPC message is atomic on the wire only if (a) it fits one frame (BN advertises
`maxFrameSize` 8 MiB, BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/WebServerHttp2Config.java:30)
and (b) the window is open (BN `initialWindowSize` 8 MiB, :27). Under BN back-pressure neither a cancelled send nor two
concurrent senders are safe (findings F2, F3).

### 2.5 `BlockNodeStreamingConnection` (CN:S/BlockNodeStreamingConnection.java)

Worker-private (no sharing): `pendingRequestItems`, `pendingRequestBytes`, `itemIndex`, `block`, `requestCtr`,
`blockAttemptNumber`, `lastSendTimeMillis` (607-619).

Shared:

| Field | Worker | Response thread | Monitor | Guard |
|---|---|---|---|---|
| `streamingBlockNumber` (67) | CAS advance (944), CAS -1->latest (1178), read (1186) | `updateAndGet(max)` on ack jump (318); CAS on SkipBlock (391); `set` on ResendBlock (417) and BehindPublisher (478) | - | AtomicLong; every worker write is a CAS so a response-thread `set` always wins |
| `closeAtNextBlockBoundary` / `pendingCloseReason` (77,82) | read (685, 933) | - | write (580-586: get, then set flag, then set reason - reason can be read as null -> UNKNOWN) | Atomics, not atomic as a pair |
| connection state | close | close | close (observers; streaming only via closeAtBlockBoundary) | AtomicReference CAS |
| `BlockState` timing fields | write | read | - | volatile |

Worker iteration (`doWork`, 678-804): heartbeat -> `switchBlockIfNeeded` (1174-1224) -> if no block: close if
boundary-close requested, else sleep -> inner loop over `block.bufferedItem(itemIndex)` batching to soft limit (2 MiB
default, `BlockNodeConfiguration.DEFAULT_MESSAGE_SOFT_LIMIT_BYTES`) -> `maybeSendPendingRequest` (flush when block
closed and drained, or `maxRequestDelay` 100 ms elapsed) -> `maybeAdvanceBlock` (when closed+drained: send BlockEnd, then
close-at-boundary or CAS to next block).

Notes on interleavings that are SAFE: SkipBlock/Resend/ack-jump arriving mid-block take effect at the top of the next
`doWork` (the inner while loop does not re-check `streamingBlockNumber`, so a fully buffered closed block is sent to
completion even after a SkipBlock - wasteful, not incorrect). `ResendBlock(N)` while N is the block being streamed is a
no-op (1191-1194: same number -> no reset).

Worker loop error handling (640-664): catches `Exception` (not `Error`), logs, continues; on `InterruptedException`
re-sets the interrupt flag and continues, which makes every later `Thread.sleep` throw immediately (finding F10).

### 2.6 `BlockBufferService` (CN:S/BlockBufferService.java)

| Field | Writers | Readers | Guard |
|---|---|---|---|
| `blockBuffer` (72) | handle thread (`openBlock` put), buffer worker (`pruneBuffer` remove), shutdown (clear) | workers, monitor, response threads | ConcurrentHashMap |
| `earliestBlockNumber` (77) | handle (`updateAndGet(min)`, 369), buffer worker (`set(recomputed)`, after the scan) | everyone | AtomicLong; the worker's blind `set` can overwrite a concurrent `openBlock` (e.g. scan found nothing, block opened meanwhile -> MIN_VALUE until the next 1 s tick). Transient: readers treat it as -1 = "unknown", range checks become permissive |
| `highestAckedBlockNumber` (88) | response threads (`getAndUpdate(max)`, 615) | all | AtomicLong; `prev`/`latest` read non-atomically (615-616) - only affects metrics/duplicate future completion |
| `acknowledgementFutures` (112) | handle/freeze thread registers; response thread completes | - | `synchronized(acknowledgementFuturesLock)`, double-checked (470-485), futures completed OUTSIDE the lock (662-670) - correct |
| `backpressureCompletableFutureRef` (104) | buffer worker (CAS loop 1343-1372; `complete(true)` 1324-1330), shutdown | handle thread blocks on `cf.get()` with NO timeout (727-745) | AtomicReference; no lost wake-up (a new future is only created when the old is done) |
| `bufferSizeInBytes` (148) | handle (add), buffer worker (subtract block size on prune) | prune | LongAdder; add (399) precedes `addSerializedItem`, prune subtracts `block.sizeBytes()` snapshot -> can drift upward if an acked-but-still-open block is pruned mid-append. Only feeds `maxBytesExceeded` for acked blocks |
| `awaitingRecovery` (130) | buffer worker, shutdown | buffer worker | plain boolean (single effective writer) |
| `execSvc` (97) | start | shutdown | plain field |
| `highestAcknowledgementByBlockNode` (157) | response threads | response threads | ConcurrentHashMap of Atomics |

Backpressure only exists when `streamMode == BLOCKS && writerMode == GRPC` (`isBackpressureEnabled`,
BlockStreamingBase); default `writerMode` is `FILE_AND_GRPC`, in which case unacked blocks are pruned when the buffer is
over `maxBlocks` 150 / `maxBytes` 15g (958-982). Saturation: action stage at `actionStageThreshold` 50 %, back-pressure
released at `recoveryThreshold` 85 %.

Buffer worker robustness: `BufferWorkerTask.run` (1407-1425) catches `RuntimeException` and reschedules in `finally`, so
the chain survives; the handle thread's release therefore depends on this one thread plus an ack arriving.

Shutdown (222-252): persist, `execSvc.shutdownNow()`, clear buffer, complete backpressure, reset counters, fail ack
futures. The manager's `shutdown()` (CN:S/BlockNodeConnectionManager.java:214-240) calls this BEFORE asking the streaming
connection to close, and only asks it to close "at the next block boundary" (`BlockNode.onTerminate` ->
`closeStreamingConnection` -> `closeAtBlockBoundary`, CN:S/BlockNode.java:282-294,327-330) (finding F6).

### 2.7 `BlockState` (CN:S/BlockState.java)

Single-producer assumption: `addSerializedItem` does `index = itemIndex.incrementAndGet(); bufferedItems.put(index, ...)`
(160-161) so `itemCount()` (341) can be ahead of the map by one; the worker tolerates that because it stops at the
first missing index and only treats the block as finished when `isClosed() && itemCount() == itemIndex` (914), and
`closeBlock` is issued by the producer after its last put. `closedTimestamp`, timing fields are volatile. The
closed-check in `addSerializedItem` (156) is check-then-act but producer-only.

---

## 3. BN classes: shared state and guards

### 3.1 `PublisherHandler` (BN:P/PublisherHandler.java)

| Field | Stream thread | Manager notification thread / FJP | Scheduler | Guard |
|---|---|---|---|---|
| `messageBudget` (124) | read in park loop (233-236), `decrementAndGet` (241) | `set(MIN_VALUE)` on delayed shutdown (402) | refresh CAS (280-282), `clearMessageBudget` set(0) (286-288), `set(1)` in `shutdown` (963) | AtomicLong; check-then-decrement is not atomic (a decrement of MIN_VALUE wraps to MAX_VALUE - harmless because shutdown follows) |
| `isActive` (118) | read (242) | `scheduleShutdown` set(false) (386) | - | AtomicBoolean; NOT cleared on the `immediate=true` path (373-376 -> 398-404) |
| `shutdownActive` (119) | get/set (391/397) | get/set | - | AtomicBoolean used as get-then-set, not CAS (finding F8) |
| `currentStreamingBlockNumber`, `currentBlockQueue`, `blockAction`, `currentBlockBytes` | read/write | `resetState()` (950-955) from `checkMidBlockAndShutdown` on foreign threads | - | Atomics/volatile; `handleAccept` (811-826) can NPE on `currentBlockQueue.get().offer` after a foreign reset - caught at 251 |
| `unacknowledgedStreamedBlocks` (116) | add (671) | `headSet().clear()` (308), `remove` (352) | - | ConcurrentSkipListSet |
| `replies` pipeline | Skip/Resend/Behind/EndOfStream/ack | acks (`sendAcknowledgement`), EndOfStream | `onComplete`/`closeConnection` | none; PBJ `onNext` writes one DATA frame via Helidon `streamWriter.writeData` (per-frame lock) - responses are far below one frame so they do not interleave unless the client's window is exhausted |

Handler lifecycle:

```mermaid
stateDiagram-v2
    [*] --> Running: addHandler (budget = perHandlerMessageBudget 100)
    Running --> Parked: budget <= 0 (exhausted | aggregate clear | penalty -1)
    Parked --> Running: refresh task CAS(snapshot, 100)
    Running --> EndPending: manager endStreamWithCode(code, immediate=false) -> isActive=false
    EndPending --> ShutdownScheduled: next onNext -> checkMidBlockAndShutdown(delay)
    Running --> ShutdownScheduled: own endStreamWithCode(code, immediate=true): EndOfStream sent, budget=MIN_VALUE, shutdown in 10 ms
    Running --> Closed: onComplete / clientEndStreamReceived / failed reply write -> shutdown() inline
    ShutdownScheduled --> Closed: scheduler: removeHandler, replies.onComplete, budget=1, closeConnection
    Closed --> [*]
```

`onNext` (228-261) parks the Helidon stream thread in a `parkNanos(flowControlRefreshIntervalNanos)` loop while
`messageBudget <= 0`. While parked the stream's 32-frame inbound queue fills, after which the connection thread blocks in
`inboundData.put` and stops reading the socket: back-pressure reaches the CN as an exhausted HTTP/2 window / full TCP
buffer -> CN `sendRequest` timeouts (section 2.4). A parked handler can only be released by (a) the refresh task, or (b)
`shutdown()`.

### 3.2 `LiveStreamPublisherManager` (BN:P/LiveStreamPublisherManager.java)

State (all concurrent collections / atomics, no common lock): `handlers` (99), `queueByBlockMap` (101),
`activeStreamHandlerByBlock` (171), `blockProofs` (152), `endBlocksReceived` (153), `blocksToResend` (154),
`activeResendBlocks` (161), `persistedAheadOfAck` (160), `nextUnstreamedBlockNumber` (147), `lastPersistedBlockNumber`
(148), `lastForwardedBlockNumber` (146), `latestAckedBlock` (166), `resetIsActive` (108, spin-wait gate with 10 us parks,
255-262), `handlerFlowState` (163; plain-int fields mutated only by the non-overlapping fixed-rate refresh task).

Block admission (`getActionForBlock`, 286-303 -> `getActionForHeader`, 1099-1130): one winner per block via
`nextUnstreamedBlockNumber.compareAndSet(N, N+1)` (`resolveActionForHeader`, 1220-1228) or `blocksToResend.remove(N)`
(1102). Losers get SKIP / SKIP_AND_ACK (within `duplicateBlockSkipWindow` 5 of last persisted) / END_DUPLICATE /
SEND_BEHIND. A handler no longer in `handlers` always gets END_ERROR (289-302).

Check-then-act seams (all narrow, all self-healing through the resend path):
- winner returns ACCEPT (CAS done) but has not yet run `registerQueueForBlock` (306-319): the forwarder's
  `determineCurrentBlockNumber` (1609-1630) picks `queueByBlockMap.firstEntry()` and can start N+1 before N. The BN
  already tolerates out-of-order forwarding (resends), so this only costs ordering for live subscribers.
- foreign-thread `checkMidBlockAndShutdown` (`blockIsEnding` + `resetState`) racing the stream thread between
  `getActionForBlock` and `registerQueueForBlock` re-registers a queue for a handler that is being removed; recovered by
  the stall path after `MaxFutureBlocksBeforeStalled` (3) later blocks complete (836-864).

Stall detection (`checkForStalledHandlers`, 836-864) is event-driven only: it runs from `endOfBlock` (342) and
`handlePersisted` (592). There is no timer; if no other publisher completes later blocks, a silent ACCEPT winner is
never timed out by the manager.

Ack fan-out (`handlePersisted`, 586-656): on the single `MessageHandler:LiveStreamPublisherManager` thread;
`handlers.values().parallelStream().unordered().forEach(h -> h.sendAcknowledgement(...))` (628-632) performs blocking
socket writes on the caller plus ForkJoinPool.commonPool, and does not return until the slowest write returns (bounded
by Helidon `flowControlTimeout` 10 s when a publisher's receive window is exhausted). While it is blocked the
notification ring (32 slots) backs up behind the unbounded `messageForwarder` queue (finding F7).

Flow control (`refreshFlowControl`, 1394-1484), every 10 ms:
1. tumbling penalty reset every `penaltyResetIntervalSeconds` 3600;
2. snapshot budgets; `totalConsumed = sum(min(perHandlerBudget, max(0, perHandlerBudget - budget)))` (1415-1422);
3. if `totalConsumed >= totalMessageBudgetPerInterval` (1000): set every positive budget to 0 and RETURN without
   refreshing anyone (1425-1441);
4. else per handler: streak/penalty accounting, then `CAS(snapshot -> 100)` or `CAS(snapshot -> -1)` when penalised
   (1444-1483). A CAS that loses to a concurrent decrement skips that handler's refill for the interval.

Step 3 is not self-clearing: a budget of 0 (or -1 penalised, or MIN_VALUE shutting down) counts as a full 100 consumed
in the next evaluation, and step 4 - the only code that raises a budget or ends a penalty - is skipped (finding F1).

Forwarder (`MessagingForwarderTask.call`, 1516-1607): single consumer of `queueByBlockMap`; holds the proof item back in
`blockProofs` until `endBlocksReceived` contains the block, then removes the queue and publishes the proof with
`endOfBlock=true`. `waitForDataReady` (1246-1255) is a 5 ms timed `Condition.await` that swallows `InterruptedException`,
and the loop has no interrupt/stop check, so `Future.cancel(true)` in `shutdown()` (413-416) marks the future done while
the thread keeps polling (shutdown-only hygiene issue). The forwarder is restarted from `closeBlock` (373-378) and from
the 10 ms refresh timer when work is pending (1379-1381).

### 3.3 `BlockMessagingFacilityImpl`

Item ring: 512 slots, `ProducerType.SINGLE`, published directly by the caller (`sendBlockItems`, 414-427) - correct only
because the publisher forwarder is the single production caller (verified by grep: only
LiveStreamPublisherManager.java:1637 outside tests). Notification ring: 32 slots, `ProducerType.SINGLE`, made safe by
funnelling every publish through the single-thread `messageForwarder` (537-546). Gating handlers apply back-pressure to
the producer: a slow verification/persistence handler blocks the publisher forwarder in `publishEvent`, the per-block
deques grow (bounded per block by `maxMessageSizeBytes` 131,072,000, BN:P/PublisherHandler.java:818), and handlers keep
accepting.

---

## 4. End-to-end timing knobs referenced above

| Knob | Default | Where |
|---|---|---|
| CN `blockNode.connectionMonitorCheckIntervalMillis` | 200 | CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:75 |
| CN `connectionStallThresholdMillis` (log only) | 500 | :76 |
| CN `connectionWorkerSleepDuration` / `maxRequestDelay` | 10 ms / 100 ms | :68-69 |
| CN `connectionManagementTimeout` / `blockNodeStatusTimeout` / `grpcOverallTimeout` | 3 s / 1 s / 30 s | :70,73,67 |
| CN `operationTimeout.baseMillis` / `microsPerKilobyte` / `maxMillis` / `maxTimeoutsPerWindow` / `timeoutWindowDuration` | 2000 / 250 / 30000 / 3 / 60 s | :84-88 |
| CN `globalCoolDownSeconds` / `basicNodeCoolDownSeconds` / `extendedNodeCoolDownSeconds` | 10 / 15 / 30 | :77-79 |
| CN `streamResetPeriod` / jitter | 24 h / 30 m | :63-64 |
| CN `highLatencyThreshold` / `highLatencyEventsBeforeSwitching` | 30 s / 5 | :65-66 |
| CN buffer `maxBlocks` / `maxBytes` / `workerInterval` / `actionStageThreshold` / `recoveryThreshold` / `ackedBlocksToRetain` / `minAcksRequiredPerBlock` | 150 / 15g / 1 s / 50 / 85 / 10 / 1 | CN:.../BlockBufferConfig.java:52-62 |
| CN `blockStream.streamMode` / `writerMode` / `blockPeriod` | BLOCKS / FILE_AND_GRPC / 2 s | CN:.../BlockStreamConfig.java:42-54 |
| BN `producer.perHandlerMessageBudget` / `totalMessageBudgetPerInterval` / `flowControlRefreshIntervalNanos` | 100 / 1000 / 10,000,000 | BN:P/PublisherConfig.java:53-55 |
| BN `producer.consecutiveFullBudgetIntervalsForPenalty` / `penaltyDurationSeconds` / `penaltyResetIntervalSeconds` | 15 / 30 / 3600 | :56-58 |
| BN `producer.MaxFutureBlocksBeforeStalled` / `staleResendPruneBuffer` / `duplicateBlockSkipWindow` / `publisherUnavailabilityTimeout` | 3 / 100 / 5 / 300 s | :50-52,59 |
| BN HTTP/2 `flowControlTimeout` / `initialWindowSize` / `maxFrameSize` | 10 s / 8 MiB / 8 MiB | BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/WebServerHttp2Config.java:26-30 |
| BN messaging `blockItemQueueSize` / `blockNotificationQueueSize` | 512 / 32 | BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/MessagingConfig.java:24-25 |
| BN handler shutdown delay | 10 ms (constant) | BN:P/PublisherHandler.java:96 |

---

## 5. Key sequences

### 5.1 Send timeout under BN back-pressure (finding F2)

```mermaid
sequenceDiagram
    participant W as CN worker thread
    participant V as CN virtual send task
    participant H2 as HTTP/2 stream (Helidon)
    participant BN as BN stream thread
    Note over BN: parked in onNext (budget <= 0), inbound queue full, no WINDOW_UPDATE
    W->>V: submit call.sendRequest(items M1)
    V->>H2: DATA (prefix of M1 that fits the window)
    V-->>V: blockTillUpdate() waiting for window
    W-->>W: future.get(2 s + size) times out
    W->>V: future.cancel(true) (interrupt, not awaited)
    V-->>V: Http2Exception FLOW_CONTROL, M1 left truncated on the stream
    W->>W: status TIMEOUT (1st of 3) -> resetForBlockStart(retry)
    W->>V: submit call.sendRequest(header batch M2) on the SAME call
    V->>H2: DATA (M2 bytes)
    Note over BN: deframer consumes M2 bytes as the tail of M1 -> garbage message, then mis-framed length prefix
    BN-->>W: parse failure -> stream error / EndOfStream
```

### 5.2 BN aggregate budget trap (finding F1)

```mermaid
sequenceDiagram
    participant R as refresh task (10 ms)
    participant Hs as N >= 10 handlers
    R->>Hs: tick k: totalConsumed >= 1000 -> clear all positive budgets to 0, return
    Note over Hs: every onNext now parks
    R->>Hs: tick k+1: each budget 0 => consumed 100 each => N*100 >= 1000 -> return again
    R->>Hs: tick k+2 ... forever (step 4, the only refill/penalty-expiry code, never runs)
```

### 5.3 CN activation publish order (finding F4)

```mermaid
sequenceDiagram
    participant M as bn-conn-monitor
    participant C as new connection
    participant X as worker/response thread
    M->>C: updateConnectionState(ACTIVE) -> start worker, node.onActive
    X->>C: close(...) completes -> notifyConnectionClosed: activeRef.compareAndSet(C, null) fails (ref != C yet)
    M->>M: activeStreamingConnectionRef.set(C)  (C is CLOSED)
    Note over M: isMissingActiveStreamingConnection == false from now on
```

---

## 6. Findings index (details in the structured output)

F1 BN aggregate flow-control limit is a one-way trap. F2 CN retries on the same gRPC call after cancelling a
partially written send. F3 CN has multiple unsynchronised writers on one gRPC call (EndStream / completeRequests vs
worker). F4 CN publishes the active connection after activation without a liveness re-check. F5 CN stall detection is
log-only; a dead-but-referenced connection is only replaced at buffer action stage. F6 CN shutdown defers the streaming
close to a block boundary that can no longer occur. F7 BN ack fan-out does blocking I/O on the notification thread and
the common pool. F8 BN handler shutdown guard is get-then-set and `isActive` is not cleared on the immediate path.
F9 CN `close()` guard is not atomic (duplicate EndStream, IllegalConnectionStateTransition escaping). F10 CN monitor and
worker loops re-assert the interrupt flag and keep looping. F11 CN per-node connection counters can leak on an
onActive/onClose interleaving.
