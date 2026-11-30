# X-LIVENESS: end-to-end liveness and back pressure, CN <-> BN

Scope: can a remote, independently operated block node (BN) or a network condition slow or stop a consensus node (CN),
and can that become network-wide? Everything below was read from production code at BN HEAD 232ca055 and CN HEAD 5c0d5a8c.
Paths: `CN:` = hiero-consensus-node, `BN:` = hiero-block-node. `S/` abbreviates
`CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`, `P/` abbreviates
`BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`.

Things I did NOT verify by reading code and state as inference are marked (inferred).

---------------------------------------------------------------------------------------------------------------------

## 1. The one fact that decides everything: writerMode

`BlockStreamingBase.isBackpressureEnabled()` (S/BlockStreamingBase.java:79-82):

```java
return config.streamMode() == StreamMode.BLOCKS && config.writerMode() == BlockStreamWriterMode.GRPC;
```

| blockStream.writerMode | default? | BN can stall the CN? | what happens to unacked blocks when buffer is full |
|---|---|---|---|
| `FILE_AND_GRPC` | yes (CN:hedera-node/hedera-config/.../BlockStreamConfig.java, `writerMode` default) | No. Buffer never blocks handle. | Oldest unacked blocks are **dropped from memory** (S/BlockBufferService.java:958-982), TRACE log only. Blocks stay in `.blk.gz` files on CN disk, but the streaming client cannot read them back. |
| `GRPC` | no | **Yes, unboundedly.** `HandleWorkflow.handleRound` blocks on a future with no timeout. | Never dropped; handle thread parks until acks arrive. |
| `FILE` | no | No streaming at all (`streamToBlockNodes()` false). | n/a |

So "streamMode=BLOCKS" by itself does not couple consensus to BNs. `streamMode=BLOCKS` **and** `writerMode=GRPC` does,
and that coupling has no upper bound. Defaults: `streamMode=BLOCKS`, `writerMode=FILE_AND_GRPC`.

---------------------------------------------------------------------------------------------------------------------

## 2. Components on the liveness path

### CN side

| Component | Role in liveness | Thread |
|---|---|---|
| `HandleWorkflow.handleRound` (CN:hedera-node/hedera-app/.../workflows/handle/HandleWorkflow.java:319) | Calls `blockBufferService.ensureNewBlocksPermitted()` as the first statement of every round. The only place a BN can stop consensus handling. | platform transaction-handler thread |
| `BlockBufferService` (S/BlockBufferService.java) | In-memory `ConcurrentHashMap<Long, BlockState>`; ack watermark; prune + saturation + back pressure decision every `workerInterval`. | single `ScheduledExecutorService` (line 214) |
| `BlockNodeConnectionManager` (S/BlockNodeConnectionManager.java) | One active streaming connection for the whole CN (`activeStreamingConnectionRef`); selection, failover, cool downs. | daemon thread `bn-conn-monitor`, loop every `connectionMonitorCheckIntervalMillis` (504-527) |
| `BlockNodeStreamingConnection` | Worker loop pulls items from `BlockState` and sends; handles Ack / Skip / Resend / Behind / EndOfStream. | daemon `bn-conn-worker-<id>` + PBJ receive loop thread for `onNext` |
| `BlockNodePublisherConnection.sendRequest` (S/BlockNodePublisherConnection.java:510-616) | Each send is submitted to a virtual-thread executor and awaited with a per-request timeout. | virtual thread per send (`Executors::newVirtualThreadPerTaskExecutor`, CN:.../blocks/BlockStreamModule.java:79-82) |
| `BlockNode` (S/BlockNode.java) | Per-endpoint state: cool down timestamp, last `wantedBlock` from status RPC (valid `wantedBlockExpirationMillis`). | - |
| `BlockStreamManagerImpl` | Produces blocks; a block is *closed* in the buffer only when its proof is written (`finishProofWithSignature` -> `writer.closeCompleteBlock()`, CN:.../blocks/impl/BlockStreamManagerImpl.java:1524). | handle thread + ForkJoinPool for signature callback |
| Platform `HealthMonitor` + `PlatformHealthRule` | Turns a blocked handle thread into "stop creating events" after `maximumPermissibleUnhealthyDuration`=1s (CN:platform-sdk/consensus-event-creator/.../EventCreationConfig.java:44; rule at .../impl/rules/PlatformHealthRule.java). | platform |

### BN side

| Component | Role in liveness |
|---|---|
| `PublisherHandler` (P/PublisherHandler.java) | One per CN stream. `onNext` runs on the PBJ delivery thread and **parks that thread** while `messageBudget <= 0` (228-241) - this is the only BN->CN flow control, implemented by not reading. |
| `LiveStreamPublisherManager` (P/LiveStreamPublisherManager.java) | Decides ACCEPT / SKIP / SKIP_AND_ACK / SEND_BEHIND / END_DUPLICATE per header (1099-1130); forwards exactly one block at a time in order to the messaging ring (`MessagingForwarderTask`, 1504-1639); sends acks only from `handlePersisted` (586-656). |
| Messaging facility | LMAX ring, `blockItemQueueSize`=512, `blockNotificationQueueSize`=32, wait strategy BLOCKING (BN:block-node/facility-messaging/.../MessagingConfig.java:43-46). `sendBlockItems` blocks the forwarder when full (BlockMessagingFacilityImpl.java:414-415). |
| Verification + persistence plugins | Ack is produced only after verified **and** persisted. Verification failure classes map to stream actions (P/LiveStreamPublisherManager.java:535-561). |
| Backfill (BN:block-node/backfill) | Fills gaps from peer BNs; `scanInterval`=60000 ms, `greedy`=true, `blockNodeSourcesPath`="" (so off unless configured). On-demand trigger is `NewestBlockKnownToNetworkNotification` (BackfillPlugin.java:686-706). |
| cloud-storage-download (new in HEAD) | Recovers missing blocks from the CN upload bucket; the only path when no BN holds a block. Not audited in depth here. |

---------------------------------------------------------------------------------------------------------------------

## 3. Config knobs that set the time budget (actual defaults)

CN `blockStream.buffer.*` (CN:hedera-node/hedera-config/.../BlockBufferConfig.java):

| knob | default | meaning |
|---|---|---|
| maxBlocks | 150 | unacked-block saturation limit. At `blockStream.blockPeriod`=2s this is ~300 s of blocks. |
| maxBytes | 15g | unacked-bytes saturation limit (in JVM heap). |
| maxInProgressBlocks | 5 | unclosed (proof-pending) blocks, excluding the newest. `>=5` is "saturated". |
| workerInterval | 1s | prune / saturation check cadence. |
| actionStageThreshold | 50.0 | % at which the connection manager starts switching BNs (75 blocks ~150 s). |
| recoveryThreshold | 85.0 | back pressure is released only when max saturation <= 85% (<=127 unacked). |
| actionGracePeriod | 20s | **not referenced anywhere in production code** (dead knob). |
| ackedBlocksToRetain | 10 | soft retention of acked blocks. |
| minAcksRequiredPerBlock | 1 | 1 => no observer connections; one BN's ack is "acknowledged". |
| isBufferPersistenceEnabled / bufferDirectory | true / /opt/hgcapp/blockStreams/buffer | closed+unacked blocks persisted on state-saved-to-disk notification and on shutdown only (S/BlockBufferService.java:857-886; CN:.../state/listeners/WriteStateToDiskListener.java:61). |

CN `blockNode.*` (CN:.../BlockNodeConnectionConfig.java):

| knob | default | meaning |
|---|---|---|
| connectionMonitorCheckIntervalMillis | 200 | monitor loop period |
| connectionStallThresholdMillis | 500 | worker heartbeat staleness; **log only** (S/BlockNodeConnectionManager.java:864-885) |
| connectionManagementTimeout | 3s | pipeline create / close |
| blockNodeStatusTimeout | 1s | serverStatus RPC; batch timeout = 3s + 1s + 500 ms per priority group (1419) |
| operationTimeout.baseMillis / microsPerKilobyte / maxMillis | 2000 / 250 / 30000 | per-send timeout = 2 s + 0.25 ms/KB, capped 30 s |
| operationTimeout.maxTimeoutsPerWindow / timeoutWindowDuration | 3 / 60s | third send timeout in 60 s closes with TIMEOUT |
| grpcOverallTimeout | 30s | used as HTTP connect timeout and PBJ `readTimeout` (S/BlockNodeClientFactory.java) |
| highLatencyThreshold / highLatencyEventsBeforeSwitching | 30s / 5 | evaluated **only when an ack arrives** |
| maxEndOfStreamsAllowed / endOfStreamTimeFrame | 5 / 30s | more than 5 EoS in 30 s => EXTENDED cool down |
| maxBehindPublishersAllowed / behindPublisherTimeFrame / behindPublisherIgnorePeriod | 3 / 30s / 5s | more than 3 Behind in 30 s => close BLOCK_NODE_BEHIND |
| globalCoolDownSeconds | 10 | min gap between non-forced switches |
| basicNodeCoolDownSeconds / extendedNodeCoolDownSeconds | 15 / 30 | per-BN cool down, fixed, no jitter, no growth |
| numBlocksBehindLowThreshold / HighThreshold | 20.0 / 35.0 (% of maxBlocks => 30 / 53 blocks) | out-of-range BN: <30 behind = **no** cool down, 30..52 = 15 s, >=53 = 30 s (S/BlockNode.java:608-631) |
| wantedBlockExpirationMillis | 2000 | validity of the status-RPC `nextExpectedBlock` used as the start block |
| maxRequestDelay / connectionWorkerSleepDuration | 100ms / 10ms | batching delay / idle sleep of worker |
| streamResetPeriod / Jitter | 24h / 30m | periodic reconnect |
| maxObserverIdleSeconds | 30 | idle-ack timeout, **observer connections only** |

Other: `hedera.nowFrozenWriteTimeout`=60s bounds the freeze-round wait for BN acks (CN:.../Hedera.java:1799-1833).
`tss.useDeterministicHintsSignatures`=false (partial signatures are incorporated at pre-handle, so signing does not
need the handle thread).

BN `producer.*` (P/PublisherConfig.java): `perHandlerMessageBudget`=100 and `totalMessageBudgetPerInterval`=1000 per
`flowControlRefreshIntervalNanos`=10 ms; `consecutiveFullBudgetIntervalsForPenalty`=15; `penaltyDurationSeconds`=30
(multiplied by penalty count); `MaxFutureBlocksBeforeStalled`=3; `staleResendPruneBuffer`=100;
`duplicateBlockSkipWindow`=5; `publisherUnavailabilityTimeout`=300 s.

---------------------------------------------------------------------------------------------------------------------

## 4. State machines

### 4.1 Buffer saturation / back pressure (S/BlockBufferService.java:1186-1288)

Evaluated once per `workerInterval`. Saturation = max of three facets: unacked block count / maxBlocks, unacked bytes /
maxBytes, in-progress blocks / maxInProgressBlocks. `isSaturated` = any facet `current >= maxAllowed`
(S/BlockBufferSaturationInfo.java:37-41,60-62).

```mermaid
stateDiagram-v2
    [*] --> Healthy
    Healthy --> ActionStage: max saturation >= 50%
    ActionStage --> Healthy: < 50%
    ActionStage --> Saturated: any facet at 100%
    Healthy --> Saturated: any facet at 100%
    Saturated --> Recovering: not saturated but > 85%
    Recovering --> Saturated: saturated again
    Recovering --> Healthy: <= 85%  (future completed, handle thread released)
    Saturated --> Healthy: <= 85% in one tick
    note right of Saturated
      writerMode=GRPC: enableBackPressure() installs an
      uncompleted CompletableFuture; HandleWorkflow.handleRound
      blocks in cf.get() with NO timeout (722-746).
      writerMode=FILE_AND_GRPC: enableBackPressure() is a no-op
      (1339-1341); pruneBuffer() drops unacked blocks instead.
    end note
```

Notes:
- ActionStage does nothing inside the buffer. The connection manager reads `latestBufferSaturationInfo()` and treats
  "unacked blocks or unacked bytes at action stage and not decreasing" as a reason to switch BN
  (S/BlockNodeConnectionManager.java:788-827). In-progress saturation is deliberately ignored for switching, but it
  **does** count for back pressure.
- `disableBackPressureIfRecovered` returns immediately when `!isBackpressureEnabled()` (1297-1301), so a config change
  away from GRPC while the future is pending never completes it. Only `shutdown()` does (238).

### 4.2 Streaming connection (S/ConnectionState.java, S/BlockNodePublisherConnection.java)

`UNINITIALIZED -> READY` (`initialize()`, pipeline created within 3 s) `-> ACTIVE` (worker thread started, manager
notified) `-> CLOSING -> CLOSED`. Close reasons and the BN cool down they cause (S/CloseReason.java):

| trigger | CloseReason | cool down |
|---|---|---|
| gRPC `onError`, unexpected `onComplete`, send exception | CONNECTION_ERROR | 15 s |
| 3rd send timeout in 60 s | TIMEOUT | 15 s |
| EndOfStream code TIMEOUT / DUPLICATE_BLOCK / BAD_BLOCK_PROOF / INVALID_REQUEST | TRANSIENT_END_STREAM_RECEIVED | none |
| any other EndOfStream code (ERROR, PERSISTENCE_FAILED, BEHIND, SUCCESS, UNKNOWN) | END_STREAM_RECEIVED | 15 s |
| more than 5 EndOfStream in 30 s | TOO_MANY_END_STREAM_RESPONSES | 30 s |
| more than 3 BehindPublisher in 30 s, or requested block below buffer | BLOCK_NODE_BEHIND | 15 s |
| 5 consecutive acks slower than 30 s after proof send | BLOCK_NODE_HIGH_LATENCY | 15 s |
| buffer at action stage and another candidate found | BUFFER_SATURATION (at block boundary) | 15 s |
| higher-priority BN found, periodic reset, config update | (at block boundary) | none |

There is **no** transition for "sent data, received nothing for N seconds" on a streaming connection.

### 4.3 Connection monitor loop (S/BlockNodeConnectionManager.java:549-624)

Every 200 ms compute a bit mask: NO_ACTIVE_CONNECTION, UPDATED_CONFIG, BUFFER_ACTION_STAGE, HIGHER_PRIORITY_CONNECTION,
AUTO_RESET, OBSERVERS_CHANGED. Any bit other than observers-only calls `selectNewStreamingBlockNode(force = NO_ACTIVE)`:

1. unless forced, return if inside `globalCoolDown` (10 s after the last successful switch);
2. candidates = nodes with `isStreamingCandidate()` = not terminated, not in cool down, **no active streaming
   connection** (S/BlockNode.java:238-240) - so the currently connected BN is never a candidate;
3. group by priority; for each group in order, call serverStatus on all members in parallel (4.5 s batch timeout);
   unreachable => 15 s cool down; `nextExpectedBlock < earliestBufferedBlock` => out of range, not a candidate;
4. pick random among in-range candidates of the best priority group; else the lowest "ahead" candidate;
5. create a new connection starting at the BN's `wantedBlock`, make it active, then ask the old one to close at the
   next block boundary.

Consequence: the old connection is only ever closed by this path **after** a replacement is established. With a single
configured BN, or when every other BN is unreachable / cooling / out of range, a non-progressing connection stays.

### 4.4 BN header decision (P/LiveStreamPublisherManager.java:1099-1130)

For header of block `b`, with `p = lastPersisted`, `n = nextUnstreamed`:

| condition | action | wire response |
|---|---|---|
| `b` in `blocksToResend` (first handler wins) | ACCEPT | - |
| `b <= p` and `p - b <= 5` | SKIP_AND_ACK | SkipBlock + BlockAcknowledgement(p) |
| `b <= p` and further behind | END_DUPLICATE | EndOfStream(DUPLICATE_BLOCK) |
| `p < b < n` | SKIP | SkipBlock |
| `b == n` (CAS winner) | ACCEPT | - |
| `b > n` | SEND_BEHIND | BehindPublisher(p) |

A BN never accepts a block past a gap. Catching up must come from a publisher that still buffers `p+1`, from backfill,
or from the bucket.

---------------------------------------------------------------------------------------------------------------------

## 5. Message flow on the happy path, and where it can wait

```mermaid
sequenceDiagram
    participant H as CN handle thread
    participant B as BlockBufferService
    participant W as CN conn worker
    participant BN as BN PublisherHandler
    participant M as BN manager / forwarder
    participant V as BN verify + persist
    H->>B: ensureNewBlocksPermitted()  (blocks only in GRPC mode when saturated)
    H->>B: openBlock(N), addItem(...)   (memory only, never blocks)
    W->>BN: BlockItems(header N ...)   (send timeout 2s + 0.25ms/KB)
    BN->>M: getActionForBlock(N) -> ACCEPT / SKIP / BEHIND
    Note over H: endRound: sign(blockHash) async
    Note over H,W: proof arrives via gossip + pre-handle, block N closed
    W->>BN: BlockItems(... proof N), BlockEnd(N)
    M->>V: forward in order (ring 512, blocks when full)
    V-->>M: PersistedNotification(N)
    M-->>W: BlockAcknowledgement(N) to ALL handlers (parallelStream, blocking write)
    W->>B: acknowledgeBlock(N) -> watermark up, futures completed
```

Wait points and their bounds:

| # | wait | who waits | bound |
|---|---|---|---|
| a | `cf.get()` in `ensureNewBlocksPermitted` | CN handle thread | **none** (GRPC mode only) |
| b | freeze-round ack wait | CN handle thread | 60 s (`nowFrozenWriteTimeout`), then proceeds |
| c | `sendRequest` future | CN worker | per-request timeout; 3 per 60 s then close |
| d | `initialize()` / close / status RPC | CN monitor thread | 3 s / 3 s + 5 s executor drain / 4.5 s per priority group |
| e | `onNext` parked on message budget | BN PBJ delivery thread (so the CN's HTTP/2 window) | 10 ms normally; `30 s x penaltyCount` when penalised |
| f | `sendBlockItems` on full ring | BN forwarder | none; handler queues grow in heap meanwhile (unbounded `ConcurrentLinkedDeque`, P/PublisherHandler.java:812-826; `@todo` at 257-259) |
| g | `replies.onNext(ack)` inside `handlePersisted` | BN notification thread + common FJ pool | none in this code (depends on Helidon write behaviour) |
| h | PBJ client receive loop | CN | on `readTimeout` (30 s) it only sends a PING and continues; "FUTURE WORK: implement an uber timeout" (pbj-grpc-client-helidon 0.14.0 `PbjGrpcCall.receiveRepliesLoop`, read from the gradle cache sources jar; exact version in use not confirmed) |

---------------------------------------------------------------------------------------------------------------------

## 6. Scenario traces

Notation: T0 = moment the fault starts; block period 2 s; defaults as above. "GRPC" = writerMode GRPC,
"F+G" = FILE_AND_GRPC.

### S1. All configured BNs of one CN are down (minutes to hours)

- Detect: connection refused / reset surfaces on the next send (<=100 ms batching delay) or via `onError` ->
  CONNECTION_ERROR. Silent drop (no RST) is S2-like: sends keep succeeding into socket buffers.
- Failover attempt: monitor within 200 ms, forced; each priority group costs up to 4.5 s of status probing; every
  unreachable BN gets a fixed 15 s cool down. Steady state: a probe burst every ~15 s, forever, no backoff growth.
- F+G: no effect on handling. At 150 unacked blocks (~T0+300 s) the oldest unacked blocks are removed from memory each
  second. They remain only in CN block files. `blockStream_buffer_*` metrics move; logs at TRACE.
- GRPC: T0+150 s action stage (nothing to switch to); ~T0+300 s saturated; within <=1 s the future is installed; the
  next `handleRound` parks. Rounds queue in the handler scheduler; after it exceeds capacity for 1 s this node stops
  creating events (PlatformHealthRule). Status leaves ACTIVE after `activeStatusDelay`=10 s without a self event
  reaching consensus (CN:platform-sdk/consensus-status-monitor/.../ActiveStatusLogic.java:106) (status effect inferred
  from that rule, not traced end to end). gRPC ingest on that node then rejects.
- Recovery: automatic. When a BN returns, status probe succeeds after its cool down; if its `nextExpectedBlock` is
  still >= CN earliest buffered block the CN streams from there. GRPC: released when unacked <= 127 (>=23 new acks),
  checked each second. F+G: only if the BN's wanted block is still buffered, else S7.
- Worst case: GRPC - node halted for the whole outage. F+G - BN misses blocks; needs another source.

### S2. BN accepts connection and data but never acknowledges

- No timer covers this on the streaming connection. High-latency detection needs an ack to arrive. The stall check
  only logs. PBJ read timeout only pings.
- First reaction is at action stage: 75 unacked blocks ~ T0+150 s, then `selectNewStreamingBlockNode(force=false)`.
  If another in-range candidate exists: new connection starts at that BN's wanted block, old one closes at block
  boundary with BUFFER_SATURATION (15 s cool down). If none exists: nothing happens, ever.
- GRPC: 150 of the 300 s budget is gone before the first switch; the new BN must then verify+persist+ack >=23 blocks
  net of production before T0+300 s or the node parks anyway.
- F+G: blocks start dropping from memory at T0+300 s.
- Recovery: automatic only if a second healthy BN is configured and in range.

### S3. BN is slow (acks lag by N blocks, or the TCP / HTTP2 window stays closed)

- Ack lag: handled like S2 but with acks trickling. 5 consecutive acks later than 30 s after proof send => close with
  BLOCK_NODE_HIGH_LATENCY even when no alternative exists (15 s with no stream at all).
- Window closed (BN not reading, e.g. message-budget park or penalty): the CN send blocks; timeout 2 s (+0.25 ms/KB);
  on timeout the virtual thread is interrupted and the worker restarts the **whole block from item 0 on the same
  stream** (S/BlockNodeStreamingConnection.java:1071-1077, 1155-1168); 3 timeouts in 60 s => close TIMEOUT, 15 s cool
  down. A BN penalty pause is 30 s x count, so a penalised CN always disconnects (~6-8 s) rather than being paced.
- BN side: no ingest back pressure tied to verify/persist lag; forwarder blocks on the 512-slot ring, per-block queues
  grow on heap.
- Effect on CN handling: none in F+G; in GRPC the same 300 s cliff.

### S4. BN repeatedly sends Skip / Resend / Behind

- SkipBlock: normal with several CNs on one BN (all but the ACCEPT winner are skipped each block). No limit, no cost
  beyond the first batch of each block being sent and discarded.
- ResendBlock(b): CN rewinds if `b` is buffered, else closes (TOO_FAR_BEHIND if below buffer). No rate limit on
  ResendBlock for buffered blocks (S/BlockNodeStreamingConnection.java:410-433): a BN can make a CN resend the same
  buffered block indefinitely; acks do not advance; falls through to S2 handling at 150 s.
- BehindPublisher: first one acted on, further ones ignored for 5 s, more than 3 in 30 s => close BLOCK_NODE_BEHIND.
- EndOfStream: each one closes; more than 5 in 30 s => 30 s cool down. A BN that answers every connection with
  EndOfStream(ERROR) (e.g. `END_ALL` on a verification capability failure) produces a 15 s reconnect loop on every CN.

### S5. Many CNs share the same few BNs and those fail together

- F+G: consensus unaffected. Every CN drops unacked blocks after ~300 s. If no BN anywhere holds those blocks, the BN
  tier cannot resume from CNs at all: every BN wants block X, every CN's earliest buffered block is > X, the CN
  pre-check refuses to connect (S/BlockNodeConnectionManager.java:1386-1396) and a BN refuses anything past its gap.
  Recovery is out of band (bucket download plugin / operator).
- GRPC: every affected CN parks its handle thread at ~T0+300 s (same wall-clock moment, since they share the block
  sequence). Once more than 1/3 of stake has stopped creating events, no new rounds reach consensus: **network-wide
  halt**. While halted no transaction can be handled, including config updates and freeze/upgrade. Exit paths: a BN
  acks; or operators edit `block-nodes.json` on disk on enough nodes (file is watched, S/BlockNodeConfigService.java);
  or restart with a different node-local `writerMode`.
- Recovery is automatic once BNs ack >=23 blocks per CN. The last blocks produced before the halt may still be
  proof-pending (their partial signatures may not have left the node before event creation stopped); they do not block
  release because release only needs unacked <= 127.
- Correlated triggers visible in code: shared `block-nodes.json` targets; a BN-side verification capability failure
  (`MISSING_VERIFICATION_DATA`, `UNSUPPORTED_HAPI_VERSION`, `UNRECOGNIZED_PROOF_TYPE`, `UNSUPPORTED_ITEM_TYPE`,
  `UNKNOWN_ERROR` => END_ALL, Code.ERROR, P/LiveStreamPublisherManager.java:547-553) which hits every BN running the
  same build at the same block; persistence failure (`PERSISTENCE_FAILED` => end all, 649-650).

### S6. BN returns after a long outage, far behind

- CN status probe sees `nextExpectedBlock < earliest` => "out of range", cool down by distance (none / 15 s / 30 s),
  never connects. The BN therefore gets no signal from this CN.
- BN must catch up through backfill (needs `backfill.blockNodeSourcesPath` and a peer that has the blocks; scan every
  60 s) to within the CN's moving buffer window (150 blocks, ~5 min) before any CN will stream to it.
- If the CN has nothing buffered yet (`latestBlock == -1`, e.g. just restarted) it connects anyway, gets
  BehindPublisher, and ends with EndStream(TOO_FAR_BEHIND).

### S7. CN is far ahead and no longer holds what the BN asks for

- Resend/Behind for a block below the buffer => CN sends EndStream(TOO_FAR_BEHIND, earliest=E, latest=highestAcked)
  (S/BlockNodePublisherConnection.java:475-483) and closes with a 15 s cool down.
- BN validates `latest >= earliest` (P/PublisherHandler.java:703-720). After the CN has pruned unacked blocks,
  highestAcked < earliest, so the BN logs "invalid EndStream" and does **not** raise
  `NewestBlockKnownToNetworkNotification`. Even when valid, `latest` is the last acked block, which is at or below
  what the BN already has, so `endStreamLatestBlockNumber > getLatestBlockNumber()` (938) is false. The on-demand
  backfill hint is effectively dead in the case it exists for; the BN falls back to the 60 s scan.

### Summary table

| scenario | time to detect | time to failover | user-visible (F+G) | user-visible (GRPC) | auto recovery |
|---|---|---|---|---|---|
| S1 hard down | <=100 ms + 200 ms | probes every ~15 s | none; blocks dropped from memory after ~300 s | node stops handling at ~300 s | yes |
| S2 silent BN | ~150 s (75 blocks) | 150 s + probe, only if another candidate | same as S1 | same cliff, half the budget spent | only with a 2nd BN |
| S3 slow acks | 30 s x 5 acks, or 150 s | same | none | cliff if lag > 150 blocks | yes |
| S3 window closed | 2 s send timeout x 3 | ~6-8 s + 15 s cool down | none | none unless prolonged | yes |
| S4 response storms | per-type limits (none for Resend) | 15-30 s cool downs | none | cliff if sustained | yes |
| S5 correlated | as S1/S2 per CN | n/a | stream gap in every BN | **network halt at ~300 s** | GRPC yes; F+G needs out-of-band fill |
| S6 BN far behind | at first probe | never until BN backfills into window | BN stays offline | same | via backfill only |
| S7 CN ahead | on Behind/Resend | 15 s cool down | BN stays offline | same | via backfill only |

---------------------------------------------------------------------------------------------------------------------

## 7. Every place a remote BN or the network can slow or stop a CN

| # | coupling | bounded? | intended? |
|---|---|---|---|
| 1 | Handle thread parks on unacked-block / unacked-byte saturation (GRPC mode) | No | Yes by design doc (CN:hedera-node/docs/design/app/blocks/BlockBufferService.md:44-52), but with no ceiling, no graded throttle, no local spill |
| 2 | Handle thread parks on in-progress (proof-pending) saturation >= 5 (GRPC mode) | No | Not a BN condition at all; depends on TSS signing latency. Blocks the production of the later block that an indirect proof would need |
| 3 | Freeze round waits for BN ack of the freeze block | 60 s | Yes |
| 4 | CN heap: buffer holds up to 150 blocks / 15 GB of serialized items | maxBlocks first | Yes; 15 GB byte cap is larger than a typical heap share |
| 5 | Monitor thread blocked in status probes / pipeline creation | 4.5 s per priority group, 3 s per connect | Yes; delays failover, not handling |
| 6 | Worker blocked in send | request timeout | Yes |
| 7 | `close()` executed on the PBJ receive thread or worker (EndStream send + 3 s + 5 s drain) | ~10 s | Accidental but harmless |

Nothing else on the BN path touches the handle thread: `openBlock` / `addItem` / `closeBlock` are memory operations.

A single CN in back pressure (minority stake) falls behind consensus and later needs platform reconnect; whether
reconnect can proceed while the handle thread is parked in `cf.get()` was not traced and is worth a test.

---------------------------------------------------------------------------------------------------------------------

## 8. Invariants the code relies on

1. Acks are cumulative: ack(N) implies all blocks <= N are verified and persisted at that BN
   (P/PublisherHandler.java:299-310; S/BlockBufferService.java:83-88).
2. With `minAcksRequiredPerBlock`=1 a single BN's ack lets the CN forget the block.
3. Block content is identical across CNs, so any CN can supply any BN and a BN ack for a block produced by another CN
   advances this CN's watermark and makes it jump ahead (S/BlockNodeStreamingConnection.java:302-319).
4. A BN only moves forward contiguously; a gap is never crossed on the publish path.
5. A block is sendable to completion only after its proof exists; the proof needs peers' partial signatures, which
   travel in events. Back pressure stops event creation. (This is why coupling #2 is dangerous.)
6. In F+G mode the on-disk block file is the durable copy; the buffer is a cache. The streaming client has no reader
   for that durable copy.
7. `block-nodes.json` is node-local and hot-reloaded; it is the only BN-related control that works while handling is
   halted.

---------------------------------------------------------------------------------------------------------------------

## 9. Stress / chaos experiments that target this area

1. GRPC mode, 7+ node network, 2 shared BNs: `iptables DROP` (not REJECT) both BNs. Measure time to action stage, to
   park, to event-creation stop, to platform status change; then restore and measure time to first handled round.
   Repeat with 3 of 7 CNs affected (just above 1/3 stake) and 2 of 7.
2. BN build that verifies and persists but never sends acks (or SIGSTOP the persistence thread). Single BN configured,
   then two. Expect: no reconnect at all with one BN.
3. BN that returns ResendBlock(N) for the same buffered N forever.
4. BN that returns EndOfStream(ERROR) on every block (inject `UNSUPPORTED_HAPI_VERSION`) on all BNs at once.
5. F+G mode: all BNs down for 6 minutes, then up with backfill unconfigured. Expect permanent "out of range" until an
   out-of-band fill; verify the bucket download plugin closes the gap unattended.
6. GRPC mode: delay TSS partial signatures by 15 s network-wide (netem on gossip of >1/3 stake or pause signing) and
   check whether handling ever resumes without operator action.
7. Flip `writerMode` GRPC -> FILE_AND_GRPC while back pressure is engaged (race with the 1 s worker) and check the
   handle thread is released.
8. One CN stops reading its response stream (SIGSTOP the CN JVM) while 5 other CNs share that BN: do the other CNs
   keep receiving acks?
9. Throttle BN disk to below stream rate for 30 minutes: BN heap growth, CN ack lag, time to CN switch.
10. Single CN parked in back pressure for 20 minutes while the rest progress: does it reconnect cleanly afterwards?
