# Multi-ack / observer mode (`minAcksRequiredPerBlock > 1`) end to end

Scope: CN `BlockNodeObservingConnection`, observer management in `BlockNodeConnectionManager`, quorum
accounting in `BlockBufferService`, and BN handling of `AcknowledgeOnly` ("passive") publishers.
CN HEAD 5c0d5a8c, BN HEAD 232ca055. Paths: `CN:` = hiero-consensus-node, `BN:` = hiero-block-node.
`S/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`,
`P/` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`.

## 1. What the mode is

- Default `blockStream.buffer.minAcksRequiredPerBlock = 1` (`@NetworkProperty`, `@Min(1)`;
  CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockBufferConfig.java:62).
  With 1, the only ack source is the single streaming connection and no observers exist.
- With k = minAcks > 1 the CN keeps **one streaming connection plus up to k observing connections**
  (not k-1) to *other* block nodes. An observer opens the same `publishBlockStream` bidi RPC on the
  BN streaming port (S/AbstractBlockNodeConnection.java:198) but never sends block items; it sends
  `AcknowledgeOnly{block_number}` and consumes `BlockAcknowledgement` / `EndOfStream` only.
- The CN ack watermark (what makes a block prunable, releases back pressure, completes
  `acknowledgedThroughFuture`) becomes the **k-th highest per-endpoint watermark**.

## 2. Config knobs (actual defaults)

| Knob | Default | Where | Effect |
|---|---|---|---|
| `blockStream.buffer.minAcksRequiredPerBlock` | 1 | BlockBufferConfig:62 | k; quorum size and observer target |
| `blockStream.buffer.disconnectedBlockNodeAckExpirationSeconds` | 60 | BlockBufferConfig:63 | how long a disconnected endpoint's watermark still counts |
| `blockStream.buffer.ackedBlocksToRetain` | 10 | BlockBufferConfig:60 | acked blocks kept (soft) |
| `blockStream.buffer.maxBlocks` | 150 | BlockBufferConfig:52 | saturation denominator |
| `blockStream.buffer.actionStageThreshold` / `recoveryThreshold` | 50.0 / 85.0 | BlockBufferConfig:55,57 | switch trigger / back-pressure release |
| `blockNode.maxObserverIdleSeconds` | 30 | BlockNodeConnectionConfig:90 | observer grace + idle limit |
| `blockNode.idealObserversCoolDownSeconds` | 30 | BlockNodeConnectionConfig:91 | retry period when exactly one observer is missing and a streamer exists |
| `blockNode.connectionMonitorCheckIntervalMillis` | 200 | :75 | monitor tick |
| `blockNode.connectionWorkerSleepDuration` | 10ms | :68 | observer worker loop period |
| `blockNode.connectionManagementTimeout` | 3s | :70 | pipeline create / completeRequests timeout |
| `blockNode.blockNodeStatusTimeout` | 1s | :73 | serverStatus probe |
| `blockNode.basicNodeCoolDownSeconds` / `extendedNodeCoolDownSeconds` / `globalCoolDownSeconds` | 15 / 30 / 10 | :77-79 | node cool-downs (shared by streamer and observer) |
| `blockNode.operationTimeout.*` | base 2000ms, 3 timeouts / 60s | :84-88 | observer send timeout and close |
| `blockStream.blockPeriod` | (BlockStreamConfig) | | AcknowledgeOnly send period |
| BN `producer.perHandlerMessageBudget` / `totalMessageBudgetPerInterval` / `flowControlRefreshIntervalNanos` | 100 / 1000 / 10ms | P/PublisherConfig.java:53-55 | passive handlers share these |
| BN `backfill.scanInterval` / `blockNodeSourcesPath` | 60000ms / "" | BN:block-node/backfill/.../BackfillConfiguration.java:42-43 | only feed of a BN nobody streams to |

HAPI tests override: `maxObserverIdleSeconds=10`, `basicNodeCoolDownSeconds=1`, `blockNodeStatusTimeout=10s`,
and in the BLOCKS+GRPC rolling test `ackedBlocksToRetain=125`
(CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/suites/blocknode/BlockNodeSuite.java:119-237).

## 3. CN components

### 3.1 BlockNodeObservingConnection (S/BlockNodeObservingConnection.java)

- Extends `BlockNodePublisherConnection`; type `ACK_OBSERVING` (:59). Shares `initialize()`, `close()`,
  `sendRequest()`, send-timeout accounting, `onError`/`onComplete` with the streaming connection.
- Threads: one daemon platform thread `bn-conn-worker-<id>` per observer (:160); responses arrive on the
  PBJ/Helidon client reader thread via `onNext` (:71); sends hop to the shared blocking-I/O executor in
  `sendRequest`.
- Worker loop every 10 ms (:182-203): `recordHeartbeat`, `isIdle()`, `sendAckRequest()`.
  Catches `Exception` only; `InterruptedException` re-asserts the flag and loops.
- `sendAckRequest` (:279-340): at most once per `blockPeriod`; skipped (and idle clock reset, :294) when
  `lastProduced == -1` or `lastProduced == highestAcked`. Sends `AcknowledgeOnly(lastBlockNumberProduced)`
  - the newest *opened* block, possibly not closed. Exception -> `close(CONNECTION_ERROR,false,ERROR)`;
  non-success status -> WARN only (send-timeout path closes with `TIMEOUT` after 3 in 60 s).
- `isIdle` (:226-274): evaluated only while `globalAck < lastBlockClosed && localAck < lastBlockClosed`.
  Grace = 30 s from the first successful request (no request sent yet => never idle). After grace, if the
  local high watermark has not *increased* for > 30 s -> `close(IDLE_RECEIVE, true, EndStream.TIMEOUT)`.
- `onNext` (:71-93): ack -> `handleAcknowledgement`; EndOfStream -> `handleEndStream`; anything else
  (SkipBlock, ResendBlock, BehindPublisher) -> metric `recordIgnoredResponseWhileObserving` + TRACE.
- `handleAcknowledgement` (:100-116): `bufferService.acknowledgeBlock(ack.blockNumber, streamingEndpoint)`.
  No bound check, `block_root_hash` ignored, no latency/QoS accounting.
- `handleEndStream` (:123-156): first feeds `eos.blockNumber` into `acknowledgeBlock`, then closes:
  TIMEOUT / DUPLICATE_BLOCK / BAD_BLOCK_PROOF / INVALID_REQUEST -> `TRANSIENT_END_STREAM_RECEIVED` (no cool-down);
  everything else (SUCCESS, ERROR, PERSISTENCE_FAILED, BEHIND, UNKNOWN...) -> `END_STREAM_RECEIVED` (BASIC, 15 s).
  No EndOfStream rate limit (the streaming connection has `maxEndOfStreamsAllowed=5 / 30s`; the observer does not).

Observer close reasons and resulting node cool-down (S/CloseReason.java, S/BlockNode.java:513-531, 560-617):

| Trigger | CloseReason | EndStream sent | Node cool-down |
|---|---|---|---|
| no ack advance 30 s | IDLE_RECEIVE | TIMEOUT | none |
| BN EndOfStream transient codes | TRANSIENT_END_STREAM_RECEIVED | none | none |
| BN EndOfStream other codes | END_STREAM_RECEIVED | none | 15 s |
| onError / unexpected onComplete / send exception | CONNECTION_ERROR | none or ERROR | 15 s |
| 3 send timeouts in 60 s | TIMEOUT | ERROR | 15 s |
| pruned (k lowered / too many) | OBSOLETE | RESET | none |
| node promoted to streamer, replaced | NEW_CONNECTION | RESET | none |
| config change for node | CONFIG_UPDATE | RESET | none (cool-down cleared) |

The cool-down is per `BlockNode` and gates **both** `isStreamingCandidate` and `isObservingCandidate`
(S/BlockNode.java:238-254).

### 3.2 Observer management (S/BlockNodeConnectionManager.java)

Single monitor thread, tick 200 ms (`ConnectionMonitorTask`, :500-522) -> `updateConnectionIfNeeded` (:549-637).

- `isObservingUpdateNeeded` (:678-688): k<=1 -> true iff observers exist (to prune them);
  k>1 -> `activeObservers != k`. Target is k observers, giving k+1 ack sources; code comment (:939-946)
  states this is deliberate head-room. "Minimum" is k-1 observers + streamer.
- If the *only* change bit is `MASK_OBSERVERS_CHANGED` -> `refreshObservingConnections()` alone; otherwise
  `selectNewStreamingBlockNode(...)` then `refreshObservingConnections()` (:605-624; TODO at :614-620 admits a
  buffer problem caused by missing observers still triggers a streaming switch).
- `refreshObservingConnections` (:918-1001):
  - k==1: prune all observers.
  - observers > k: prune excess (arbitrary map order, `OBSOLETE`).
  - deficit == 1 **and** a streaming connection exists: retry only every `idealObserversCoolDownSeconds` (30 s).
  - any other deficit: **every 200 ms tick**: INFO log, `fetchBlockNodeStatus(all observing candidates)`
    (parallel serverStatus probes on fresh connections, batch timeout 3 s + 1 s + 0.5 s, :1410-1419; an
    unreachable result puts the node in a 15 s BASIC cool-down via `BlockNode.onServerStatusCheck`,
    S/BlockNode.java:538-544), `sortBlockNodes` (in range, ordered by probe latency only - priority is not
    used, :1318-1345), then `maybeUpdateObservingConnections`.
  - range test `isBlockNodeWithinRange` (:1357-1408): a BN whose `nextExpectedBlock` is below the CN's earliest
    buffered block is out of range (cool-down only if >= 20% / 35% of `maxBlocks` behind = 30 / 53 blocks).
- `maybeUpdateObservingConnections` (:1083-1180): keep active observers, then walk ranked candidates calling
  `tryNewObservingConnection` sequentially (each `initialize()` blocks the monitor thread up to 3 s), then close
  any observer not selected; WARN "Not enough observing connections were created" if short.
- `tryNewObservingConnection` (:1256-1308): create -> `initialize()` -> put into `activeObservingConnections`
  -> `ACTIVE` (starts worker, `notifyConnectionActive` -> `BlockNode.onActiveObserving`).
- Candidate rule `BlockNode.isObservingCandidate` (S/BlockNode.java:249-254): not terminated, not in cool-down,
  no active streaming connection, no active observing connection. A node being observed **is** still a
  streaming candidate (:238-240).
- Promotion: when the streamer moves to a node that is being observed, the new streaming connection is
  activated first, then the observer on that node is closed `NEW_CONNECTION/RESET` (:1234-1241). The old
  streaming node becomes an observer candidate once its connection finishes `closeAtBlockBoundary`.
- `notifyConnectionClosed` (:460-482): remove from the map, **always** `blockBufferService.notifyBlockNodeDisconnected(endpoint)`,
  then `node.onClose` (cool-down per table above).
- Observers have no periodic reset, no high-latency evaluation, no priority preference.

### 3.3 Quorum accounting (S/BlockBufferService.java)

- State: `ConcurrentMap<BlockNodeEndpoint, BlockNodeAckWatermark{watermark, ackTimestamp, expirationTimestamp}>`
  (:157-165). In memory only; cleared on shutdown (:241); entries are never removed otherwise.
  Identity = `BlockNodeEndpoint(host, port)` record (S/config/BlockNodeEndpoint.java:10) built from the literal
  `address` string and `streaming_port` of block-nodes.json. Config de-duplication is on the same string
  `address + ":" + streamingPort` (S/BlockNodeConfigService.java:210-243).
- `acknowledgeBlock(n, endpoint)` (:531-604), called by the streaming connection for acks and EndOfStream
  (S/BlockNodeStreamingConnection.java:290, 341) and by observers (:108, :141):
  1. `watermark = max(watermark, n)`; `ackTimestamp = now`; `expirationTimestamp = null` (unconditionally,
     even when n is lower than the stored watermark or is the -1 of an EndOfStream).
  2. k == 1: `highest = max(highest, n)`.
  3. k > 1: collect every endpoint whose expiration is null or in the future, sort descending; if fewer than
     k -> WARN "Not enough unique acknowledgements..." and return; else `highest = max(highest, sorted[k-1])`.
- `notifyBlockNodeDisconnected` (:492-520): sets `expiration = now + 60 s` unless there has been no ack since
  the last expiration was set. Called for *any* closed connection to that endpoint (observer or streamer).
- `updateAcknowledgementHighWatermark` (:613-643): monotone; completes ack futures, metrics.
- The quorum is only re-evaluated when some ack arrives; expiry is evaluated lazily at that time.
- The streaming connection counts toward the quorum like any other source, but is **not required**:
  with k observers the watermark can advance with zero contribution from the streamed-to BN.
- Pruning (`pruneBuffer`, :900-960): blocks `<= highest` older than `highest - ackedBlocksToRetain + 1` are
  removed; the streaming cursor is not consulted.

### 3.4 State machine of one observer

```mermaid
stateDiagram-v2
  [*] --> UNINITIALIZED
  UNINITIALIZED --> READY: initialize() ok (<=3 s, monitor thread)
  UNINITIALIZED --> CLOSED: initialize() fails (INTERNAL_ERROR)
  READY --> ACTIVE: put in map, start worker, BlockNode.onActiveObserving
  ACTIVE --> ACTIVE: every blockPeriod AcknowledgeOnly(lastProduced) / ack -> acknowledgeBlock(endpoint)
  ACTIVE --> CLOSING: idle 30 s | EndOfStream | onError | 3 send timeouts | prune | promote | config
  CLOSING --> CLOSED: [EndStream] -> completeRequests (<=3 s) -> client close
  CLOSED --> [*]: notifyConnectionClosed -> expiry clock (60 s) on endpoint watermark, optional node cool-down
```

## 4. BN side: AcknowledgeOnly ("passive") publishers

- Proto: `PublishStreamRequest.acknowledge_only = 4`, `AcknowledgeOnly{uint64 block_number}`
  (BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto:59-109).
- `PublisherHandler.processNextRequestUnparsed` (P/PublisherHandler.java:420-441): AcknowledgeOnly ->
  `transitionMode(PASSIVE)` then `handleAcknowledgeOnly`; any other request flips back to ACTIVE.
  The mode is **only a metrics gauge** (active/passive handler counts, :443-470); no control logic reads it.
- `handleAcknowledgeOnly` (:484-521): cancels an in-progress block of this handler (`blockIsEnding`, `resetState`);
  if `0 <= N <= lastPersistedBlockNumber` sends an immediate `BlockAcknowledgement(latest, hash-or-empty)` on the
  request thread; otherwise sends nothing. Always `ContinueResult`. No SkipBlock/ResendBlock/BehindPublisher is
  ever produced for it, and N far ahead of the BN triggers nothing (no `NewestBlockKnownToNetwork`, which is only
  sent from `notifyTooFarBehind`, P/LiveStreamPublisherManager.java:381-387).
- Registration: a passive publisher is an ordinary entry in `LiveStreamPublisherManager.handlers`
  (`addHandler`, :227-248) with an ordinary `HandlerFlowState`. Consequences:
  - **Acks**: `handlePersisted` broadcasts every new ack to *all* handlers with
    `handlers.values().parallelStream()...sendAcknowledgement` (:628-632), on the persisted-notification thread
    plus the common ForkJoinPool. A passive handler therefore receives every ack whether or not it sent
    AcknowledgeOnly; the periodic request only adds a duplicate ack when the BN is already at/after N.
  - **Flow control**: each AcknowledgeOnly costs one unit of the handler's 100-per-10 ms budget (`onNext`,
    :229-262). The aggregate check (`refreshFlowControl`, :1394-1441) iterates all handlers and counts any
    handler with budget <= 0 (zeroed, penalised = -1, shutting down = Long.MIN_VALUE) as 100 consumed, so passive
    handlers count toward the "handlers x 100 >= 1000" latch condition although they consume almost nothing.
  - **Penalty / stall logic**: penalty needs 15 consecutive exhausted intervals - unreachable for an observer.
    Stall detection (`activeStreamHandlerByBlock`) only tracks ACCEPT winners - never an observer.
  - **EndOfStream**: an observer receives it on `endAllHandlersAndClearTracking` (PERSISTENCE_FAILED and
    verification failures resolved to END_ALL, :673-700), on manager shutdown (SUCCESS, :397-409), and on its own
    request errors. `EndOfStream.block_number = lastPersistedBlockNumber` (P/PublisherHandler.java:761-772).
  - **Liveness of the handler**: no idle timeout; a passive handler whose peer vanished is removed only when a
    write to it fails.
  - `PublisherStatusUpdateNotification` counts passive handlers as publishers, but no plugin consumes it.
- Observer `EndStream` on close carries `earliest = buffer earliest`, `latest = quorum watermark`; BN validity
  rule `earliest >= 0 && latest >= earliest` (P/PublisherHandler.java:703-720) fails whenever the quorum
  watermark is below the buffer's earliest block or is -1; the BN then just shuts the handler down.

## 5. Message flow (k = 2, healthy)

```mermaid
sequenceDiagram
  participant CN
  participant A as BN-A (streamed)
  participant B as BN-B (observed)
  participant C as BN-C (observed)
  participant X as other CNs
  CN->>A: BlockItems(header N..proof) + BlockEnd(N)
  X->>B: block N (some CN must stream to B)
  X->>C: block N
  loop every blockPeriod while lastProduced != highestAcked
    CN->>B: AcknowledgeOnly(lastProduced)
    CN->>C: AcknowledgeOnly(lastProduced)
  end
  A-->>CN: BlockAcknowledgement(N)  [wm[A]=N]
  B-->>CN: BlockAcknowledgement(N)  [wm[B]=N] (broadcast on persist)
  Note over CN: sorted wm desc, take index k-1 -> highestAcked = N
  C-->>CN: BlockAcknowledgement(N)
```

## 6. Invariants the design relies on

1. At least k configured endpoints are reachable and acking; nothing validates `k <= configured BN count`.
2. Every observed BN receives each block from *some other* source (another CN streaming to it, or BN backfill).
   Observers never cause a block to be delivered.
3. One endpoint string == one independent block node (no alias, no shared load balancer).
4. A BN ack for number N means "the block this CN produced as N" (no hash check) and is cumulative.
5. A per-endpoint watermark, once reported, stays true (never lowered; data loss at the BN is invisible).
6. Ack arrival is the only clock: with no acks, expiry and quorum are never re-evaluated.

## 7. Failure paths

| Event | CN behaviour |
|---|---|
| Fewer than k non-expired endpoints | watermark frozen; WARN per received ack; buffer fills at block rate. BLOCKS+GRPC: back pressure at 100% (150 blocks), released only at <= 85%. FILE_AND_GRPC: unacked blocks pruned at 150; `buffer-unhealthy` bit set each tick -> streaming connection switched every `globalCoolDownSeconds` although it is healthy |
| Observer deficit >= 2, or deficit 1 with no streamer | refresh on every 200 ms tick: INFO (+ WARN if still short), status probes of all candidates, sequential connects on the monitor thread |
| Exactly k BNs configured | permanent deficit of 1 ("ideal" never reachable): retry + 2 log lines every 30 s forever |
| Observed BN stops advancing | after 30 s -> IDLE_RECEIVE, no cool-down, immediately re-eligible; endpoint watermark kept 60 s |
| Observed BN is fed by backfill only (60 s scan) | ack bursts > 30 s apart -> observer closed each cycle; quorum watermark lags by the backfill lag; entry may expire (60 s) between bursts |
| Observed BN lagging but advancing | never idle; keeps an observer slot and contributes a low watermark |
| BN EndOfStream to all handlers (END_ALL) | every observing CN closes; transient codes -> reconnect with no cool-down or rate limit; other codes -> 15 s cool-down that also blocks streaming to that BN |
| Streamer switches to an observed node | observer closed after new stream is ACTIVE; endpoint identity is unchanged so its watermark keeps counting; observer count drops by one -> deficit path |
| Streamed BN slower than the observers | quorum advances without it; blocks older than `highest-10` pruned; cursor behind earliest -> `close(BLOCK_NODE_BEHIND, TOO_FAR_BEHIND)` + 15 s cool-down; ResendBlock for a pruned block -> same |
| Streamed BN accepts but never acks | not detected while observers satisfy the quorum (saturation is the only detector) |
| Observed BN wiped / rebuilt | old high watermark is kept and re-validated by the first message of any kind |
| CN restart | per-endpoint map is empty; persisted blocks keep their acked flag; quorum must re-form |

## 8. Fan-in arithmetic (30 CNs, B block nodes, k = minAcks)

- Connections per CN: `min(B, k + 1)` publish streams (1 active + up to k passive) plus transient status probes.
- Handlers per BN: `30 * min(B, k+1) / B` on average; **30 on every BN whenever B <= k+1** (e.g. 3 BNs, k=2).
  With k=1 it is `30 / B` on average (30 only on a shared primary).
- Per persisted block each BN performs one blocking ack write per handler (30) instead of ~30/B, and END_ALL
  reaches every CN in the network rather than only that BN's streamers.
- Aggregate flow-control latch arithmetic uses handler count: >= 10 handlers is now the normal case on every BN.

## 9. Verdict

Not safe to enable on mainnet at HEAD. It adds a hard liveness dependency on k simultaneously acking endpoints
with no degraded mode, relies on a block-distribution topology nothing enforces, decouples buffer pruning from
the streamed BN, and multiplies BN handler fan-in into the known flow-control and ack-broadcast weak spots -
while the ack it counts is still unbound to block content. See findings.
