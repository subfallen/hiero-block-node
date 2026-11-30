# CN side: BlockNodeConnectionManager, BlockNode, BlockNodeStats, BlockNodeConfigService, block-nodes.json

Scope: how a consensus node (CN) chooses, prioritises, connects to, monitors, fails over between and cools down
block nodes (BN). CN repo HEAD 5c0d5a8c. All paths are relative to the CN repo unless prefixed `BN:`.

Path shorthand used below:

- `S/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CFG/` = `hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`

Everything here was read from production code. Design docs are cited only where they disagree with the code.

---

## 1. Components and responsibilities

| Component | File | Responsibility |
|---|---|---|
| `BlockNodeConnectionManager` (singleton) | `S/BlockNodeConnectionManager.java` | Owns the single active streaming connection ref, the map of known `BlockNode`s, the monitor thread, selection, global cool down, config diffing, observer management. |
| `BlockNode` | `S/BlockNode.java` | Per-endpoint state that outlives connections: current config, terminated flag, per-node cool down timestamp, refs to its active streaming/observing connection, last `wantedBlock` from a status probe, last 5 connection histories, `BlockNodeStats`. |
| `BlockNodeStats` | `S/BlockNodeStats.java` | Per-node sliding windows: EndOfStream timestamps, BehindPublisher timestamps + ignore period, proof-sent timestamps (max 100) for ack latency, consecutive high-latency counter. |
| `BlockNodeConfigService` (singleton) | `S/BlockNodeConfigService.java` | Loads `block-nodes.json`, watches its directory with a JDK `WatchService`, publishes a `VersionedBlockNodeConfigurationSet` (monotonic in-memory version). |
| `BlockNodeConfiguration` | `S/config/BlockNodeConfiguration.java` | Immutable parsed entry: streaming endpoint, service endpoint, priority, soft/hard message limits, Helidon HTTP/gRPC overrides, TLS per API. |
| `BlockNodeServiceConnection` | `S/BlockNodeServiceConnection.java` | One-shot unary client for `BlockNodeService.serverStatus` (the "status probe"). |
| `BlockNodeStreamingConnection` / `BlockNodePublisherConnection` | `S/...` | The bidi publish stream and its worker thread. Covered by a sibling map; referenced here for close reasons and callbacks. |
| `BlockNodeObservingConnection` | `S/BlockNodeObservingConnection.java` | Ack-only stream to additional BNs; used only when `blockStream.buffer.minAcksRequiredPerBlock > 1` (default 1, so normally absent). |

Key structural fact: **one CN has at most one active streaming connection** (`activeStreamingConnectionRef`,
`S/BlockNodeConnectionManager.java:82`). There is no warm standby. A second streaming connection exists only briefly
while an old one drains to a block boundary.

Wiring: the manager is constructed and `start()`ed by Dagger in
`hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/BlockStreamModule.java:66-75`. The blocking I/O
executor supplier is `Executors::newVirtualThreadPerTaskExecutor` (`BlockStreamModule.java:79-82`).

---

## 2. Threads and executors

| Thread / executor | Created at | What it does | Blocking calls |
|---|---|---|---|
| `bn-conn-monitor` (platform, daemon) | `S/BlockNodeConnectionManager.java:275-279` | Runs `updateConnectionIfNeeded()` then sleeps `connectionMonitorCheckIntervalMillis` (200 ms). Performs **all** selection, status probing, connection creation and observer management synchronously. | Status probe batch per priority group (up to 4.5 s each), stream open (up to 3 s), `close()` of a failed/pruned connection (up to 3 s + 5 s). |
| Manager's shared virtual-thread executor | ctor `:208`, replaced on restart `:265` | Runs status probe tasks (`invokeAll`, `:1435`) and the service connection's inner create/close/status tasks. | |
| Per-connection virtual-thread executor | `blockingIoExecutorSupplier.get()` at `:1210` and `:1266` | Stream open, every `sendRequest`, `completeRequests`. Shut down in `BlockNodePublisherConnection.shutdownExecutor` (`S/BlockNodePublisherConnection.java:384-402`, waits up to 5 s). | |
| `bn-conn-worker-<id>` (platform, daemon) | `S/BlockNodeStreamingConnection.java:149-155` | Streams block items; sleeps `connectionWorkerSleepDuration` (10 ms) when idle. | |
| gRPC response thread (PBJ/Helidon) | inside `client.publishBlockStream(this)` | Delivers `onNext/onError/onComplete`; many `close()` calls run here. | |
| `BlockNodesConfigWatcher` (platform, daemon) | `S/BlockNodeConfigService.java:141` | Blocks in `watchService.take()`, reloads the file. | |

Consequence: while the monitor thread is inside a probe or a connect, it cannot notice that the active connection
died. Probes are parallel within a priority group but **sequential across groups**
(`S/BlockNodeConnectionManager.java:310-338`).

Interrupt handling is fragile but latent (nothing in production interrupts these threads): both the monitor loop
(`:519-521`) and the worker loop (`S/BlockNodeStreamingConnection.java:658-660`) re-set the interrupt flag and
continue, so the next `Thread.sleep` throws immediately and the loop spins with a WARN per iteration.

---

## 3. Configuration knobs (actual defaults)

### `blockNode.*` (`CFG/BlockNodeConnectionConfig.java:56-91`)

| Property | Default | Used for |
|---|---|---|
| `blockNodeConnectionFileDir` | `data/config` | Directory holding `block-nodes.json` |
| `connectionMonitorCheckIntervalMillis` | 200 | Monitor tick |
| `connectionStallThresholdMillis` | 500 | Stall check (log only, see 6.6) |
| `globalCoolDownSeconds` | 10 | Min time between non-forced switches |
| `basicNodeCoolDownSeconds` | 15 | Per-node cool down, BASIC |
| `extendedNodeCoolDownSeconds` | 30 | Per-node cool down, EXTENDED |
| `wantedBlockExpirationMillis` | 2000 | How long a probed `nextExpectedBlock` may seed a new stream |
| `numBlocksBehindLowThreshold` | 20.0 (% of `maxBlocks`) | Out-of-range by >= this: BASIC cool down |
| `numBlocksBehindHighThreshold` | 35.0 (% of `maxBlocks`) | Out-of-range by >= this: EXTENDED cool down |
| `blockNodeStatusTimeout` | 1s | `serverStatus` RPC timeout |
| `connectionManagementTimeout` | 3s | Client/stream creation and close timeout |
| `grpcOverallTimeout` | 30s | Helidon connect timeout and PBJ client read timeout |
| `streamResetPeriod` / `streamResetPeriodJitter` | 24h / 30m | Periodic reset; jitter is subtracted, uniform in [0, 30m) |
| `maxEndOfStreamsAllowed` / `endOfStreamTimeFrame` | 5 / 30s | More than 5 EndOfStream in 30 s: EXTENDED cool down |
| `maxBehindPublishersAllowed` / `behindPublisherTimeFrame` / `behindPublisherIgnorePeriod` | 3 / 30s / 5s | BehindPublisher rate limit |
| `highLatencyThreshold` / `highLatencyEventsBeforeSwitching` | 30s / 5 | Ack latency based switching |
| `operationTimeout.baseMillis` / `.microsPerKilobyte` / `.maxMillis` | 2000 / 250 / 30000 | Per-request send timeout |
| `operationTimeout.maxTimeoutsPerWindow` / `.timeoutWindowDuration` | 3 / 60s | Send timeouts before close(TIMEOUT) |
| `maxObserverIdleSeconds` / `idealObserversCoolDownSeconds` | 30 / 30 | Observers only |
| `grpcCompressionType` | ZSTD | |
| `defaultMessageHardLimitBytes` | 131072000 | Per-node hard limit default |

### Related (`CFG/BlockBufferConfig.java:52-64`, `CFG/BlockStreamConfig.java:42-54`)

| Property | Default | Relevance here |
|---|---|---|
| `blockStream.buffer.maxBlocks` | 150 | Denominator for behind thresholds: low = 30 blocks, high = 53 blocks (`Math.round(52.5)`) |
| `blockStream.buffer.actionStageThreshold` | 50.0 | Unacked saturation that triggers "buffer unhealthy" switching (75 blocks, about 150 s at 2 s blocks) |
| `blockStream.buffer.workerInterval` | 1s | How often saturation info is recomputed (monitor reads it every 200 ms) |
| `blockStream.buffer.ackedBlocksToRetain` | 10 | How far behind a BN can be and still be in range when the CN is otherwise healthy |
| `blockStream.buffer.minAcksRequiredPerBlock` | 1 | 1 means no observers |
| `blockStream.buffer.disconnectedBlockNodeAckExpirationSeconds` | 60 | Ack watermark of a disconnected BN expires |
| `blockStream.streamMode` / `writerMode` / `blockPeriod` | BLOCKS / FILE_AND_GRPC / 2s | Back pressure only if `BLOCKS` and `GRPC` (`S/BlockStreamingBase.java`, `isBackpressureEnabled`) |

### `block-nodes.json` (proto `hapi/hapi/src/main/proto/network/block_node_connections.proto`)

Per node: `address`, `streamingPort`, `priority`, optional `servicePort` (defaults to `streamingPort`),
`messageSizeSoftLimitBytes` (default 2 MiB), `messageSizeHardLimitBytes`, `clientHttpConfig`, `clientGrpcConfig`
(includes `heartbeatPeriod`; no heartbeat unless set), `streamingTls`, `serviceTls`.

Validation in `S/config/BlockNodeConfiguration.java` (constructor): address non-blank, ports >= 1,
**priority >= 0** (proto comment says "strictly positive"; doc says use 0), soft > 0, hard >= soft.

---

## 4. Configuration loading and reload

```mermaid
sequenceDiagram
    participant FS as data/config
    participant W as BlockNodesConfigWatcher
    participant CS as BlockNodeConfigService
    participant M as bn-conn-monitor
    participant N as BlockNode(s)

    CS->>FS: start(): loadConfiguration() (initial)
    CS->>FS: register dir for CREATE/MODIFY/DELETE
    FS-->>W: event with context "block-nodes.json"
    alt ENTRY_DELETE
        W->>CS: latestConfigRef = (version++, [])
    else CREATE or MODIFY
        W->>CS: loadConfiguration()
    end
    loop every 200 ms
        M->>CS: latestConfiguration()
        M->>M: isConfigUpdated(): diff against nodes map
        M->>N: new BlockNode / onConfigUpdate / onTerminate(CONFIG_UPDATE)
    end
```

`loadConfiguration()` rules (`S/BlockNodeConfigService.java:175-266`):

- File missing: warn, **keep previous** config (`:181-184`).
- IO or parse error: warn, **keep previous** (`:189-192`).
- Parsed with zero nodes (for example `{}`): new version with empty list, which **terminates every node** (`:194-203`).
- A node that fails validation is **skipped**, the rest are applied (`:211-224`). A typo in one entry therefore removes
  that node from the live set.
- All entries invalid: keep previous (`:226-229`).
- Any duplicate `address:streamingPort`: reject the **whole** file, keep previous (`:231-243`).
- Otherwise `latestConfigRef = (version++, configs)`.

Watcher loop (`:313-365`):

- Only events whose context path equals `block-nodes.json` are handled (`:334`).
- `ENTRY_DELETE` publishes an empty config (`:337-342`).
- `InterruptedException`, `ClosedWatchServiceException`, or `key.reset() == false` call `shutdown()` (`:348-361`),
  and `shutdown()` does `latestConfigRef.set(null)` (`:156`).
- If `register` fails at start, the watcher is not started and is never retried (`:135-139`). The initial load result
  is kept.

Manager diff (`S/BlockNodeConnectionManager.java:718-781`):

- `latest == null && active != null`: terminate all nodes, `activeConfigRef = null`, return true (`:722-729`).
- `latest.version > active.version` (or no active): for each new config, add a `BlockNode` if the endpoint is
  unknown, or `onConfigUpdate` if `!equals` (closes its connections at block boundary and clears its cool down,
  `S/BlockNode.java:262-268`). Endpoints no longer present get `onTerminate(CONFIG_UPDATE)`.
- `activeConfigRef` is advanced **only if a change was detected** (`:774-776`). If a re-added endpoint still has a
  terminated-but-not-yet-pruned `BlockNode` with an equal config, no change is detected; the diff is re-run every
  tick until `pruneNodes()` (only called from `selectNewStreamingBlockNode`, `:1532`) removes it, after which the
  node is added fresh. Self-healing, but it costs a full disconnect and reconnect.
- Nodes are keyed by **streaming endpoint** (`address`, `streamingPort`).

---

## 5. Connection and node state

### 5.1 Connection state (`S/ConnectionState.java`)

```mermaid
stateDiagram-v2
    [*] --> UNINITIALIZED
    UNINITIALIZED --> READY: initialize() opened client + bidi call
    READY --> ACTIVE: manager promotes; worker thread starts; BlockNode.onActive
    UNINITIALIZED --> CLOSING: initialize failed
    READY --> CLOSING: error before promotion
    ACTIVE --> CLOSING: close(reason, ...)
    CLOSING --> CLOSED: client + executor shut down; notifyConnectionClosed
```

Transitions are forward-only; a backward transition throws `IllegalConnectionStateTransition`
(`S/AbstractBlockNodeConnection.java:228-235`).

### 5.2 BlockNode eligibility

`isStreamingCandidate()` = not terminated, not in cool down, **no active streaming connection on this node**
(`S/BlockNode.java:238-240`). The third clause means the currently active node is never a candidate for its own
replacement.

```mermaid
stateDiagram-v2
    [*] --> Candidate
    Candidate --> Streaming: onActive(streaming)
    Streaming --> Candidate: onClose, reason with CoolDownType.NONE
    Streaming --> CoolingDown: onClose, deviant reason (15 s or 30 s)
    Candidate --> CoolingDown: status probe unreachable (15 s) or out of range by >= 30 blocks
    CoolingDown --> Candidate: timestamp passes, or onConfigUpdate clears it
    Candidate --> Terminated: removed from config / shutdown
    Streaming --> Terminated: removed from config (closes at block boundary)
    Terminated --> [*]: pruneNodes() once no connection refs remain
```

### 5.3 Close reasons and cool downs (`S/CloseReason.java`)

| CloseReason | Cool down | Raised by |
|---|---|---|
| `CONNECTION_ERROR` | BASIC 15 s | `onError`, unexpected `onComplete`, send exception |
| `INTERNAL_ERROR` | BASIC | init failure, item over hard limit, missing block on Resend/Behind |
| `END_STREAM_RECEIVED` | BASIC | EndOfStream with a non-transient code |
| `TRANSIENT_END_STREAM_RECEIVED` | NONE | EndOfStream `TIMEOUT`, `DUPLICATE_BLOCK`, `BAD_BLOCK_PROOF`, `INVALID_REQUEST` (`S/BlockNodeStreamingConnection.java:365-376`) |
| `TOO_MANY_END_STREAM_RESPONSES` | EXTENDED 30 s | More than 5 EndOfStream in 30 s on this node |
| `BLOCK_NODE_BEHIND` | BASIC | BehindPublisher limit, or wanted block below buffer |
| `BLOCK_NODE_HIGH_LATENCY` | BASIC | 5 consecutive acks slower than 30 s |
| `BUFFER_SATURATION` | BASIC | Manager switched away because buffer at action stage |
| `TIMEOUT` | BASIC | 3 send timeouts in 60 s |
| `CONFIG_UPDATE`, `HIGHER_PRIORITY_FOUND`, `PERIODIC_RESET`, `NEW_CONNECTION`, `SHUTDOWN`, `UNKNOWN`, `OBSOLETE`, `IDLE_RECEIVE` | NONE | |

Other cool down sources (`S/BlockNode.java:608-665`):

- Status probe unreachable or timed out: BASIC (`ServiceConnectionFailure`).
- Probe reachable but `wantedBlock < earliestAvailableBlock`: by >= 53 blocks EXTENDED, by >= 30 blocks BASIC,
  **otherwise none**.

Cool downs are fixed durations. A later, longer cool down wins; a shorter one never shortens an existing one. There
is **no exponential backoff, no jitter and no escalation** on repeated failure. The only jitter in this area is on the
24 h periodic reset (`S/BlockNodeStreamingConnection.java:179-197`).

---

## 6. The monitor loop

`updateConnectionIfNeeded()` (`S/BlockNodeConnectionManager.java:549-635`), every 200 ms:

1. Record metrics (connection counts, active IP).
2. `checkActiveStreamingConnectionStalled` (log only).
3. Evaluate triggers into a bit mask. Later triggers overwrite `closeReason` and `criteria`:

| Trigger | Condition | closeReason | criteria |
|---|---|---|---|
| `NO_ACTIVE_CONNECTION` | `activeStreamingConnectionRef == null` | n/a | Any |
| `UPDATED_CONFIG` | `isConfigUpdated()` | `CONFIG_UPDATE` | Any |
| `BUFFER_ACTION_STAGE` | `isBufferUnhealthy()` | `BUFFER_SATURATION` | Any |
| `HIGHER_PRIORITY_CONNECTION` | some other node is a streaming candidate with a numerically lower priority | `HIGHER_PRIORITY_FOUND` | `MinimumPriority(active.priority - 1)` |
| `AUTO_RESET` | `now > active.autoResetTimestamp` (also calls `active.closeAtBlockBoundary(PERIODIC_RESET)` immediately, `:906`) | `PERIODIC_RESET` | unchanged |
| `OBSERVERS_CHANGED` | observer count differs from target | n/a | n/a |

4. If only `OBSERVERS_CHANGED`: refresh observers. Otherwise:
   `selectNewStreamingBlockNode(force = NO_ACTIVE_CONNECTION set, criteria, closeReason, active)` then refresh observers.

### 6.1 `selectNewStreamingBlockNode` (`:1526-1603`)

1. `pruneNodes()`.
2. If not forced and inside the global cool down: return false.
3. Candidates = nodes with `isStreamingCandidate()` that satisfy the criteria. With `AnyCriteria` the active node's
   priority is not considered at all.
4. `getNextPriorityStreamingBlockNode(candidates)`.
5. `tryUpdateNewStreamingConnection(selected, closeReason, active)`.

### 6.2 Priority-group selection (`:300-348`, `:379-437`)

For each priority group, lowest number first:

- Probe all nodes of the group in parallel (`fetchBlockNodeStatus`, batch timeout = 3 s + 1 s + 500 ms).
- Unreachable: excluded, node cooled 15 s.
- `isBlockNodeWithinRange` (`:1357-1408`): true if CN has produced nothing yet (`latestBlock == -1`); false if
  `wantedBlock < -1`; false if `wantedBlock != -1 && wantedBlock < earliestAvailableBlock`; else true. Note
  `wantedBlock == -1` (BN reports unknown, `BN:block-node/server-status/src/main/java/org/hiero/block/node/server/status/ServerStatusServicePlugin.java:343-348`) is in range.
- In-range candidates (`wantedBlock <= latestProducedBlock`): pick **uniformly at random** and stop.
- Only "ahead" candidates (`wantedBlock > latestProducedBlock`): remember those with the lowest wanted block, go to
  the next group.

If no group had an in-range candidate, pick randomly among the globally lowest-wanted ahead candidates. Probe latency
is measured (`BlockNodeStatus.latencyMicros`) but used only to rank **observers** (`sortBlockNodes`, `:1318-1345`),
never for streaming selection.

### 6.3 Promotion (`tryUpdateNewStreamingConnection`, `:1193-1248`)

```mermaid
sequenceDiagram
    participant M as bn-conn-monitor
    participant Svc as ServiceConnection(s)
    participant New as new StreamingConnection
    participant Old as old StreamingConnection
    participant BN as Block node

    M->>Svc: serverStatus (new TCP/TLS per probe)
    Svc-->>M: nextExpectedBlock, latency
    M->>New: new(..., initialBlock = node.wantedBlock())
    M->>New: initialize() (<= 3 s): new client + publishBlockStream
    New->>BN: open bidi stream
    M->>New: updateConnectionState(ACTIVE)
    New->>New: start worker, BlockNode.onActive
    M->>M: activeStreamingConnectionRef.set(New)
    M->>Old: closeAtBlockBoundary(closeReason)
    M->>M: globalCoolDown = now + 10 s
    Note over Old: keeps streaming until BlockEnd of its current block, then EndStream(RESET) + close
```

- `node.wantedBlock()` returns -1 if the probe result is older than 2 s (`S/BlockNode.java:560-575`); -1 means
  "start at the latest produced block".
- The service probe and the streaming client are separate clients, so a failover costs two TCP (and TLS) handshakes
  to the chosen BN plus one per other probed BN.
- Init failure: `close(INTERNAL_ERROR)` on the monitor thread, node cooled 15 s, return false. The next tick retries
  with the remaining candidates.
- The ACTIVE transition happens **before** the manager ref is set (`:1225-1226`). If the connection closes in that
  window, `notifyConnectionClosed`'s `compareAndSet(conn, null)` (`:463`) misses and a CLOSED connection is installed
  as active. The window is very small; see 6.6 for why it matters.

### 6.4 Buffer-unhealthy trigger (`isBufferUnhealthy`, `:788-827`)

True when unacked-blocks or unacked-bytes saturation is at the action stage (>= 50 %) **and** the percentage is
`>=` the previous sample. The previous sample is whatever the monitor read 200 ms ago, while the buffer recomputes
only every 1 s (`S/BlockBufferService.java:188-195`, `workerInterval`). So four out of five ticks compare a sample
with itself and return true even while saturation is falling.

When it fires the manager picks any other candidate; the old node gets `BUFFER_SATURATION` (15 s cool down) when its
connection reaches a block boundary.

### 6.5 Higher-priority trigger (`isHigherPriorityNodeAvailable`, `:835-855`)

True as soon as any other node with a better priority is a candidate (not terminated, not cooling down). No
reachability knowledge, no minimum dwell time, no "primary has been healthy for N seconds" requirement. The only
damping is the 10 s global cool down after the last switch and the 15/30 s node cool down after a failure.

### 6.6 Liveness of the active connection

The only "is the active connection alive" test is `activeConnection == null` (`:696-698`). The ref is cleared by
`notifyConnectionClosed` (`:460-480`). `checkActiveStreamingConnectionStalled` (`:864-885`) compares the worker
heartbeat with `connectionStallThresholdMillis` and **only logs a warning**; its Javadoc and
`hedera-node/docs/design/app/blocks/BlockNodeConnectionManager.md` say a stalled connection triggers reselection.

So a non-null but dead or stuck connection (worker thread killed by an `Error`, the promotion race in 6.3, a BN that
accepts data but never acknowledges) is recovered only by:

- the buffer reaching the action stage (75 unacked blocks, about 150 s), or
- send timeouts (3 in 60 s) if the transport is actually blocked, or
- 5 consecutive acks slower than 30 s (needs acks to arrive at all), or
- the 24 h periodic reset.

---

## 7. Failure paths

| Event | What the code does | Time to recover |
|---|---|---|
| Active BN resets TCP / stream error | `onError` -> `close(CONNECTION_ERROR)` -> ref cleared, node cooled 15 s. Next tick (<= 200 ms): forced selection over remaining candidates. | 200 ms + probe + connect, if another BN exists. With a single BN: 15 s fixed. |
| Active BN black-holed (no RST) | No transport heartbeat by default. Detection relies on send timeouts or buffer action stage. | Seconds to about 150 s |
| Highest-priority group black-holed during forced selection | Probe batch blocks up to 4.5 s per group before the next group is tried. | + 4.5 s per dead group |
| Every BN unreachable | All nodes cooled 15 s; "No block node candidates found" (logged once); all are re-probed together when cool downs expire. Buffer fills. `FILE_AND_GRPC`: unacked blocks eventually pruned from the buffer (still on disk). `GRPC`: back pressure when saturated. | Until a BN returns |
| BN behind but inside CN buffer | In range; stream starts at its `nextExpectedBlock`. | Immediate |
| BN behind the CN buffer by 1 to 29 blocks | Not in range, **no cool down**; re-probed on every tick in which a selection runs. | Until BN catches up by other means or falls >= 30 behind |
| BN behind by >= 30 / >= 53 blocks | Cooled 15 s / 30 s, re-probed after. The CN never tells the BN it is too far behind on this path (no stream is opened). | BN must backfill |
| BN ahead of CN | Selected only if no in-range candidate exists in any group; the stream then idles until the CN produces that block. | |
| BN sends EndOfStream | Transient codes: reconnect immediately, same node eligible. Others: 15 s. More than 5 in 30 s: 30 s. | |
| Higher-priority BN returns | Switch back as soon as it is probed in range and the global cool down has passed. | 10 to 15 s after failure |
| `block-nodes.json` changed | Diff applied on next tick; **any** detected change also runs a non-forced selection over all non-active candidates. | |
| `block-nodes.json` deleted | Empty config published; all nodes terminated. | Until file re-created |
| Watcher dies (`key.reset()` false, interrupt) | `latestConfigRef = null`; manager terminates all nodes; nothing restarts the watcher. | Process restart |
| Periodic reset | Active connection told to close at block boundary first; selection runs over the **other** nodes. | |
| Manager `shutdown()` | `:214-240`: stop shared executor, config service, buffer service (persists then clears), `onTerminate(SHUTDOWN)` on nodes (streaming connections close only at the next block boundary), clear refs. Does not wait for or interrupt connections or the monitor thread. | |

---

## 8. Invariants the code relies on

1. Only the monitor thread creates connections and writes non-null values to `activeStreamingConnectionRef`.
2. A `BlockNode` is unique per streaming endpoint and is removed only when terminated and without connection refs.
3. Every connection close goes through `BlockNodePublisherConnection.close(...)`, which always calls
   `notifyConnectionClosed` once the CLOSING transition succeeds (`S/BlockNodePublisherConnection.java:329-353`).
4. `BlockNodeStats` lives as long as the `BlockNode`, so EndOfStream and BehindPublisher windows span reconnects; a
   config update of the node keeps the stats, a remove and re-add resets them.
5. The config version is in-memory and monotonic within a process.

Known soft spots in these invariants: 6.3 (ACTIVE before ref set), `BlockNode.onActiveStreaming` counter drift if a
close races with registration (`S/BlockNode.java:362-396`), and the fact that nothing validates invariant 3's
precondition (a connection whose worker died never calls `close`).

---

## 9. Doc drift

- `hedera-node/docs/design/app/blocks/BlockNodeConnectionManager.md` still describes `RetryState`,
  `BlockNodeConnectionTask`, "exponential backoff", "jittered delay (1s, 2s, 4s, ...)" and stall-triggered
  reselection. None of these exist; the class Javadoc (`S/BlockNodeConnectionManager.java:53`) repeats "exponential
  backoff".
- `hedera-node/docs/design/app/blocks/block-nodes-json.md` ("Live reload behavior") says a missing or unparsable file
  stops connections until a valid file appears. Code keeps the previous config on a missing or unparsable file at
  load time, and tears everything down only on a DELETE event or an empty `nodes` list.
- Proto says priority is strictly positive; code and JSON doc accept 0.
- `BlockNode.java:78-83` describes a same-node make-before-break on periodic reset that `isStreamingCandidate()`
  makes impossible.
