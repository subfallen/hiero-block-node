## The protocol from the inside out, part 2: consensus node internals

This part walks the CN side bottom-up: how a block comes into existence, where it sits while it waits to be
streamed and acknowledged, how one connection moves it onto the wire, and how the manager decides which block node
gets that connection. Everything here was read from production code at CN HEAD 5c0d5a8c; the auditors' maps were
used as an index and corrected where the code differs.

Path shorthand used in citations:

- `CN:S/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:B/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/`
- `CN:A/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/`
- `CN:C/` = `hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`

Library caveat: the CN pins Helidon 4.5.4 (CN:hiero-dependency-versions/build.gradle.kts:17) and PBJ 0.16.2. Only
PBJ 0.14.0 and Helidon 4.3.4 sources were available offline. Statements marked **[lib]** describe those older
sources and are not re-verified against the pinned versions.

### 1. Layers at a glance

| Layer | Classes | Runs on | One-line contract |
|---|---|---|---|
| Round handling | `HandleWorkflow.handleRound` | platform handle thread | Calls the back pressure gate, then feeds items to the block stream manager (CN:A/workflows/handle/HandleWorkflow.java:319-323) |
| Block production | `BlockStreamManagerImpl` (BSM) | handle thread + injected `ForkJoinPool` + `ForkJoinPool.commonPool()` | Decides block boundaries, hashes, emits header..footer during the block and the proof later |
| Writers | `FileBlockItemWriter`, `GrpcBlockItemWriter`, `FileAndGrpcBlockItemWriter` | the pool threads above | One instance per block; `openBlock` / `writePbjItemAndBytes` / `closeCompleteBlock` |
| Buffer | `BlockBufferService`, `BlockState`, `BlockBufferIO` | callers' threads + one scheduler thread | `blockNumber -> BlockState` map, ack watermark, prune, saturation, back pressure, snapshot |
| Connection | `BlockNodeStreamingConnection` over `BlockNodePublisherConnection` over `AbstractBlockNodeConnection` | worker thread `bn-conn-worker-<id>`, gRPC reader thread, per-connection virtual-thread executor | One TCP connection, one HTTP/2 stream, one `publishBlockStream` call; a cursor over the buffer |
| Selection | `BlockNodeConnectionManager`, `BlockNode`, `BlockNodeStats`, `BlockNodeConfigService`, `BlockNodeServiceConnection` | `bn-conn-monitor`, `BlockNodesConfigWatcher` | At most one active streaming connection; probes, picks, promotes, cools down |
| Transport | `BlockNodeClientFactory`, `BlockStreamPublishBytesClient`, `config/*` | whichever thread builds the client | Helidon `WebClient` + `PbjGrpcClient` per connection, TLS and compression |

The only coupling between production and streaming is the buffer. The producer never calls into a connection and a
connection never calls into the producer: the worker polls `BlockState` objects.

### 2. Block production, writers and stream modes

#### 2.1 Which code runs in which mode

`blockStream.streamMode` (default `BLOCKS`, CN:C/BlockStreamConfig.java:42) is captured once in the `Hedera`
constructor (CN:A/Hedera.java:575) and once in the `HandleWorkflow` constructor
(CN:A/workflows/handle/HandleWorkflow.java:295). `blockStream.writerMode` (default `FILE_AND_GRPC`, :45) selects the
writer supplier once, when the Dagger singleton is provisioned (CN:B/BlockStreamModule.java:98-113). "Streaming
enabled" everywhere in the streaming package means `writerMode != FILE` (CN:C/BlockStreamConfig.java:105-107,
CN:S/BlockStreamingBase.java:45-50) and is re-read from config on every call.

| streamMode | writerMode | Block stream produced | Buffer / connections | Buffer full behaviour |
|---|---|---|---|---|
| `BLOCKS` | `GRPC` | yes, into the buffer only | started | **back pressure**: handle thread blocks; unacked blocks never pruned |
| `BLOCKS` | `FILE_AND_GRPC` (default) | yes, file first then buffer | started | no back pressure; oldest unacked blocks dropped from the buffer |
| `BLOCKS` | `FILE` | yes, file only | not started; every buffer method is a no-op | n/a |
| `BOTH` | `GRPC` / `FILE_AND_GRPC` | yes (plus record stream) | started | drop, never back pressure |
| `RECORDS` | any non-`FILE` | no (`streamMode != RECORDS` gates `startRound`, CN:A/workflows/handle/HandleWorkflow.java:322) | started; nothing to stream unless the WRB path feeds it | drop |

The single predicate that decides between "drop" and "block" is:

```java
// CN:S/BlockStreamingBase.java:79-82
final boolean isBackpressureEnabled() {
    final BlockStreamConfig config = bsConfig();
    return config.streamMode() == StreamMode.BLOCKS && config.writerMode() == BlockStreamWriterMode.GRPC;
}
```

Two more switches:

- `blockStream.streamWrappedRecordBlocks` (default `false`): when true, `FileAndGrpcBlockItemWriter` stops forwarding
  native blocks to the buffer (CN:S/FileAndGrpcBlockItemWriter.java:45-48). A separate `@Named("wrb")` supplier always
  returns a `GrpcBlockItemWriter` regardless of `writerMode` (CN:B/BlockStreamModule.java:122-132), and
  `GrpcBlockItemWriter` has no such gate. The interactions are covered by gap-cn-wrb-precutover-stream-7.
- A network-properties file update that flips `writerMode` between `FILE_AND_GRPC` and `FILE` runs
  `BlockNodeConnectionManager.shutdown()` or `start()` asynchronously on the common pool
  (CN:A/workflows/handle/steps/SystemFileUpdates.java:160-181). The writer supplier is not re-selected.

#### 2.2 From round to closed block

```mermaid
sequenceDiagram
    participant H as Handle thread
    participant P as ForkJoinPool (Parallel/Sequential tasks)
    participant Wr as BlockItemWriter (1 per block)
    participant B as BlockBufferService
    participant S as Block hash signer
    participant C as commonPool
    H->>B: ensureNewBlocksPermitted()
    H->>P: startRound: new writer, BlockHeader, then round/event/txn items
    P->>Wr: openBlock(N), writePbjItemAndBytes(item, bytes)
    Wr->>B: openBlock(N), addItem(N, bytes, kind)
    H->>P: endRound closes block: final StateChanges, BlockFooter (3 x worker.sync())
    H->>S: sign(rootHash N)
    Note over H: writer = null, block N+1 starts with a new writer
    S-->>C: signatureFuture completes
    C->>Wr: finishProofWithSignature: BlockProof item, closeCompleteBlock()
    Wr->>B: addItem(proof), closeBlock(N)
```

Mechanics, in order:

1. **Gate.** `handleRound` calls `blockBufferService.ensureNewBlocksPermitted()` before anything else, in every stream
   mode (CN:A/workflows/handle/HandleWorkflow.java:319). Section 3.6.
2. **Open.** `startRound` with no open writer takes `writerSupplier.get()` and emits the `BlockHeader`
   (CN:B/impl/BlockStreamManagerImpl.java:658-745, writer at :698).
3. **Items.** Each `writeItem` goes through a per-block pipeline: a `ParallelTask` serialises, a chained
   `SequentialTask` hashes and calls `writer.openBlock` (on the header) and `writer.writePbjItemAndBytes`
   (CN:B/impl/BlockStreamManagerImpl.java:1639-1786, writer calls at :1751-1753). Any throwable sets
   `pipelineFailure` for the block; later tasks skip and the next `worker.sync()` throws (:1661-1668).
4. **Boundary.** `shouldCloseBlock` (CN:B/impl/BlockStreamManagerImpl.java:1598-1617): `false` while
   `!blockHashSigner.isReady()` (checked first, so also on the freeze round); `true` on the freeze round or round 1;
   else `roundNumber % roundsPerBlock == 0` when `blockPeriod` is zero; else consensus time since the block's first
   round `>= blockPeriod` (default 2 s). `blockPeriod` and `roundsPerBlock` are captured in the constructor (:353-354).
5. **Close on the handle thread** (CN:B/impl/BlockStreamManagerImpl.java:958-1076): `worker.sync()` (:965); a blocking
   `join` on the state hash of the previous block's last round (:968); final state changes and `worker.sync()` (:1021);
   `BlockFooter` and `worker.sync()` (:1057); `addPendingBlock(...)` (:1061); `writer = null` (:1076).
6. **Sign.** `blockHashSigner.sign(rootHash)`; `signatureFuture.thenAcceptAsync(...)` with no executor argument, so the
   continuation runs on `ForkJoinPool.commonPool()` (:1079-1090).
7. **Proof.** `finishProofWithSignature` is `synchronized` on the manager (:1436). It finds the pending block whose hash
   was signed, then polls every pending block up to it: the signed block gets a direct TSS proof, earlier ones an
   indirect state proof (`BlockStateProofGenerator.generateStateProof`, :1484). For each: `writePbjItemAndBytes(proof)`
   then `closeCompleteBlock()` (:1523-1524). If the indirect proof cannot be built the block is dropped with
   `flushIncompleteBlock()` (:1500-1508). A failed signature future is only logged (`.exceptionally`, :1146).

Consequences the streaming side depends on:

- A block is **closed in the buffer only after its proof item is appended**. Header..footer are visible to the
  streaming worker while the block is being built; the proof and the close arrive later from a different thread.
- Proofs are written in block-number order (queue order under the monitor), so buffer blocks close in order.
- There is no timer on a pending block. A block whose signature never arrives stays open in the buffer; see
  cn-block-production-3, cn-block-production-4, gap-x-concurrency-2-3.

#### 2.3 The three writers

| Writer | `openBlock` | `writePbjItemAndBytes` | `closeCompleteBlock` | `flushPendingBlock` / `flushIncompleteBlock` |
|---|---|---|---|---|
| `FileBlockItemWriter` | `Files.newOutputStream(<n>.blk.gz)` wrapped as `BufferedOutputStream(inner 1 MiB) -> GZIPOutputStream(256 KiB) -> BufferedOutputStream(outer 4 MiB)` (CN:S/FileBlockItemWriter.java:372-375); `UncheckedIOException` on failure (:389) | tag + length + bytes into the outer buffer | close stream, create `<n>.mf` marker if absent (CN:S/FileBlockItemWriter.java:437-463); no fsync | rename to `.pnd.gz` + `.pnd.json` (:466) / rename to `.open.gz` (:499) |
| `GrpcBlockItemWriter` | `blockBufferService.openBlock(n)` (CN:S/GrpcBlockItemWriter.java:75-80) | `addItem(n, bytes, kind)`: the already serialised bytes are stored as-is (:105-109) | `closeBlock(n)` (:115-118) | serialises the buffered items to the same file names (:121, :162); the `BlockState` is left open on `flushIncompleteBlock` |
| `FileAndGrpcBlockItemWriter` | file leg, then gRPC leg if `streamToBlockNodes() && !streamWrappedRecordBlocks` (CN:S/FileAndGrpcBlockItemWriter.java:51-56) | file leg with `bytes.toByteArray()` first, then gRPC leg (:59-66) | file leg, then gRPC leg (:69-74) | file leg only (:78-89) |

In `FILE_AND_GRPC` the file leg runs first on every call, so an exception there means the gRPC leg never sees that
call (cn-block-production-2). The CN has no code path that reads `.blk.gz` files back into the buffer: the buffer is
the only source for gRPC.

#### 2.4 Lifecycle hooks that reach the streaming stack

| Event | What runs | Location |
|---|---|---|
| Freeze round sealed | Handle thread waits up to `hedera.nowFrozenWriteTimeout` (60 s, CN:C/HederaConfig.java:95) on `pendingBlockProofsFuture` + WRB writers, then, only if `writerMode` is gRPC-capable and `hasActiveStreamingConnection()` at that instant, on `acknowledgedThroughFuture(freezeBlockNumber)`. Timeout, interrupt and failure are logged and the freeze proceeds. | CN:A/Hedera.java:1799-1895 |
| `FREEZE_COMPLETE` | `blockNodeConnectionManager().shutdown()` if streaming enabled | CN:A/Hedera.java:766-775 |
| `CATASTROPHIC_FAILURE` | `notifyFatalEvent()`, `awaitFatalShutdown(10 s)`, ISS staging, then manager `shutdown()`, then triage staging. The order is deliberate: shutdown clears the buffer. | CN:A/Hedera.java:776-806 |
| `BEHIND` | cancels signing attempts; nothing is done to the buffer or connections | CN:A/Hedera.java:807-811 |
| Re-init (`onStateInitialized`, including RECONNECT) | old Dagger graph's manager `shutdown()`; a new buffer, manager and BSM are built | CN:A/Hedera.java:1566-1577 |
| `Hedera.shutdown()` | manager `shutdown()` | CN:A/Hedera.java:1250-1256 |
| State snapshot written to disk | `blockBufferService.persistBuffer()` synchronously on the notification thread | CN:A/state/listeners/WriteStateToDiskListener.java:59-65 |

### 3. BlockBufferService and BlockState

#### 3.1 Data structures

`BlockState` (one block):

| Field | Meaning | Location |
|---|---|---|
| `bufferedItems : ConcurrentHashMap<Integer, BufferedItem>` | serialised item bytes + item kind + index | CN:S/BlockState.java:49 |
| `itemIndex : AtomicInteger` (starts -1) | last assigned index; `itemCount() = itemIndex + 1` | :43, :340-342 |
| `closedTimestamp` (volatile) | non-null means closed; `addSerializedItem` on a closed block throws `IllegalStateException` | :53, :156-158, :255 |
| `sizeBytes : LongAdder` | sum of item lengths | :61 |
| `openedNanos`, `closedNanos`, `headerSentNanos`, `blockEndSentNanos` | latency metric inputs | :65-77 |

`addSerializedItem` does `incrementAndGet` and then `put` (CN:S/BlockState.java:160-161), so `itemCount()` can be one
ahead of the highest readable index for an instant. The streaming worker is immune because it reads
`bufferedItem(i) != null` sequentially and treats a block as finished only when
`isClosed() && itemCount() == itemIndex` (CN:S/BlockNodeStreamingConnection.java:912-914); the proof is the last item
and `closeBlock` follows it on the same thread.

`BlockBufferService` (singleton per Dagger graph):

| Field | Initial | Meaning | Location |
|---|---|---|---|
| `blockBuffer : ConcurrentHashMap<Long, BlockState>` | empty | all buffered blocks; no intrinsic bound | CN:S/BlockBufferService.java:72 |
| `earliestBlockNumber` | `MIN_VALUE` (getter returns -1) | lowest buffered block; `min`-updated by `openBlock` (:369-370), overwritten by each prune pass (:992). Not set by the snapshot load | :77 |
| `lastProducedBlockNumber` | -1 | highest block opened or loaded | :117 |
| `lastBlockClosed` | `MIN_VALUE` | highest block closed | :81 |
| `highestAckedBlockNumber` | `MIN_VALUE` (getter returns -1) | the global ack watermark; only ever raised | :88 |
| `highestAcknowledgementByBlockNode` | empty | per-endpoint `{watermark, ackTimestamp, expirationTimestamp}`; entries removed only at shutdown | :157-165 |
| `bufferSizeInBytes : LongAdder` | 0 | running byte total, used for the `maxBytes` prune test | :148 |
| `backpressureCompletableFutureRef` | null | non-null and not done means the handle thread blocks | :104 |
| `acknowledgementFutures : TreeMap` | empty | futures handed out by `acknowledgedThroughFuture` (freeze only) | :112 |
| `lastPruningResultRef` | `NIL` | last saturation snapshot; read by the connection monitor | :125 |
| `awaitingRecovery` | false | plain field, touched only by the scheduler thread and `shutdown()` | :130 |

#### 3.2 Producer API

All four entry points return silently when `!isStreamingEnabled() || !isStarted.get()`.

| Call | Behaviour | Location |
|---|---|---|
| `openBlock(n)` | If `n` exists and is closed: ignored (this is what makes replay after restart idempotent against snapshot blocks). Otherwise a new `BlockState` is `put`, replacing any open one for `n` without subtracting its bytes. Updates `earliest` (min) and `lastProduced` (max). | CN:S/BlockBufferService.java:347-374 |
| `addItem(n, bytes, kind)` | No-op if block missing or closed. Adds length to `bufferSizeInBytes`, appends to the `BlockState`. | :384-410 |
| `closeBlock(n)` | No-op if missing or already closed. Sets `closedTimestamp`, raises `lastBlockClosed`. | :417-434 |
| `getBlockState(n)` | Plain map read; counts a "block missing" metric when `n <= lastProduced` and absent. | :442-450 |

#### 3.3 Acknowledgement

`acknowledgeBlock(blockNumber, endpoint)` (CN:S/BlockBufferService.java:531-605) is called from the gRPC reader thread
for every `BlockAcknowledgement` and for the `block_number` of every `EndOfStream`, on streaming and observing
connections.

1. Per-endpoint watermark `= max(current, blockNumber)`; ack timestamp set; any expiry cleared (:538-543).
2. `minAcksRequiredPerBlock == 1` (default): `highestAcked = max(highestAcked, blockNumber)` and return (:547-550).
3. `minAcks = k > 1`: collect every endpoint's watermark whose expiry has not passed, sort descending, take the
   k-th; fewer than k entries logs a WARN and leaves the watermark alone (:579-604). The recomputation happens only
   when some ack arrives.
4. On a raise: metrics, then `completeAcknowledgementFutures(highest)` (:614-643).

There is no comparison with `lastProducedBlockNumber` and no use of `block_root_hash`; the watermark means "every
block `<= n` is acknowledged" (`isAcked(n)` is `highestAcked >= n`, :459-461). See cn-streaming-connection-1 and
bn-publisher-handler-4. `notifyBlockNodeDisconnected` sets an expiry of
`disconnectedBlockNodeAckExpirationSeconds` (60) on that endpoint's entry unless an unexpired one from the previous
disconnect is still newer than the last ack (:492-519); the expiry only matters when `minAcks > 1`.

#### 3.4 The worker tick: prune, then saturation

A single-thread `ScheduledExecutorService` (created in `start()`, :214) runs `BufferWorkerTask` every `workerInterval`
(1 s; non-positive falls back to 1 s, :257-264), re-scheduling itself in `finally` (:1407-1425). Each tick is
`checkBuffer()` then `checkBlockDelays()` (WARN logs for blocks open longer than twice the block period or idle longer
than one block period, CN:S/BlockState.java:107-139).

`pruneBuffer()` (CN:S/BlockBufferService.java:900-1070):

```
retention = min(highestBuffered, highestAcked) - ackedBlocksToRetain + 1      # -1 if nothing acked or map empty
for n in sorted(keys):                                                         # oldest first, re-evaluated per block
    acked             = n <= highestAcked
    maxBlocksExceeded = map.size()        >  maxBlocks      # total entries, acked and unacked
    maxBytesExceeded  = bufferSizeInBytes >  maxBytes
    if   acked  and (maxBlocksExceeded or maxBytesExceeded or n < retention):           remove   # TRACE
    elif !acked and !isBackpressureEnabled() and (maxBlocksExceeded or maxBytesExceeded): remove # TRACE if closed, WARN if open
    else keep
earliestBlockNumber = lowest kept, or MIN_VALUE
# recount over what is left
for block in map.values():
    if block is lastProduced and not closed: skip
    inProgress += !closed
    if highestAcked < 0 or block.number > highestAcked: unackedCount++, unackedBytes += block.sizeBytes
facet(x, max) = { percentage = x / max * 100 (4 dp, HALF_EVEN), atActionStage = percentage >= actionStageThreshold,
                  saturated = x >= max }
```

Three facets are computed (:1020-1029): unacked block count vs `maxBlocks`, unacked bytes vs `maxBytes`, in-progress
count vs `maxInProgressBlocks`. "In progress" is any block that is not closed and is not the latest produced block,
which in practice means "waiting for its proof". An open non-latest block counts in both the in-progress and the
unacked facet.

Exact thresholds with defaults:

| Facet | Max | Action stage (`actionStageThreshold` 50 %) | Saturated (`current >= max`) | Recovered (`maxSaturationPercent <= recoveryThreshold` 85 %) |
|---|---|---|---|---|
| Unacked blocks | 150 (`<= 0` falls back to 150, :277-280) | >= 75 | >= 150 | <= 127 |
| Unacked bytes | 15 GiB (`15g`; blank or invalid falls back to 15 GiB, below 10 MiB is raised to 10 MiB, :285-320) | >= 7.5 GiB | >= 15 GiB | <= 12.75 GiB |
| In-progress blocks | 5 (`<= 1` falls back to 5, :269-272) | >= 3 | >= 5 | <= 4 |

"Recovered" uses the maximum of the three percentages, so all three must be at or below 85 %.

`checkBuffer()` (:1186-1288) compares the previous and latest result:

| Latest result | Action |
|---|---|
| saturated (any previous) | `enableBackPressure` (returns immediately unless `isBackpressureEnabled()`, :1338-1341) |
| not saturated, previous saturated | `disableBackPressureIfRecovered`: completes the future only if max saturation `<= 85 %`, otherwise sets `awaitingRecovery` (:1297-1319) |
| not saturated, `awaitingRecovery` | retry the release every tick (:1285-1287) |
| otherwise | metrics only |

`disableBackPressureIfRecovered` also returns early when `!isBackpressureEnabled()` (:1298-1301); see x-liveness-12.

#### 3.5 What "pruned" means per mode

- **BLOCKS + GRPC:** the second branch of the prune loop is unreachable, so an unacked block is never removed. Acked
  blocks are removed once they fall below the retention floor (`ackedBlocksToRetain`, default 10) or as soon as the
  map or byte total is over its ceiling.
- **Every other streaming mode, including the default:** once the map holds more than 150 entries or more than
  15 GiB, the oldest entries are removed whether acked or not, open or not, until the map is back at the ceiling.
  A removed block is unreachable for gRPC from then on (cn-block-buffer-2). The streaming worker keeps a direct
  reference to the `BlockState` it is currently sending, so removal does not interrupt that block; it only prevents
  any later `getBlockState(n)`.

#### 3.6 Back pressure

```mermaid
sequenceDiagram
    participant W as Buffer scheduler thread (1 s)
    participant B as BlockBufferService
    participant H as Handle thread
    participant R as gRPC reader thread
    W->>B: pruneBuffer() result is saturated
    W->>B: enableBackPressure() installs a new CompletableFuture (BLOCKS+GRPC only)
    H->>B: handleRound -> ensureNewBlocksPermitted()
    B-->>H: cf.get() with no timeout
    R->>B: acknowledgeBlock(n) raises the watermark
    W->>B: next tick: max saturation <= 85 %
    W->>B: cf.complete(true)
    B-->>H: returns, the round is handled
```

- `ensureNewBlocksPermitted()` (CN:S/BlockBufferService.java:722-746) blocks on `cf.get()` with no timeout. On
  `InterruptedException` it re-sets the flag and returns; on any other exception it logs and returns. Both let the
  round proceed.
- The gate is evaluated once per round and the flag is refreshed once per second. A node working through a backlog of
  rounds can therefore add several blocks after the real threshold was crossed.
- Engagement is at the saturated column above; release at the recovered column. With the default 2 s block period the
  unacked-block facet reaches 150 after about 5 minutes without acknowledgements; the in-progress facet reaches 5
  after about 10 s without a proof.
- Only two things complete the future: the scheduler tick and `shutdown()` (:238). See cn-block-buffer-1,
  cn-block-buffer-3, gap-x-tss-proof-liveness-2.

#### 3.7 Persistence

Format: `<bufferDirectory>/<epochMillis>/block-<n>.bin`, each file a 4-byte big-endian length followed by a
`BufferedBlock` protobuf (number, opened/closed timestamps, block period, `BlockBytes{items}`, `is_acknowledged`)
(CN:S/BlockBufferIO.java:233-294).

Write path (`persistBufferImpl`, CN:S/BlockBufferService.java:857-886):

1. Return if `isBufferPersistenceEnabled` is false, or if another persist is in flight (`isPersistInProgress` CAS).
2. Collect blocks that are closed **and** `> highestAcked`. If none, return without touching disk (:874-877;
   cn-block-buffer-6).
3. `BlockBufferIO.write`: create a new directory named with the current epoch millis, write each block with
   `Files.write(CREATE_NEW)` from a fully materialised byte array, then walk the root and delete everything that is not
   the new directory (CN:S/BlockBufferIO.java:206-224, :302-332). No temp file, rename, fsync or checksum
   (cn-block-buffer-7).

Triggers: every `StateWriteToDiskCompleteNotification` (platform default `saveStatePeriod` = 900 s,
CN:platform-sdk/consensus-state/src/main/java/org/hiero/consensus/state/config/StateConfig.java:68) and `shutdown()`.
The 1 s worker never persists, whatever the config Javadoc says (cn-block-buffer-12).

Read path (`loadBufferFromDisk`, :751-810, at `start()`): pick the directory with the numerically largest name
(CN:S/BlockBufferIO.java:97-120), parse each file strictly, skip any that fail, rebuild each block as closed, and
`putIfAbsent`. `lastProduced` and `lastBlockClosed` are raised; `earliestBlockNumber` and `bufferSizeInBytes` are
handled differently: bytes are added, `earliest` is left for the first prune tick. Every loaded block is unacked
(the writer only ever writes blocks above the watermark, so the `isAcknowledged` branch at :788-790 never fires).

#### 3.8 Start and shutdown

- `start()` (:201-216): only if streaming is enabled and not already started; load snapshot (failure is logged, not
  fatal); create the scheduler; schedule the first tick. Called from `BlockNodeConnectionManager.start()`
  (CN:S/BlockNodeConnectionManager.java:269).
- `shutdown()` (:222-252): persist; `execSvc.shutdownNow()`; clear the map; complete the back pressure future; reset
  `highestAcked`, per-node watermarks, `lastProduced`, `lastBlockClosed`, `earliest`, saturation, byte counter; fail
  every outstanding ack future with `IllegalStateException`. After this `isStarted` is false, so producer calls are
  discarded silently (cn-block-production-12).

### 4. One connection: BlockNodeStreamingConnection / BlockNodePublisherConnection

A streaming connection owns one `PbjGrpcClient` (one socket), one `GrpcCall`, one worker thread and one
virtual-thread-per-task executor. Nothing is pooled or reused across connections.

#### 4.1 State machine

`ConnectionState` is `UNINITIALIZED(0) -> READY(1) -> ACTIVE(2) -> CLOSING(3) -> CLOSED(4)`; `CLOSING` and `CLOSED`
are terminal (CN:S/ConnectionState.java:16-36). `updateConnectionState(expected, new)` throws
`IllegalConnectionStateTransition` for a backward move, returns `false` if `expected` does not match or the CAS loses,
and on success runs `onActiveStateTransition()` when the new state is `ACTIVE`
(CN:S/AbstractBlockNodeConnection.java:222-266).

```mermaid
stateDiagram-v2
    [*] --> UNINITIALIZED: constructed by the monitor thread
    UNINITIALIZED --> READY: initialize() built client and call within 3 s
    UNINITIALIZED --> CLOSING: initialize() threw, manager closes with INTERNAL_ERROR
    READY --> ACTIVE: manager promotes, worker thread starts, BlockNode.onActive
    READY --> CLOSING: close() before promotion
    ACTIVE --> CLOSING: close(reason, callOnComplete, endStreamCode) wins the CAS
    CLOSING --> CLOSED: completeRequests, client.close, executor shutdown
    CLOSED --> [*]: notifyConnectionClosed, postClose
    note right of ACTIVE
        Only state in which sendRequest writes.
        EndStream is sent while still ACTIVE,
        before the CAS to CLOSING.
    end note
    note right of CLOSING
        onNext is still processed here.
        It is dropped only in CLOSED.
    end note
```

#### 4.2 Establishment

1. The monitor constructs the connection with `initialBlockToStream = BlockNode.wantedBlock()`
   (CN:S/BlockNodeConnectionManager.java:1204-1214). The constructor sets the cursor only if the value is not -1 and
   computes `autoResetTimestamp = now + streamResetPeriod - random[0, streamResetPeriodJitter)` (24 h, 30 min); the
   jitter is ignored with a WARN if it is not smaller than the period (CN:S/BlockNodeStreamingConnection.java:129-138,
   :179-197).
2. `initialize()` is `synchronized` and submits one task to the connection's executor: build the client
   (`grpcOverallTimeout` 30 s is passed as Helidon connect timeout and PBJ read timeout, with the connection id as the
   `hiero-correlation-id` metadata), then `client.publishBlockStream(this)` and store the call in `requestCallRef`.
   The caller waits `connectionManagementTimeout` (3 s; non-positive falls back to 3 s) and on timeout cancels the
   task and throws (CN:S/BlockNodePublisherConnection.java:161-204, CN:S/BlockStreamingBase.java:87-94). Success moves
   the state to `READY`.
3. The manager calls `updateConnectionState(ACTIVE)`. `onActiveStateTransition()` closes the connection with
   `INTERNAL_ERROR` if there is no call; otherwise `startWorkerThread()` then
   `connectionManager.notifyConnectionActive(this)` -> `BlockNode.onActive`
   (CN:S/BlockNodePublisherConnection.java:206-219).

There is no application handshake. The first bytes on the stream are the first `block_items` request.

#### 4.3 The cursor

`streamingBlockNumber` (`AtomicLong`, initial -1, CN:S/BlockNodeStreamingConnection.java:67) is the only shared
"what to send next" state. Writers:

| Writer | Thread | Operation |
|---|---|---|
| constructor | monitor | `set(wantedBlock)` when the probe result is fresh (younger than `wantedBlockExpirationMillis`, 2000 ms, CN:S/BlockNode.java:560-575) |
| `switchBlockIfNeeded` | worker | CAS `-1 -> lastProducedBlockNumber` when no start block was given (:1175-1184) |
| `maybeAdvanceBlock` | worker | CAS `N -> N+1` after a successful `BlockEnd(N)` (:943-951) |
| `acknowledgeBlocks(n, true)` | reader | `max(current, n+1)` when `n > lastProduced || n > current` (:302-319) |
| `handleSkipBlock` | reader | CAS `n -> n+1` only if `n == current` (:389-395) |
| `handleResendBlock` | reader | `set(n)` if block `n` is in the buffer (:416-417) |
| `handleBlockNodeBehind` | reader | `set(n+1)` if block `n+1` is in the buffer (:472-478) |

The worker reconciles at the top of every `doWork()` and right after a `BlockEnd`. `switchBlockIfNeeded` compares only
block numbers (`block.blockNumber() == cursor` returns early, :1191-1194), so setting the cursor to the block the
worker is already on changes nothing.

With no fresh `wantedBlock`, a new connection starts at the block **currently being produced**, not at the oldest
unacknowledged block; the BN is expected to pull the cursor back with `BehindPublisher` or `ResendBlock`
(spec-conformance-13).

#### 4.4 Worker loop

`ConnectionWorkerLoopTask` (CN:S/BlockNodeStreamingConnection.java:605-1225) on a daemon platform thread named
`bn-conn-worker-<connectionId>` (:149-155):

```
loop:
    if state is terminal: exit
    shouldSleep = doWork()
    if state is terminal: exit
    if shouldSleep: Thread.sleep(connectionWorkerSleepDuration)       # 10 ms
  catch InterruptedException: re-set the interrupt flag, WARN, loop   # :658-660
  catch Exception:            WARN, loop                              # :661-663, Errors are not caught
```

`doWork()` (:678-804):

1. Record a heartbeat timestamp.
2. `switchBlockIfNeeded()` (:1174-1224): resolve the cursor; if the worker's `block` is not the cursor block, load
   `getBlockState(cursor)`. If it is null **and** `cursor < earliest buffered`:
   `close(BLOCK_NODE_BEHIND, true, TOO_FAR_BEHIND)`. Otherwise `resetForBlockStart(false)` (item index 0, pending
   cleared, request counter 1, attempt 1) whether or not the block was found.
3. `block == null`: if `closeAtNextBlockBoundary` is set, `close(pendingReason or UNKNOWN, true, RESET)`. Return `true`
   (sleep, poll again). A cursor that points at a number the buffer does not hold and that is not below `earliest` is
   polled forever (cn-block-buffer-5).
4. Drain `while ((item = block.bufferedItem(itemIndex)) != null)`:
   - `itemSize = item.size() + streamingRequestItemPaddingBytes` (5); a pending request starts at
     `streamingRequestPaddingBytes` (100). Soft limit, hard limit and both paddings are captured when the worker is
     constructed (:621-628).
   - `itemSize > hardLimit`: flush what is pending, log `!!! FATAL`, `close(INTERNAL_ERROR, true, ERROR)` (:734-759).
   - `pending + itemSize >= softLimit`: send the pending request first, then start a new one with this item, so an
     item between the soft and hard limits travels alone (:760-788).
   - otherwise append.
   The loop does not look at the cursor; a cursor change made by a response takes effect after the drain.
5. `maybeSendPendingRequest()` (:829-852): send if the block is closed and fully drained, or if
   `now - lastSendTimeMillis >= maxRequestDelay` (100 ms).
6. `maybeAdvanceBlock()` (:911-956): only when nothing is pending, the block is closed and every item was sent. Send
   `end_of_block{N}` as its own request. On success: if `closeAtNextBlockBoundary`, `close(reason, true, RESET)`; else
   CAS the cursor and `switchBlockIfNeeded()`.
7. Return `block == null || block.itemCount() == itemIndex`, i.e. sleep only when caught up.

Cadence that follows: an item added to an open block waits up to 10 ms to be noticed and up to 100 ms to be flushed;
the proof and `BlockEnd` leave within one 10 ms poll of `closeBlock`. On closed blocks the loop never sleeps and sends
whole blocks back to back, one request per ~2 MiB plus one `BlockEnd` per block, without waiting for any response
(cn-streaming-connection-10).

If a response moves the cursor while the worker is mid-way through an open block, step 5 may still send that block's
pending items, step 6 does nothing (block not finished), and the next `doWork()` switches block and resets. The old
block is left on the wire without a `BlockEnd`, followed by the new block's header.

Request building (`trySendPendingRequest`, :966-1135): build `PublishStreamRequestBytes{block_items}` from references to
the stored item bytes, take the real `protobufSize()`. If it exceeds the soft limit with more than one item, drop the
last item (decrementing `itemIndex`) and recurse; if it exceeds the hard limit, `close(INTERNAL_ERROR, true, ERROR)`.
Then `sendRequest` with `timeout = calculateRequestTimeout(reqBytes)`.

#### 4.5 sendRequest and its timeout

```
timeoutMillis = min( opTimeoutBaseMillis + ((bytes / 1024) + 1) * opTimeoutMicrosPerKilobyte / 1000 , opTimeoutMaxMillis )
              = min( 2000 + (KiB + 1) * 0.25 , 30000 )        # CN:S/BlockNodePublisherConnection.java:232-243
```

About 2.0 s for a `BlockEnd`, about 2.5 s for a 2 MiB request, and the 30 s cap is reached near 112,000 KiB.

`sendRequest` (:510-616): if the state is not `ACTIVE` or there is no call, return `CONNECTION_CLOSED` without
writing. Otherwise submit `call.sendRequest(request, false)` to the per-connection executor (a new virtual thread) and
`future.get(timeoutMillis)`.

| Outcome | `sendRequest` does | Caller (worker) does |
|---|---|---|
| completes | `SUCCESS`; WARN if slower than `slowRequestThresholdMillis` (250); record proof-sent time for the block if the request carried the proof (:158-176) | `resetForNextRequest()`, `lastSendTimeMillis = now` |
| `TimeoutException` | `future.cancel(true)`; add to the timeout window; if the window (60 s) now holds `>= 3`: `close(TIMEOUT, true, ERROR)` and `TIMEOUT_CLOSE`; else `TIMEOUT` (:708-777) | on `TIMEOUT`: `resetForBlockStart(true)`, i.e. the block is re-sent from its header on the same stream with `blockAttemptNumber + 1` (:1071-1077, :884-889) |
| exception, state still `ACTIVE` | rethrow as `RuntimeException` (:625-648) | `close(CONNECTION_ERROR, callOnComplete, ERROR)`; `callOnComplete` is `false` for `UncheckedIOException` and for a `BlockEnd` failure, `true` otherwise (:898-901, :1088-1132) |
| exception or interrupt, state not `ACTIVE` | `FAILURE` / `WAIT_INTERRUPT` | WARN, loop continues until the state is terminal |

"Sent" means the write call returned, not that the block node has the bytes. The interaction of the cancel with a
partially written message is cn-streaming-connection-3; the throughput assumption in the formula is x-performance-1.

#### 4.6 Response handlers

`onNext` (:519-567) runs on the gRPC reader thread. It drops the response only if the state is `CLOSED`.

**BlockAcknowledgement{block_number}** (`handleAcknowledgement`, :204-234)

1. `acknowledgeBlocks(n, maybeJump = true)`: `bufferService.acknowledgeBlock(n, streamingEndpoint)`; if the global
   watermark moved, record header/closed/sent-to-ack latencies for the newly covered blocks still in the buffer;
   then the cursor jump described in 4.3. The jump is decided on this connection's ack value, not on the global
   watermark (:278-320).
2. `BlockNodeStats.recordAcknowledgementAndEvaluate` (CN:S/BlockNodeStats.java:218-255): look up the proof-sent time
   recorded for exactly block `n`, drop all entries `<= n`. No entry: nothing counted. Latency
   `> highLatencyThreshold` (30 s) increments a consecutive counter, otherwise resets it; reaching
   `highLatencyEventsBeforeSwitching` (5) resets the counter and returns `shouldSwitch`.
3. `shouldSwitch`: `close(BLOCK_NODE_HIGH_LATENCY, true, TIMEOUT)`.

This check runs only when an ack arrives. There is no timer for a missing ack (cn-streaming-connection-2).

**EndOfStream{status, block_number}** (`handleEndOfStream`, :327-377)

1. `acknowledgeBlocks(block_number, maybeJump = false)`: the value is fed to the same ack watermark.
2. `BlockNodeStats.addEndOfStreamAndCheckLimit`: append now, evict entries older than `endOfStreamTimeFrame` (30 s),
   limit exceeded when the count is `> maxEndOfStreamsAllowed` (5). The window lives on the `BlockNode`, so it spans
   connections. Exceeded: `close(TOO_MANY_END_STREAM_RESPONSES, true, null)` (EXTENDED cool down).
3. Otherwise by code: `TIMEOUT`, `DUPLICATE_BLOCK`, `BAD_BLOCK_PROOF`, `INVALID_REQUEST` ->
   `close(TRANSIENT_END_STREAM_RECEIVED, true, null)` (no cool down); every other code, including `SUCCESS`, `ERROR`,
   `PERSISTENCE_FAILED`, `UNKNOWN` and unrecognised values -> `close(END_STREAM_RECEIVED, true, null)` (BASIC cool down).

The CN never answers an `EndOfStream` with its own `EndStream`. See cn-streaming-connection-6.

**SkipBlock{block_number}** (`handleSkipBlock`, :383-401): CAS `n -> n+1` only if `n` equals the cursor; otherwise
logged at DEBUG and ignored. The worker notices at its next `doWork()`.

**ResendBlock{block_number}** (`handleResendBlock`, :410-433): if `getBlockState(n) != null`, `cursor.set(n)`. If not:
`n < earliest` -> `close(BLOCK_NODE_BEHIND, true, TOO_FAR_BEHIND)`; else `close(INTERNAL_ERROR, true, ERROR)`. There is
no rate limit and no memory of where the cursor was (x-liveness-10, cn-streaming-connection-8).

**BehindPublisher{block_number}** (`handleBlockNodeBehind`, :442-494)

1. `shouldIgnoreBehindPublisher` (CN:S/BlockNodeStats.java:150-183): evict timestamps older than
   `behindPublisherTimeFrame` (30 s); if none remain, clear the ignore deadline; if now is before the ignore deadline,
   ignore the message; else set the deadline to `now + behindPublisherIgnorePeriod` (5 s) and continue.
2. `addBehindPublisherAndCheckLimit`: count `> maxBehindPublishersAllowed` (3) in the window ->
   `close(BLOCK_NODE_BEHIND, true, RESET)`.
3. `blockToStream = block_number + 1` (`Long.MAX_VALUE` maps to 0). In the buffer: `cursor.set(blockToStream)`. Not in
   the buffer: `< earliest` -> `close(BLOCK_NODE_BEHIND, true, TOO_FAR_BEHIND)`; else
   `close(INTERNAL_ERROR, true, ERROR)`.

**Anything else:** metric and WARN.

**Transport callbacks** (CN:S/BlockNodePublisherConnection.java:250-299): `onSubscribe` requests `Long.MAX_VALUE`;
`onError` (ignored in a terminal state) -> `close(CONNECTION_ERROR, true, null)`; `onComplete` is swallowed if this
side started the shutdown (`streamShutdownInProgress`), otherwise `close(CONNECTION_ERROR, true, null)`.

#### 4.7 Close path

`close(reason, callOnComplete, endStreamCode)` (CN:S/BlockNodePublisherConnection.java:309-360) runs on whichever
thread decided to close:

1. Read the state; return if terminal.
2. If `endStreamCode != null`: `sendEndStream` (:468-508). It sets `isEndStreamSent` first, builds
   `EndStream{code, earliest_block_number = buffer earliest, latest_block_number = highest acked}` (both -1 when
   unset) and goes through `sendRequest`, so it can block for the full request timeout and it runs while the state is
   still `ACTIVE`, possibly concurrently with the worker's own write (x-concurrency-3, cn-streaming-connection-4).
3. CAS `observedState -> CLOSING`; if another thread got there first, return.
4. `closeRequestClient(callOnComplete)` (:409-458): when `callOnComplete`, run `call.completeRequests()` on the
   executor, bounded by `connectionManagementTimeout` (3 s); clear `requestCallRef`.
5. `client.close()`; `blockingIoExecutor.shutdown()`, `awaitTermination(5 s)` (hard-coded), `shutdownNow()`.
6. State `CLOSED`; `connectionManager.notifyConnectionClosed(this)`; `postClose()` logs the per-connection counters.

Only step 6 tells the manager. From the decision to the notification the bound is roughly request timeout + 3 s + 5 s
(cn-streaming-connection-5, cn-transport-13).

All close triggers for a streaming connection:

| Trigger | Thread | CloseReason (cool down) | EndStream sent |
|---|---|---|---|
| `EndOfStream` with a "transient" code | reader | `TRANSIENT_END_STREAM_RECEIVED` (none) | none |
| `EndOfStream` with any other code | reader | `END_STREAM_RECEIVED` (BASIC) | none |
| 6th `EndOfStream` from this node within 30 s | reader | `TOO_MANY_END_STREAM_RESPONSES` (EXTENDED) | none |
| 5 consecutive acks slower than 30 s | reader | `BLOCK_NODE_HIGH_LATENCY` (BASIC) | `TIMEOUT` |
| `ResendBlock` / `BehindPublisher` for a block below the buffer | reader | `BLOCK_NODE_BEHIND` (BASIC) | `TOO_FAR_BEHIND` |
| `ResendBlock` / `BehindPublisher` for a block absent but not below the buffer | reader | `INTERNAL_ERROR` (BASIC) | `ERROR` |
| 4th accepted `BehindPublisher` within 30 s | reader | `BLOCK_NODE_BEHIND` (BASIC) | `RESET` |
| `onError`, or `onComplete` not self-initiated | reader | `CONNECTION_ERROR` (BASIC) | none |
| Cursor block below the buffer | worker | `BLOCK_NODE_BEHIND` (BASIC) | `TOO_FAR_BEHIND` |
| Item or request above the hard limit | worker | `INTERNAL_ERROR` (BASIC) | `ERROR` |
| Exception from a send while `ACTIVE` | worker | `CONNECTION_ERROR` (BASIC) | `ERROR` |
| 3rd send timeout within 60 s | sending thread | `TIMEOUT` (BASIC) | `ERROR` |
| Block boundary reached after `closeAtBlockBoundary(reason)` | worker | `PERIODIC_RESET`, `CONFIG_UPDATE`, `HIGHER_PRIORITY_FOUND`, `NEW_CONNECTION`, `SHUTDOWN` (none) or `BUFFER_SATURATION` (BASIC) | `RESET` |
| `initialize()` failed | monitor | `INTERNAL_ERROR` (BASIC) | none |

`closeAtBlockBoundary(reason)` (CN:S/BlockNodeStreamingConnection.java:577-587) only sets a flag and a reason (first
caller wins). It is acted on solely by the worker, at `block == null` or right after a successful `BlockEnd`. A
connection whose worker has died, or whose current block never closes, never reaches that point
(cn-streaming-connection-7).

### 5. BlockNodeConnectionManager

#### 5.1 What it holds

| State | Meaning | Location |
|---|---|---|
| `activeStreamingConnectionRef` | the one active streaming connection, or null | CN:S/BlockNodeConnectionManager.java:82 |
| `nodes : ConcurrentHashMap<BlockNodeEndpoint, BlockNode>` | keyed by streaming `address:port` | :103 |
| `globalCoolDownTimestampRef` | no non-forced switch before this instant | :120 |
| `bufferSaturationRef` | saturation sample from the previous monitor tick | :128 |
| `activeConfigRef` | last applied `block-nodes.json` version | :718-781 |
| `activeObservingConnections` | observers, only when `minAcksRequiredPerBlock > 1` | :918-1001 |

`BlockNode` (per endpoint, outlives connections): current configuration, `isTerminated`, cool-down deadline, refs to
its active streaming and observing connection, the last probed `WantedBlock{blockNumber, timestamp}`, up to 5 closed
connection histories, and a `BlockNodeStats` (EndOfStream and BehindPublisher windows, proof-sent timestamps capped at
100 entries, consecutive high-latency counter).

`isStreamingCandidate()` = not terminated, not in cool down, and **no active streaming connection on this node**
(CN:S/BlockNode.java:238-240). The currently active node is therefore never a candidate for its own replacement.

#### 5.2 Monitor loop

Thread `bn-conn-monitor` (daemon platform thread, started in `start()`, :275-279):
`while (isConnectionManagerActive) { updateConnectionIfNeeded(); sleep(connectionMonitorCheckIntervalMillis); }`
(200 ms; :504-527). An exception in the body is logged and the sleep still happens. Everything below runs
synchronously on this thread, including probes, connects and some closes.

`updateConnectionIfNeeded()` (:549-635):

1. Metrics: connection counts, active connection IPv4 (`ipV4AddressAsInt()` resolves the host with
   `InetAddress.getByName` until it succeeds once, CN:S/AbstractBlockNodeConnection.java:104-146; cn-transport-11).
2. `checkActiveStreamingConnectionStalled`: if the worker heartbeat is older than `connectionStallThresholdMillis`
   (500), log a WARN. Nothing else (:864-885; x-liveness-13).
3. Evaluate triggers in this order. Each can overwrite `closeReason`; only one sets `criteria`:

| Bit | Condition | Sets |
|---|---|---|
| `NO_ACTIVE_CONNECTION` | `activeStreamingConnectionRef.get() == null` | forces selection (ignores the global cool down) |
| `UPDATED_CONFIG` | `isConfigUpdated()` returned true (it applies the diff as a side effect, 5.6) | `CONFIG_UPDATE` |
| `BUFFER_ACTION_STAGE` | `isBufferUnhealthy()` | `BUFFER_SATURATION` |
| `HIGHER_PRIORITY_CONNECTION` | some other node `isStreamingCandidate()` with a numerically lower priority than the active node (:835-855) | `HIGHER_PRIORITY_FOUND`, `criteria = MinimumPriority(active.priority - 1)` |
| `AUTO_RESET` | `now > active.autoResetTimestamp()`; also calls `active.closeAtBlockBoundary(PERIODIC_RESET)` immediately (:895-911) | `PERIODIC_RESET` |
| `OBSERVERS_CHANGED` | observer count differs from target (0 when `minAcks <= 1`) | observers only |

4. If the only bit is `OBSERVERS_CHANGED`, refresh observers. Otherwise
   `selectNewStreamingBlockNode(force, criteria, closeReason, active)` then refresh observers (:603-624).

`isBufferUnhealthy()` (:788-827) reads `latestBufferSaturationInfo()` and swaps it into `bufferSaturationRef`. It
returns true when the unacked-blocks facet or the unacked-bytes facet is at the action stage **and** its percentage is
`>=` the previous sample's. The in-progress facet is deliberately excluded. The buffer recomputes once per second and
the monitor samples every 200 ms, so most comparisons are of a sample with itself (cn-connection-manager-4).
`blockStream.buffer.actionGracePeriod` is not read by any code on this path (x-liveness-13).

#### 5.3 Selection

`selectNewStreamingBlockNode` (:1526-1603):

1. `pruneNodes()`: drop `BlockNode`s that are terminated and hold no connection refs.
2. Not forced and `now < globalCoolDown`: return false.
3. Candidates: every node with `isStreamingCandidate()`; under `MinimumPriorityCriteria(p)` also
   `priority <= p`. None: return false.
4. `getNextPriorityStreamingBlockNode(candidates)` (:300-348): group by priority, ascending. For each group call
   `findAvailableStreamingNode` (:379-437):
   - `fetchBlockNodeStatus(group)` (:1410-1515): one `BlockNodeServiceConnection` per node, tasks run in parallel on
     the manager's shared virtual-thread executor through `invokeAll` with a batch timeout of
     `connectionManagementTimeout + blockNodeStatusTimeout + 500 ms` = 4.5 s. Each task is `initialize()` (new client,
     bounded 3 s), `getBlockNodeStatus()` (unary `serverStatus`, bounded 1 s), `close()`. Every result is passed to
     `BlockNode.onServerStatusCheck`: reachable stores `WantedBlock{nextExpectedBlock, now}`; unreachable applies a
     BASIC cool down (CN:S/BlockNode.java:544-550). Only `next_expected_block` is read from the response
     (CN:S/BlockNodeServiceConnection.java:326-331).
   - `isBlockNodeWithinRange(node, wanted, earliest, lastProduced)` (:1357-1408): `lastProduced == -1` -> in range;
     `wanted < -1` -> out; `wanted != -1 && wanted < earliest` -> out, with a cool down sized by how far behind
     (5.5); else in range. `wanted == -1` is in range.
   - With `lastProduced == -1` every eligible node is "in range". Otherwise nodes with `wanted <= lastProduced` are
     in-range candidates; if there are none, the nodes with the lowest `wanted` are remembered as "ahead" candidates.
   - First group with an in-range candidate: pick one **uniformly at random** and stop. Groups are probed one after
     another, so a dead group costs up to 4.5 s before the next is tried.
5. If no group had an in-range candidate: pick at random among the globally lowest-`wanted` ahead candidates, or
   return null.

Probe latency is measured but used only to rank observers (`sortBlockNodes`, :1318-1345), never for the streaming
choice (cn-connection-manager-7).

#### 5.4 Promotion

`tryUpdateNewStreamingConnection` (:1193-1248), still on the monitor thread:

```mermaid
sequenceDiagram
    participant M as bn-conn-monitor
    participant N as new connection
    participant O as old connection (may be null)
    M->>N: new(initialBlock = node.wantedBlock())
    M->>N: initialize() (up to 3 s)
    alt initialize throws
        M->>N: close(INTERNAL_ERROR, true, null)
        Note over M: node gets a BASIC cool down, return false
    else ok
        M->>N: updateConnectionState(ACTIVE): worker starts, BlockNode.onActive
        M->>M: activeStreamingConnectionRef.set(N)
        M->>O: closeAtBlockBoundary(closeReason)
        M->>M: close any observer on that node, globalCoolDown = now + 10 s
    end
```

- The ACTIVE transition precedes the ref assignment (:1225-1226; x-concurrency-4). `BlockNode.onActiveStreaming`
  un-registers a connection that is already `CLOSED` by the time registration completes
  (CN:S/BlockNode.java:383-395), which covers the node-level ref but not the manager-level one.
- Old and new overlap: the new connection streams from its own start block while the old one finishes its current
  block and then sends `EndStream(RESET)`.
- A failover costs a status probe connection per probed node plus the streaming connection, each a fresh TCP (and TLS)
  handshake.

`notifyConnectionClosed` (:460-480), called from the closing thread: CAS `activeStreamingConnectionRef` from that
connection to null; `blockBufferService.notifyBlockNodeDisconnected(endpoint)`; `BlockNode.onClose` -> cool down if
the reason is deviant. The next monitor tick sees `NO_ACTIVE_CONNECTION` and runs a forced selection.

#### 5.5 Cool downs

| Source | Type | Default duration |
|---|---|---|
| Close with `CONNECTION_ERROR`, `INTERNAL_ERROR`, `END_STREAM_RECEIVED`, `BLOCK_NODE_BEHIND`, `BLOCK_NODE_HIGH_LATENCY`, `BUFFER_SATURATION`, `TIMEOUT` | BASIC | `basicNodeCoolDownSeconds` = 15 |
| Close with `TOO_MANY_END_STREAM_RESPONSES` | EXTENDED | `extendedNodeCoolDownSeconds` = 30 |
| Close with `TRANSIENT_END_STREAM_RECEIVED`, `CONFIG_UPDATE`, `HIGHER_PRIORITY_FOUND`, `PERIODIC_RESET`, `NEW_CONNECTION`, `SHUTDOWN`, `UNKNOWN`, `OBSOLETE`, `IDLE_RECEIVE` | none | 0 |
| Status probe unreachable or timed out | BASIC | 15 |
| Probe in reach but `wanted < earliest` by `>= round(maxBlocks * numBlocksBehindHighThreshold / 100)` = 53 blocks | EXTENDED | 30 |
| ... by `>= round(maxBlocks * numBlocksBehindLowThreshold / 100)` = 30 blocks | BASIC | 15 |
| ... by 1 to 29 blocks | none | 0 (re-probed on every tick that runs a selection; cn-connection-manager-6) |
| Any successful promotion | global | `globalCoolDownSeconds` = 10, skipped by forced selection |

(CN:S/CloseReason.java:13-81, CN:S/BlockNode.java:608-665.) A cool down is an absolute deadline; a later deadline
replaces an earlier one, a shorter one never shortens it, and `onConfigUpdate` clears it. Durations are fixed: no
backoff, no jitter, no escalation (cn-connection-manager-2). The only deliberate randomness in the whole stack is the
periodic reset jitter and the random pick within a priority group.

#### 5.6 block-nodes.json load and reload

`BlockNodeConfigService` (CN:S/BlockNodeConfigService.java) loads `<blockNodeConnectionFileDir>/block-nodes.json`
(default dir `data/config`) at `start()` and then on file events from a JDK `WatchService` on a daemon thread
`BlockNodesConfigWatcher` (:109-143, :313-365). It publishes a `VersionedBlockNodeConfigurationSet` with an in-memory
monotonic version.

| Situation | Result | Location |
|---|---|---|
| File missing at load | WARN, previous config kept | :181-184 |
| Read or JSON parse error | WARN, previous kept | :189-192 |
| Parsed, `nodes` empty | new version with an empty list (terminates every node) | :194-203 |
| One entry fails validation | that entry skipped, the rest applied | :211-224 |
| Every entry fails | previous kept | :226-229 |
| Duplicate `address:streamingPort` | whole file rejected, previous kept | :231-243 |
| `ENTRY_DELETE` for the file | new version with an empty list | :337-342 |
| `InterruptedException`, `ClosedWatchServiceException`, or `key.reset() == false` | `shutdown()`: `latestConfigRef = null`, watcher exits and is never restarted | :348-361, :149-169 |
| `register` fails at start | watcher not started; initial load result kept | :135-139 |

Entry validation (CN:S/config/BlockNodeConfiguration.java:95-109 and following): address non-blank, ports `>= 1`,
priority `>= 0`, soft limit `> 0`; service port defaults to the streaming port; soft limit defaults to 2 MiB (:17);
hard limit defaults to `blockNode.defaultMessageHardLimitBytes`.

The monitor applies changes in `isConfigUpdated()` (CN:S/BlockNodeConnectionManager.java:718-781):

- `latest == null && active != null`: `onTerminate(CONFIG_UPDATE)` on every node, `activeConfigRef = null`
  (cn-connection-manager-1).
- `latest.version > active.version` (or no active config): unknown endpoint -> new `BlockNode`; known endpoint with
  `!equals` config -> `onConfigUpdate` (swap config, clear cool down, `closeAtBlockBoundary(CONFIG_UPDATE)` on its
  streaming connection, close its observer, CN:S/BlockNode.java:262-268); endpoint no longer listed ->
  `onTerminate(CONFIG_UPDATE)`.
- `activeConfigRef` advances only if a change was detected.

Any detected change sets `UPDATED_CONFIG`, which runs a non-forced selection over all candidates with `AnyCriteria`,
i.e. it can move the stream to a different node even if the active node's entry did not change
(cn-connection-manager-3, cn-connection-manager-8).

#### 5.7 Observers (only when `minAcksRequiredPerBlock > 1`)

Target observer count equals `minAcks`. Too few: probe all observing candidates, rank in-range ones by probe latency,
open `BlockNodeObservingConnection`s. If exactly one is missing and a streaming connection exists, the attempt is
rate-limited by `idealObserversCoolDownSeconds` (30). An observer sends `AcknowledgeOnly{last produced}` once per
block period, feeds acks into the same `acknowledgeBlock`, and closes itself with `IDLE_RECEIVE` after
`maxObserverIdleSeconds` (30) without ack progress (CN:S/BlockNodeConnectionManager.java:918-1001,
CN:S/BlockNodeObservingConnection.java:236-330). With the default `minAcks = 1` none of this runs except pruning
stray observers. The findings are in the gap-x-multi-ack-observer-mode series.

#### 5.8 Manager start and shutdown

- `start()` (:246-282): requires streaming enabled; replaces the shared executor if a previous shutdown nulled it;
  `blockBufferService.start()`; `blockNodeConfigService.start()`; start the monitor thread. Invoked when the Dagger
  singleton is provisioned (CN:B/BlockStreamModule.java:58-76).
- `shutdown()` (:214-240), in this order: `shutdownNow()` on the shared executor; `blockNodeConfigService.shutdown()`;
  `blockBufferService.shutdown()` (snapshot, then clear); null the monitor thread ref;
  `onTerminate(SHUTDOWN)` on every node; null the active ref; clear observers. The monitor loop exits at its next
  `isConnectionManagerActive` check. Streaming connections are only flagged with `closeAtBlockBoundary(SHUTDOWN)`:
  the worker closes the stream when its current block is absent or already closed. Because the buffer was stopped
  first, an open block can no longer receive its proof (`addItem` and `closeBlock` return early once `isStarted` is
  false, CN:S/BlockBufferService.java:388, :418), so a worker that is mid-way through an open block never reaches a
  boundary (cn-connection-manager-9, bn-server-runtime-4 for the peer side).

### 6. Transport and TLS

#### 6.1 Client construction

`BlockNodeClientFactory.buildPbjClient` (CN:S/BlockNodeClientFactory.java:70-106):

1. Pick port and TLS block by client type: streaming port + `streamingTls`, or service port + `serviceTls`.
2. `tlsConfig.toTls()`; scheme `https` if TLS is enabled, else `http`.
3. `WebClient.builder().baseUri(scheme://address:port).tls(tls).addProtocolConfig(http2).addProtocolConfig(grpc).connectTimeout(grpcOverallTimeout).build()`.
4. `new PbjGrpcClient(webClient, pbjConfig)` where `pbjConfig` has `readTimeout = grpcOverallTimeout`, authority
   derived from the URI, content type `application/grpc`, and for `ZSTD` the request encoding `zstd` plus
   `GrpcCompression.getDecompressorNames()` (:116-126). Whether `zstd` is actually negotiated is x-performance-7.

The request type on the wire is `PublishStreamRequestBytes`, a twin of `PublishStreamRequest` whose item set is
`repeated bytes`, so items serialised once at production are forwarded without re-encoding
(CN:S/BlockStreamPublishBytesClient.java, CN:S/BlockNodeStreamingConnection.java:973-979).

#### 6.2 TLS modes

| `block-nodes.json` TLS block | Behaviour | Location |
|---|---|---|
| absent | plaintext (`DISABLED`) | CN:S/config/BlockNodeConfiguration.java:73-76 |
| `enabled: true`, no fingerprint | Helidon default `Tls`: platform trust store and hostname verification | CN:S/config/BlockNodeTlsConfiguration.java:94-96 |
| `enabled: true` + `certificate_sha384` | custom `SSLContext` with one trust manager that accepts the chain iff SHA-384 of the leaf certificate equals the pin and the certificate is within its validity period; hostname verification off | :97-116, CN:S/config/PinnedCertificateTrustManager.java:55-69 |
| service port == streaming port | one TLS state for both APIs; a TLS-enabled side wins over a disabled side, logged at load | CN:S/config/BlockNodeConfiguration.java:77-90, CN:S/BlockNodeConfigService.java:275-307 |

The CN presents no client certificate or token. Its only self-identification is the `hiero-correlation-id` header.
One pin per endpoint, no backup pin (cn-transport-7). A new `Tls` object is built for every client.

#### 6.3 What the wire path does with one request **[lib]**

- `PbjGrpcCall.sendRequest` serialises, compresses per message, prefixes the 5-byte gRPC header and calls
  `Http2ClientStream.writeData`, which splits into DATA frames of at most 16,384 bytes and blocks between frames when
  the HTTP/2 send window is exhausted (bounded by Helidon's `flowControlBlockTimeout`, default 15 s, which is longer
  than the CN send timeout for any request under about 52,000 KiB, so the CN timeout fires first).
- The Helidon client socket default is `TCP_NODELAY = false`; the CN factory sets no socket options (x-performance-3).
- Keep-alive: the PBJ receive loop polls with `readTimeout` (30 s) and writes one HTTP/2 PING on each timeout; nothing
  waits for the PING ACK (gap-x-quiescence-idle-windows-7). The per-node `client_http_config.ping*` and
  `client_grpc_config.*` values are passed to the `WebClient` builder (CN:S/config/BlockNodeHelidonHttpConfiguration.java:78-91,
  CN:S/config/BlockNodeHelidonGrpcConfiguration.java:60-70) but the PBJ client path does not consult them
  (cn-transport-5).
- `:scheme` and ALPN handling are described in cn-transport-6.

What is certain from CN code alone: there is no gRPC deadline, no application-level ping, no read deadline on the
streaming connection, and the only per-request bound is the `Future.get(timeout)` in `sendRequest`.

### 7. Threads and timers

#### 7.1 Threads

| Thread | Kind | Created | Runs | Can block on |
|---|---|---|---|---|
| Platform handle thread | platform | platform | `ensureNewBlocksPermitted`, `startRound`/`writeItem`/`endRound`, freeze wait | back pressure future (unbounded); `worker.sync()` x3 and a state-hash `join` per block close; freeze wait (60 s) |
| Injected `ForkJoinPool` | pool | Dagger | item serialisation, hashing, `writer.openBlock` / `writePbjItemAndBytes` (file I/O in file modes) | file I/O |
| `ForkJoinPool.commonPool()` | pool | JVM | signature continuation -> `finishProofWithSignature` (proof item, `closeCompleteBlock`); also the async `shutdown`/`start` on a `writerMode` change | BSM monitor; file close |
| Buffer scheduler | 1 platform thread (`newSingleThreadScheduledExecutor`, default factory) | `BlockBufferService.start()` | prune, saturation, back pressure toggle, delay warnings | nothing external |
| State-written notification thread | platform | platform | `persistBuffer()` | snapshot disk I/O |
| `bn-conn-monitor` | daemon platform | `BlockNodeConnectionManager.start()` | triggers, config diff, probes, connect, promote, observer upkeep | probe batch 4.5 s per priority group; `initialize()` 3 s; `close()` of a failed connection |
| `BlockNodesConfigWatcher` | daemon platform | `BlockNodeConfigService.start()` | `watchService.take()`, reload | file read |
| `bn-conn-worker-<id>` | daemon platform, one per connection | ACTIVE transition | the worker loop; `Future.get` on each send; `close()` on its own triggers | send timeout per request |
| Per-connection executor | `newVirtualThreadPerTaskExecutor`, one per connection (CN:B/BlockStreamModule.java:78-82) | by the manager at construction | client creation, each `call.sendRequest`, `completeRequests` | socket write, HTTP/2 flow control |
| Manager shared executor | `newVirtualThreadPerTaskExecutor` | manager constructor / `start()` | status probe tasks and their inner create/status/close tasks | connect, unary call |
| gRPC reader | Helidon/PBJ virtual thread **[lib]** | `publishBlockStream` | `onNext` handlers, `onError`, `onComplete`, and every `close()` they trigger (including a blocking `sendEndStream`) | request timeout + 3 s + 5 s inside `close()` |
| Platform status thread | platform | platform | `FREEZE_COMPLETE` / `CATASTROPHIC_FAILURE` -> manager `shutdown()` | snapshot write; `awaitFatalShutdown(10 s)` |

Things to keep in mind when reasoning about races: sends are not funnelled through one writer thread (each send is a
new virtual thread and `close()` can send from the reader or monitor thread); the cursor is the only field both the
worker and the reader write; back pressure is toggled only by the buffer scheduler and `shutdown()`.

#### 7.2 Periodic timers

| Period | Owner | Action |
|---|---|---|
| 10 ms (`connectionWorkerSleepDuration`) | worker | poll the current `BlockState` when caught up |
| 100 ms (`maxRequestDelay`) | worker | flush pending items of an open block |
| 200 ms (`connectionMonitorCheckIntervalMillis`) | monitor | trigger evaluation |
| 1 s (`blockStream.buffer.workerInterval`) | buffer scheduler | prune, saturation, back pressure |
| 2 s (`blockStream.blockPeriod`) | BSM (consensus time) | block boundary; also the observer request cadence |
| 30 s (`grpcOverallTimeout`) | PBJ reader **[lib]** | HTTP/2 PING when no response was read |
| 900 s (platform `saveStatePeriod`) | platform | buffer snapshot |
| 24 h minus up to 30 min | monitor | periodic stream reset |

#### 7.3 One-shot bounds

| Bound | Default | Applies to |
|---|---|---|
| `connectionManagementTimeout` | 3 s | client + call creation; `completeRequests` at close; service client create/close |
| `blockNodeStatusTimeout` | 1 s (fallback 2 s if non-positive, CN:S/BlockStreamingBase.java:99-106) | unary `serverStatus` |
| probe batch | 3 s + 1 s + 0.5 s | `invokeAll` per priority group |
| request send | `min(2000 + 0.25/KiB, 30000)` ms | every `block_items`, `end_of_block`, `end_stream`, `acknowledge_only` |
| send timeouts tolerated | 2 (the 3rd within 60 s closes) | per connection |
| executor `awaitTermination` | 5 s, hard-coded | close path |
| `wantedBlockExpirationMillis` | 2000 ms | freshness of the probed start block |
| `behindPublisherIgnorePeriod` | 5 s | de-duplication of `BehindPublisher` |
| windows | 30 s EndOfStream, 30 s BehindPublisher, 60 s send timeouts | rate limits |
| cool downs | 15 s BASIC, 30 s EXTENDED, 10 s global | section 5.5 |
| ack expiry | 60 s | per-node ack of a disconnected node (`minAcks > 1` only) |
| `hedera.nowFrozenWriteTimeout` | 60 s | freeze-round wait for proofs and the freeze-block ack |
| fatal flush | 10 s, hard-coded (`SHUTDOWN_TIMEOUT`, CN:A/Hedera.java:242) | `awaitFatalShutdown` |
| back pressure wait | none | `ensureNewBlocksPermitted` |
| pending proof | none | a block waiting for its signature |
| ack deadline | none | a sent block waiting for its acknowledgement |

#### 7.4 Reaction times that fall out of the defaults

| Situation | First mechanism that reacts | Approximate time |
|---|---|---|
| BN closes the stream or resets TCP | reader `onError`/`onComplete`, or the next send fails | sub-second to one block period; then 15 s BASIC cool down on that node |
| BN sends `EndOfStream` | handler | immediate; reconnect on the next 200 ms tick for "transient" codes, after 15 s otherwise, after 30 s on the 6th in 30 s |
| Writes stop draining (peer not reading, path black-holed after buffers fill) | send timeouts: 3 within 60 s | about 3 x 2 to 2.5 s once writes actually block, plus up to ~10 s of teardown before the manager hears of it |
| BN keeps reading but never acknowledges | buffer action stage: 75 unacked blocks | about 150 s at 2 s blocks, and only if another node is a candidate |
| Same, single configured BN | nothing on the connection | BLOCKS+GRPC: handle thread blocks at 150 unacked (about 5 min). Other modes: unacked blocks start dropping after the map exceeds 150 |
| Proofs stop arriving | in-progress facet | BLOCKS+GRPC: handle thread blocks once 5 non-latest blocks are open (about 10 s). No node switch in any mode |
| Worker thread dies or stalls | stall check | WARN only |
| Higher-priority node becomes a candidate again | `HIGHER_PRIORITY_CONNECTION` | as soon as its cool down ends and the 10 s global cool down has passed |

### 8. Every CN configuration property that affects the protocol

"Scope" is the annotation on the record component (`@NetworkProperty` / `@NodeProperty`). "Read" says whether the code
re-reads the value on each use or captures it.

#### 8.1 `blockNode.*` (CN:C/BlockNodeConnectionConfig.java:56-91)

| Property | Default | Scope | Read | Effect |
|---|---|---|---|---|
| `blockNodeConnectionFileDir` | `data/config` | Node | at config-service construction | directory watched for `block-nodes.json` |
| `maxEndOfStreamsAllowed` | 5 | Node | per event | more than this many `EndOfStream` from one node inside the time frame -> EXTENDED cool down |
| `endOfStreamTimeFrame` | 30s | Node | per event | window for the above |
| `maxBehindPublishersAllowed` | 3 | Node | per event | more than this many accepted `BehindPublisher` inside the time frame -> close with `RESET`, BASIC cool down |
| `behindPublisherTimeFrame` | 30s | Node | per event | window for the above |
| `behindPublisherIgnorePeriod` | 5s | Node | per event | `BehindPublisher` messages inside this period after an accepted one are ignored |
| `streamResetPeriod` | 24h | Node | at connection construction | periodic reset of the streaming connection |
| `streamResetPeriodJitter` | 30m | Node | at connection construction | uniform jitter subtracted from the period; ignored if `>=` the period |
| `highLatencyThreshold` | 30s | Node | per ack | proof-sent to ack latency above this is a high-latency event |
| `highLatencyEventsBeforeSwitching` | 5 | Node | per ack | consecutive events before closing with `BLOCK_NODE_HIGH_LATENCY` |
| `grpcOverallTimeout` | 30s | Node | at client construction | Helidon connect timeout and PBJ read timeout (PING cadence) |
| `connectionWorkerSleepDuration` | 10ms | Network | per loop | worker poll interval when caught up; also the observer loop interval |
| `maxRequestDelay` | 100ms | Network | per loop | maximum age of pending items of an open block before a request is sent |
| `connectionManagementTimeout` | 3s | Node | per use | bound for client/call creation, `completeRequests`, service client create/close; part of the probe batch timeout |
| `streamingRequestPaddingBytes` | 100 | Network | at worker construction | per-request overhead used in the size estimate |
| `streamingRequestItemPaddingBytes` | 5 | Network | at worker construction | per-item overhead used in the size estimate |
| `blockNodeStatusTimeout` | 1s | Node | per use | bound for the unary `serverStatus` call; part of the probe batch timeout |
| `defaultMessageHardLimitBytes` | 131072000 | Node | at `block-nodes.json` load | per-node hard message limit when the file gives none |
| `connectionMonitorCheckIntervalMillis` | 200 | Network | per loop | monitor tick |
| `connectionStallThresholdMillis` | 500 | Network | per tick | worker heartbeat age that produces a WARN; no other effect |
| `globalCoolDownSeconds` | 10 | Network | per promotion | minimum time between non-forced switches |
| `basicNodeCoolDownSeconds` | 15 | Network | per cool down | BASIC node cool down |
| `extendedNodeCoolDownSeconds` | 30 | Network | per cool down | EXTENDED node cool down |
| `wantedBlockExpirationMillis` | 2000 | Network | per use | maximum age of a probed `nextExpectedBlock` used as the start block |
| `numBlocksBehindLowThreshold` | 20.0 | Network | per cool down | % of `maxBlocks` behind the buffer at which a probed node gets a BASIC cool down (30 blocks) |
| `numBlocksBehindHighThreshold` | 35.0 | Network | per cool down | same for EXTENDED (53 blocks) |
| `slowRequestThresholdMillis` | 250 | Network | per send | WARN log threshold for a send |
| `operationTimeout.baseMillis` | 2000 | Network | per send | base of the send timeout |
| `operationTimeout.microsPerKilobyte` | 250 | Network | per send | size-proportional part of the send timeout |
| `operationTimeout.maxMillis` | 30000 | Network | per send | cap of the send timeout |
| `operationTimeout.maxTimeoutsPerWindow` | 3 | Network | per timeout | this many send timeouts inside the window close the connection |
| `operationTimeout.timeoutWindowDuration` | 60s | Network | per timeout | window for the above (null or negative falls back to 60 s) |
| `grpcCompressionType` | `ZSTD` | Network | at client construction | request encoding for streaming and service clients (`NONE` or `ZSTD`) |
| `maxObserverIdleSeconds` | 30 | Network | per loop | observer closes with `IDLE_RECEIVE` after this long without ack progress |
| `idealObserversCoolDownSeconds` | 30 | Network | per tick | minimum spacing of attempts to add the last missing observer |

#### 8.2 `blockStream.buffer.*` (CN:C/BlockBufferConfig.java:50-63)

| Property | Default | Scope | Read | Effect |
|---|---|---|---|---|
| `maxBlocks` | 150 | Network | per tick | prune ceiling on map size; denominator of the unacked-blocks facet; base for the behind thresholds |
| `maxBytes` | `15g` | Network | per tick (parsed once per distinct string) | prune ceiling on buffered bytes; denominator of the unacked-bytes facet; minimum 10 MiB |
| `workerInterval` | 1s | Network | per tick | prune / saturation / back pressure cadence |
| `actionStageThreshold` | 50.0 | Network | per tick | facet percentage at which the monitor may switch block node (unacked blocks and bytes only) |
| `actionGracePeriod` | 20s | Network | never | no reader in the streaming package |
| `recoveryThreshold` | 85.0 | Network | per tick | back pressure is released only at or below this maximum facet percentage |
| `isBufferPersistenceEnabled` | true | Node | per use | enables snapshot write and load |
| `bufferDirectory` | `/opt/hgcapp/blockStreams/buffer` | Node | at buffer construction | snapshot root |
| `ackedBlocksToRetain` | 10 | Network | per tick | acknowledged blocks kept behind the watermark while the buffer is under its ceilings |
| `maxInProgressBlocks` | 5 | Network | per tick | denominator of the in-progress facet; `<= 1` falls back to 5 |
| `minAcksRequiredPerBlock` | 1 | Network | per ack and per monitor tick | distinct endpoints whose watermark must cover a block; `> 1` turns on observers |
| `disconnectedBlockNodeAckExpirationSeconds` | 60 | Network | per disconnect | how long a disconnected endpoint's watermark still counts (`minAcks > 1` only) |

#### 8.3 `blockStream.*` (CN:C/BlockStreamConfig.java:40-98)

| Property | Default | Scope | Read | Effect on the protocol |
|---|---|---|---|---|
| `streamMode` | `BLOCKS` | Network | captured in `Hedera` and `HandleWorkflow` constructors; re-read by `isBackpressureEnabled()` | whether blocks are produced; half of the back pressure predicate |
| `writerMode` | `FILE_AND_GRPC` | Node | writer supplier at Dagger provision; `isStreamingEnabled()` and `isBackpressureEnabled()` on each call | which writer; whether buffer and manager run; half of the back pressure predicate |
| `blockFileDir` | `/opt/hgcapp/blockStreams` | Node | per writer | `.blk.gz`, `.mf`, `.pnd.gz`, `.pnd.json`, `.open.gz` |
| `roundsPerBlock` | 1 | Network | BSM constructor | boundary rule when `blockPeriod` is zero |
| `blockPeriod` | 2s | Network | BSM constructor; per use in the buffer and observer | block boundary; `BlockState` delay warnings; observer request cadence |
| `maxBlockSizeBytes` | 20971520 | Network | per block | BOTH-mode output circuit breaker |
| `maxBlockExecutionSizeBytes` | 41943040 | Network | per block (CN:B/impl/BlockStreamManagerImpl.java:692) | BLOCKS mode: transactions are throttled once a block exceeds it; bounds block size and therefore buffer bytes per block |
| `maxBlockSizeLimitEnabled` | true | Network | per block | gate for the two limits above |
| `maxReadDepth` | 512 | Node | at buffer construction | parse depth for snapshot blocks |
| `maxReadBytesSize` | 500000000 | Node | per use | parse size limit in the block stream manager and ISS block resolver (CN:B/impl/BlockStreamManagerImpl.java:2342); not used by the buffer snapshot reader |
| `blockFileBufferOuterSizeKb` / `InnerSizeKb` / `GzipSizeKb` | 4096 / 1024 / 256 | Network | per file writer | file writer buffering (file modes) |
| `streamWrappedRecordBlocks` | false | Network | per writer call in `FileAndGrpcBlockItemWriter` | when true the native stream is not forwarded to the buffer by that writer |
| `enableCutover` | true | Network | BSM init | record-to-block cutover seeding (x-lifecycle-upgrade-10) |
| `quiescedHeartbeatInterval` | 1s | Node | per block (CN:B/impl/BlockStreamManagerImpl.java:1136) | quiescence heartbeat; not on the publish path |
| `enhancedObservabilityEnabled` | false | Node | `BlockStreamingObs` | optional periodic INFO summary of streaming timings |

`receiptEntriesBatchSize`, `maxConsecutiveScheduleSecondsToProbe` and `digestType` shape block content, not the
transport.

#### 8.4 Outside the block configs

| Property | Default | Effect |
|---|---|---|
| `hedera.nowFrozenWriteTimeout` (CN:C/HederaConfig.java:95) | 60s | total freeze-round wait for pending proofs and the freeze-block acknowledgement |
| `tss.hintsEnabled`, `tss.signingThresholdDivisor`, `tss.useDeterministicHintsSignatures` (CN:C/TssConfig.java:47-57) | see record | decide when `signatureFuture` completes, and therefore when a buffer block closes (cn-block-buffer-3, gap-x-tss-proof-liveness series) |
| platform `state.saveStatePeriod` | 900 | cadence of the buffer snapshot |

No `blockStream.*` or `blockNode.*` override exists under `CN:hedera-node/configuration/mainnet/` at this commit, so
the record defaults above are what a mainnet node gets unless its deployment supplies overrides from outside the repo.

#### 8.5 Per block node, in `block-nodes.json`

| Field | Default | Effect |
|---|---|---|
| `address`, `streamingPort` | required | endpoint and identity key of the `BlockNode` |
| `servicePort` | streaming port | where `serverStatus` is probed |
| `priority` | required, `>= 0` | lower number is preferred; equal numbers form a group with random choice |
| `messageSizeSoftLimitBytes` | 2 MiB | target maximum request size; an item above it is sent alone |
| `messageSizeHardLimitBytes` | `blockNode.defaultMessageHardLimitBytes` | an item or request above it closes the connection with `INTERNAL_ERROR` |
| `streamingTls`, `serviceTls` | disabled | section 6.2 |
| `clientHttpConfig` | Helidon defaults | passed to the Helidon HTTP/2 client protocol config; see cn-transport-5 for which values have an effect |
| `clientGrpcConfig` | Helidon defaults | passed to the Helidon gRPC client protocol config; not used by the PBJ client path **[lib]** |

#### 8.6 Hard-coded values with protocol effect

| Value | Where |
|---|---|
| 5 s executor `awaitTermination` on close | CN:S/BlockNodePublisherConnection.java:387 |
| 500 ms padding on the probe batch timeout | CN:S/BlockNodeConnectionManager.java:1419 |
| 100 proof-sent timestamps kept per node | CN:S/BlockNodeStats.java:191-205 |
| 10 s fatal flush wait | CN:A/Hedera.java:242 |
| Fallbacks: 150 blocks, 15 GiB, 10 MiB minimum, 5 in-progress, 1 s interval, 3 s management timeout, 2 s status timeout, 60 s timeout window | CN:S/BlockBufferService.java:58-62, CN:S/BlockStreamingBase.java:21-25, CN:S/BlockNodePublisherConnection.java:45 |
