# CN block buffer map: BlockBufferService / BlockState / BlockBufferIO

Scope: CN repo HEAD 5c0d5a8c. All paths are relative to the CN repo unless prefixed `BN:`.
`S/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
`C/` = `hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`
`A/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/`

Everything here was read from production code. Nothing was executed.

---

## 1. What the buffer is

A single in-memory, per-CN store of the blocks this node has produced, keyed by block number. It is the ONLY
source the gRPC publisher reads from (there is no read-from-disk path for streaming). It has four jobs:

1. Accept items from the block producer (`GrpcBlockItemWriter` -> `openBlock/addItem/closeBlock`).
2. Serve `BlockState` objects to the streaming connection worker (`getBlockState`).
3. Track a single global "highest acknowledged block" watermark and prune behind it.
4. Compute saturation, expose it to the connection manager (proactive BN switch) and, in exactly one
   configuration, block the handle thread (back pressure).

| Component | File | Role |
|---|---|---|
| `BlockBufferService` (@Singleton) | `S/BlockBufferService.java` | map of blocks, ack watermark, prune/saturation worker, back pressure future, persistence trigger |
| `BlockState` | `S/BlockState.java` | one block: `ConcurrentHashMap<Integer, BufferedItem>` of serialized items + open/closed timestamps |
| `BlockBufferIO` | `S/BlockBufferIO.java` | write/read a snapshot of closed unacked blocks to `bufferDirectory/<epochMillis>/block-N.bin` |
| `BlockBufferSaturationInfo` | `S/BlockBufferSaturationInfo.java` | 3 saturation facets + `isSaturated()` / `maxSaturationPercent()` |
| `GrpcBlockItemWriter` / `FileAndGrpcBlockItemWriter` | `S/…` | producer-side adapters into the buffer |
| `BlockStreamingBase` | `S/BlockStreamingBase.java` | config accessors; `isBackpressureEnabled()` (:79-82) |

## 2. Config knobs (actual defaults)

`blockStream.buffer.*` — `C/BlockBufferConfig.java:50-63`

| Property | Default | Scope | Effect |
|---|---|---|---|
| `maxBlocks` | 150 | Network | unacked-block-count ceiling (saturation denominator); `<=0` -> 150 (`S/BlockBufferService.java:277-280`) |
| `maxBytes` | `15g` | Network | unacked-bytes ceiling; min 10 MB; invalid -> 15 GB (`:285-320`) |
| `workerInterval` | 1s | Network | prune/saturation tick (`:257-264`, `:1380-1387`) |
| `actionStageThreshold` | 50.0 (%) | Network | saturation at which the connection manager may switch BN |
| `actionGracePeriod` | 20s | Network | used by the connection manager, not by the buffer |
| `recoveryThreshold` | 85.0 (%) | Network | back pressure released only when max saturation <= this (`:1297-1319`) |
| `isBufferPersistenceEnabled` | true | Node | enable write/read of buffer snapshot |
| `bufferDirectory` | `/opt/hgcapp/blockStreams/buffer` | Node | snapshot root (dev override `data/block-buffer`, `hedera-node/configuration/dev/application.properties:21`) |
| `ackedBlocksToRetain` | 10 | Network | soft floor of acked blocks kept for re-request (about 20 s at 2 s blocks) |
| `maxInProgressBlocks` | 5 | Network | not-yet-closed blocks ceiling; `<=1` -> 5 (`:269-272`) |
| `minAcksRequiredPerBlock` | 1 | Network | distinct BNs that must ack before the watermark moves |
| `disconnectedBlockNodeAckExpirationSeconds` | 60 | Network | how long a disconnected BN's ack still counts (only matters when minAcks > 1) |

`blockStream.*` — `C/BlockStreamConfig.java`

| Property | Default | Notes |
|---|---|---|
| `streamMode` | `BLOCKS` (:42) | Network property |
| `writerMode` | `FILE_AND_GRPC` (:45) | Node property; `streamToBlockNodes()` = `writerMode != FILE` (:105) |
| `blockPeriod` | 2s (:53) | so 150 blocks is about 5 minutes |
| `maxBlockExecutionSizeBytes` | 41943040 (40 MiB) (:59) | worst-case heap for 150 unacked blocks is about 6 GB, i.e. `maxBytes=15g` is not the binding limit by default |
| `maxReadDepth` | 512 | parse depth for persisted blocks |

Other: `hedera.nowFrozenWriteTimeout` = 60s (`C/HederaConfig.java:95`) bounds the freeze-time ack wait.
`tss.useDeterministicHintsSignatures` = false (`C/TssConfig.java`) matters for finding F2.

### The one switch that decides everything

```java
// S/BlockStreamingBase.java:79-82
final boolean isBackpressureEnabled() {
    return config.streamMode() == StreamMode.BLOCKS && config.writerMode() == BlockStreamWriterMode.GRPC;
}
```

| streamMode / writerMode | Buffer full behaviour |
|---|---|
| BLOCKS + GRPC | Unacked blocks are NEVER pruned. At saturation the handle thread blocks until saturation <= 85%. |
| BLOCKS + FILE_AND_GRPC (the default) | No back pressure. Oldest unacked blocks (even open ones) are dropped from the buffer; logged at TRACE (closed) / WARN (open). The block still exists as a file on local disk, but the gRPC path cannot serve it. |
| BOTH / RECORDS + any gRPC mode | Same as previous row (drop). |
| any + FILE | Buffer not started; every public method is a no-op (`isStreamingEnabled()` gate). |

## 3. Lifecycle and threading

Threads that touch the buffer:

| Thread | Calls | Notes |
|---|---|---|
| Platform handle thread | `ensureNewBlocksPermitted()` (`A/workflows/handle/HandleWorkflow.java:319`), `openBlock`, `addItem` | back pressure blocks here, at the top of `handleRound`, before any round work |
| Block-proof completion thread(s) | `addItem` (proof), `closeBlock` (`A/blocks/impl/BlockStreamManagerImpl.java:1522-1524`) | a block is "closed" only after its proof item is written |
| `bn-conn-worker-*` (one per streaming connection) | `getBlockState`, reads `BlockState.bufferedItem(i)` | lock-free reads |
| gRPC response thread(s) | `acknowledgeBlock(n, endpoint)` | streaming and observing connections |
| Buffer worker (single-thread `ScheduledExecutorService`, `:214`) | `checkBuffer()` then `checkBlockDelays()` every `workerInterval`, self-rescheduling in `finally` (`:1407-1425`) | sole owner of `awaitingRecovery` (plain non-volatile field, `:130`) |
| Platform notification thread | `persistBuffer()` on every `StateWriteToDiskCompleteNotification` (`A/state/listeners/WriteStateToDiskListener.java:59-65`) | synchronous disk write on that thread |
| Platform status thread / shutdown / reconnect init | `BlockNodeConnectionManager.shutdown()` -> `BlockBufferService.shutdown()` | see below |

Start: `BlockStreamModule.provideBlockNodeConnectionManager` calls `manager.start()` at Dagger provision
(`A/blocks/BlockStreamModule.java:66-76`) -> `blockBufferService.start()` (`S/BlockNodeConnectionManager.java:269`)
-> `loadBufferFromDisk()` then schedule worker (`S/BlockBufferService.java:201-216`).

Shutdown callers (all go through the connection manager, `S/BlockNodeConnectionManager.java:214-240`):
- `FREEZE_COMPLETE` (`A/Hedera.java:766-775`)
- `CATASTROPHIC_FAILURE` after triage/ISS staging (`A/Hedera.java:776-799`)
- `Hedera.shutdown()` (`A/Hedera.java:1256`)
- every `onStateInitialized` re-init including RECONNECT: the old Dagger graph's manager is shut down and a brand
  new `BlockBufferService` is built (`A/Hedera.java:1567-1576`)
- runtime `writerMode` change FILE_AND_GRPC <-> FILE (`A/workflows/handle/steps/SystemFileUpdates.java:160-181`)

`shutdown()` (`S/BlockBufferService.java:222-252`): `persistBufferImpl()` -> `execSvc.shutdownNow()` -> clear map ->
`disableBackPressure()` (completes the future with `true`) -> reset all watermarks -> fail all ack futures.

## 4. State held

| Field | Line | Meaning |
|---|---|---|
| `blockBuffer : ConcurrentHashMap<Long, BlockState>` | :72 | unbounded map; bounded only by pruning / back pressure |
| `earliestBlockNumber` | :77 | lowest block number kept; `min`-updated in `openBlock`, overwritten by every prune pass (:992). NOT set by `loadBufferFromDisk` (first prune tick fixes it) |
| `lastProducedBlockNumber` | :117 | highest opened (or loaded) block; -1 if none |
| `lastBlockClosed` | :81 | highest closed |
| `highestAckedBlockNumber` | :88 | single global monotonic watermark; never lowered, never bounded above by what this CN has produced |
| `highestAcknowledgementByBlockNode` | :157 | per-endpoint watermark + ack time + expiry (only consulted when minAcks > 1); entries are never removed except at shutdown |
| `bufferSizeInBytes : LongAdder` | :148 | running sum of item bytes; used for the prune decision `maxBytesExceeded` (:937) |
| `backpressureCompletableFutureRef` | :104 | non-null and not done => handle thread blocks |
| `acknowledgementFutures : TreeMap` | :112 | used only by freeze (`acknowledgedThroughFuture`) |
| `lastPruningResultRef` | :125 | latest `PruneResult`; read by the connection manager |

`BlockState` (`S/BlockState.java`): `itemIndex : AtomicInteger` (:43), `bufferedItems : ConcurrentHashMap<Integer, BufferedItem>` (:49),
`closedTimestamp` volatile (:53) is the closed flag (`isClosed()` :255), `sizeBytes : LongAdder` (:61).
`addSerializedItem` (:149-184) does `incrementAndGet` then `put`, so `itemCount()` can momentarily exceed the highest
readable index; the streamer tolerates this because it reads strictly sequentially with `bufferedItem(itemIndex) != null`
and advances only when `isClosed() && itemCount() == itemIndex` (`S/BlockNodeStreamingConnection.java:911-914`).
Adding to a closed block throws `IllegalStateException` (:156-158).

### Block state machine (as seen by the buffer)

```mermaid
stateDiagram-v2
    [*] --> Open: openBlock(n)  (new BlockState, put in map)
    Open --> Open: addItem (header .. state changes .. footer)
    Open --> Open: addItem(BLOCK_PROOF)  (proof thread, may be many seconds later)
    Open --> ClosedUnacked: closeBlock(n)
    ClosedUnacked --> ClosedAcked: highestAcked >= n
    Open --> ClosedAcked: (implicit) watermark already >= n when opened
    ClosedAcked --> Pruned: n < highestAcked - ackedBlocksToRetain + 1, or buffer over maxBlocks/maxBytes
    ClosedUnacked --> Pruned: only if back pressure DISABLED and buffer over maxBlocks/maxBytes
    Open --> Pruned: same condition (WARN "Incomplete block is being pruned")
    ClosedUnacked --> Persisted: persistBuffer() snapshot (still in memory)
    Pruned --> [*]
```

Notes:
- "In progress" for saturation = not closed AND not the latest produced block (`:1004-1012`). A block waiting for its
  TSS proof is in progress.
- A non-closed, non-latest block is counted in BOTH the in-progress facet and the unacked facet (`:1010-1017`).
- `openBlock` on a number that already exists and is closed is ignored (`:357-361`); this is what makes PCES replay
  after restart idempotent against blocks restored from disk. `addItem`/`closeBlock` on a closed block are no-ops
  (`:393-396`, `:422-425`).
- `openBlock` on a number that exists and is NOT closed replaces the `BlockState` without subtracting the old block's
  bytes from `bufferSizeInBytes` (`:363-367`).

## 5. Acknowledgement

Entry point: `acknowledgeBlock(blockNumber, endpoint)` (`:531-605`), called from
- `BlockNodeStreamingConnection.acknowledgeBlocks` for `BlockAcknowledgement` and for `EndOfStream.block_number`
  (`S/BlockNodeStreamingConnection.java:277-319`, `:340`)
- `BlockNodeObservingConnection` for acks and EndOfStream (`S/BlockNodeObservingConnection.java:108`, `:141`)

Semantics:
- minAcks == 1 (default): `highestAcked = max(highestAcked, blockNumber)`. No check against `lastProducedBlockNumber`.
  This is intentional (comment `:83-87`): a BN may have verified a block it received from a different CN.
- minAcks == N > 1: take each BN's watermark (skipping those whose expiry has passed), sort descending, new watermark
  = the N-th highest (`:579-604`). Recomputed only when some ack arrives.
- The watermark is "all blocks <= n are acked" — the CN assumes the BN has no holes below its ack.
- The BN side sends `lastPersistedBlockNumber` in `EndOfStream`/`BehindPublisher`
  (`BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:762-765`, `:883-885`;
  `LiveStreamPublisherManager.java:322-324`), which is `-1` (`UNKNOWN_BLOCK_NUMBER`) on an empty BN. On the CN `max(MIN_VALUE, -1) = -1`
  is harmless.
- `isAcked(n)` = `highestAcked >= n` (`:459`).
- `acknowledgedThroughFuture(n)` (`:470-485`) is used only by freeze.

Persisted `is_acknowledged` is always false: `persistBufferImpl` filters to `blockNumber > highestAcked` (`:869-872`)
and the writer sets `isAcknowledged = blockNumber <= latestAcked` (`S/BlockBufferIO.java:265`). The load-side branch
(`S/BlockBufferService.java:788-790`) is therefore dead. `is_proof_sent` (proto field 3) is never written.

## 6. Prune + saturation pass (`pruneBuffer`, :900-1070), every 1 s

```
retentionThreshold = min(highestBuffered, highestAcked) - ackedBlocksToRetain + 1     (-1 if nothing acked)
for n in sorted(keys):                       # oldest first, conditions re-evaluated per block
    acked            = n <= highestAcked
    maxBlocksExceeded= map.size() > maxBlocks
    maxBytesExceeded = bufferSizeInBytes > maxBytes
    if acked and (maxBlocksExceeded or maxBytesExceeded or n < retentionThreshold): remove
    elif !acked and !backpressureEnabled and (maxBlocksExceeded or maxBytesExceeded): remove   # DROP
    else keep
earliestBlockNumber = lowest kept (or MIN_VALUE)
recount over the live map:
    skip the latest produced block if still open
    inProgress  += !closed
    unackedCnt  += n > highestAcked ; unackedBytes += sizeBytes
saturation facets = unackedCnt/maxBlocks, unackedBytes/maxBytes, inProgress/maxInProgressBlocks   (4 dp, HALF_EVEN)
isSaturated  = any facet current >= max            (S/BlockBufferSaturationInfo.java:37-41, :60-62)
actionStage  = any facet percentage >= actionStageThreshold
```

`checkBuffer` (`:1186-1288`) is a transition table on (previous result, latest result):

| previous | latest | action |
|---|---|---|
| any | saturated | `enableBackPressure` (no-op unless BLOCKS+GRPC) |
| < action | action stage | metric only |
| saturated | not saturated | `disableBackPressureIfRecovered`: release only if max saturation <= `recoveryThreshold`, else set `awaitingRecovery` |
| anything, `awaitingRecovery` true, not saturated | | retry release (`:1285-1287`) |

Hysteresis: engage at 100% (>= 150 unacked, or >= 15 GB, or >= 5 in progress), release at <= 85%
(<= 127 unacked; <= 4 in progress since 4/5 = 80%).

### Back pressure

```mermaid
sequenceDiagram
    participant W as Buffer worker (1s)
    participant B as BlockBufferService
    participant H as Handle thread
    participant BN as Block node
    W->>B: pruneBuffer(): unacked >= maxBlocks
    W->>B: enableBackPressure(): new CompletableFuture (if BLOCKS+GRPC)
    H->>B: handleRound -> ensureNewBlocksPermitted()
    B-->>H: cf.get()  (blocks, no timeout)
    Note over H: no rounds handled: no user txns, no freeze txn,<br/>no config-file txn, no hinTS partial sigs at handle
    BN->>B: BlockAcknowledgement(n)  (gRPC thread)
    W->>B: pruneBuffer(): saturation <= 85%
    W->>B: cf.complete(true)
    B-->>H: returns, round proceeds
```

- `ensureNewBlocksPermitted` (`:722-746`): blocks on `cf.get()` with no timeout. `InterruptedException` or any other
  exception => falls through and the round proceeds (fail-open).
- Checked once per round, and the saturation flag is refreshed once per second, so a node catching up through a
  backlog of rounds can overshoot `maxBlocks` by however many blocks it closes in one tick.
- While blocked the node still gossips and pre-handles; it stops handling. Enough stake blocked => no round reaches
  consensus-handled state anywhere that matters.

### Proactive BN switch

The connection monitor (every `connectionMonitorCheckIntervalMillis` = 200 ms) calls `isBufferUnhealthy()`
(`S/BlockNodeConnectionManager.java:788-826`): true when the unacked-blocks or unacked-bytes facet is at action stage
AND not decreasing relative to the last sample. In-progress saturation never triggers a switch. The switch closes
the active connection with `CloseReason.BUFFER_SATURATION` and reselects. BN eligibility uses only the two scalars
`earliest <= wantedBlock` (`:1357-1409` `isBlockNodeWithinRange`) — it does not check that the wanted block is
actually present in the map.

## 7. Persistence (`BlockBufferIO`, `block_buffer.proto`)

Format: `<bufferDirectory>/<epochMillis>/block-<n>.bin` = 4-byte big-endian length + `BufferedBlock` protobuf
(`hapi/hapi/src/main/proto/blocks/block_buffer.proto`): block_number, closed_timestamp, is_proof_sent (unused),
is_acknowledged (always false), `BlockBytes{repeated bytes items}`, opened_timestamp, block_period_millis.

Write triggers (there is NO periodic write by the worker, despite the config javadoc):
1. every platform state save (`WriteStateToDiskListener.notify`), any stream mode as long as streaming is enabled
2. `shutdown()` (freeze complete, catastrophic failure, orderly shutdown, reconnect re-init, writerMode -> FILE)

Write algorithm (`S/BlockBufferIO.java:206-224`, `:233-294`, `:302-332`):
- collect closed blocks with `n > highestAcked`; if none, RETURN WITHOUT TOUCHING DISK (`S/BlockBufferService.java:874-877`)
- create new timestamp dir; for each block build the full payload in memory (`BlockBytes` -> `toBytes` -> `merge` ->
  `toByteArray`: about 3 transient copies) and `Files.write(CREATE_NEW)`; no fsync, no checksum, no temp+rename, no manifest
- only after all blocks are written, delete every other dir/file under the root
- `isPersistInProgress` CAS makes an overlapping call skip (`:862-865`); `BlockBufferIO.write` is also `synchronized`

Read (`:87-128`, `:138-162`, `:172-186`): pick the numerically largest directory name, mmap each file, strict-parse;
any per-file failure is logged and skipped. `loadBufferFromDisk` (`S/BlockBufferService.java:751-810`) rebuilds each
block as closed, `putIfAbsent`, bumps `lastProducedBlockNumber`/`lastBlockClosed`. All loaded blocks are unacked.

How restart is supposed to be lossless: blocks <= last saved state come from the snapshot written right after that
state save; blocks after it are regenerated by PCES replay (and `openBlock` ignores numbers already present and closed).
Blocks that were still open (awaiting proof) when the snapshot was taken, and are not regenerated by replay, are in
neither set. Pending-proof blocks are flushed to `.pnd.gz` only on freeze/fatal paths (`S/GrpcBlockItemWriter.java:120-154`).

## 8. Freeze / upgrade

`Hedera.sealConsensusRound` -> `awaitFreezeRoundBlockProofsAndAcks` (`A/Hedera.java:1799-1867`): on the handle thread,
after the freeze round, wait up to `nowFrozenWriteTimeout` (60 s) for pending proofs, then (only if a streaming
connection is active at that instant, `:1869-1874`) for `acknowledgedThroughFuture(freezeBlockNumber)`. Timeout or
failure => log and continue. Then at `FREEZE_COMPLETE` the manager shuts down and the buffer snapshots unacked closed
blocks, which are reloaded after the upgrade restart and streamed then.

A node under back pressure cannot handle the freeze round at all (the gate is before round handling).

## 9. CN reconnect (state sync)

`onStateInitialized(RECONNECT)` shuts the old manager down (persisting old unacked closed blocks) and builds a new
buffer, which reloads them. New blocks start at the reconnect state's block. The numbers in between are never
produced by this node, so the map has a hole, while `earliestBlockNumber` still points at the old low block.

## 10. Failure-path summary

| Event | Behaviour |
|---|---|
| BN stops acking, BLOCKS+GRPC | 75 unacked: BN switch attempts. 150 unacked (about 5 min): handle thread blocks. Stays blocked across restart (snapshot reloaded). |
| BN stops acking, FILE_AND_GRPC | 75: switch attempts. >150 blocks in map: oldest unacked dropped each tick (TRACE). Node keeps running. |
| Block proofs stall (TSS) | In-progress facet: 5 pending-proof blocks => saturated => (BLOCKS+GRPC) handle thread blocks. No BN switch. |
| CN crash (kill -9 / OOM) | In-memory buffer lost. Recovery = last snapshot dir + PCES replay. |
| Crash during snapshot write | Newest dir is partial; reader uses it anyway; older complete dir is ignored. |
| Disk full during snapshot write | IOException logged; partial dir left behind; old dirs not cleaned; retried at the next state save. |
| Snapshot when everything is acked | Nothing written, previous snapshot dir left in place (stale). |
| BN requests block < earliest | connection closed with `TOO_FAR_BEHIND`; BN must backfill elsewhere |
| BN requests block >= earliest but absent (hole) | ResendBlock/BehindPublisher path: close with `ERROR`. Normal advance path: worker idles forever on `block == null` (`S/BlockNodeStreamingConnection.java:1197-1224`, `:683-697`). |
| Ack for block > lastProduced | accepted; streamer jumps to ack+1; all blocks <= ack are treated as acked when later produced |
| `writerMode`/`streamMode` flips while blocked | `disableBackPressureIfRecovered` returns early when back pressure is no longer enabled (`:1298-1301`), so the pending future is only completed by `shutdown()` |

## 11. Invariants the code relies on (and where they are not enforced)

1. Block numbers in the map are contiguous from `earliest` to `lastProduced`. Not enforced; broken by CN reconnect,
   stale snapshot reload, and blocks open at snapshot time.
2. A BN ack for n means the BN durably holds every block <= n. Not verifiable by the CN.
3. One producer per block, items appended in order, close after the proof. Holds by construction of `BlockStreamManagerImpl`.
4. `bufferSizeInBytes` equals the sum of live blocks' bytes. Drifts upward on open-block replacement (:363-367) and on
   an `addItem` racing a prune of the same block (:393-401 vs :977-981).
5. Only the worker thread toggles back pressure (plus `shutdown`).
6. The snapshot directory with the largest name is complete and current. Not enforced (sections 7, 10).

## 12. Doc drift (`hedera-node/docs/design/app/blocks/BlockBufferService.md`)

- refers to `blockStream.buffer.pruneInterval` and TTL-based pruning; code uses `workerInterval`, count/bytes ceilings, no TTL
- says persistence only happens in `streamMode=BLOCKS`; code persists whenever streaming is enabled
- says "all the blocks in the buffer will be written"; code writes only closed, unacked blocks
- config javadoc says `workerInterval` covers "pruning and persisting"; the worker never persists
