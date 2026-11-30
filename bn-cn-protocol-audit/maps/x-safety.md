# X-SAFETY: end-to-end safety, consistency and durability of the block stream

Scope: cross-cutting trace of "who holds block N, who may discard it, and on whose word" across
CN (hiero-consensus-node @5c0d5a8c) and BN (hiero-block-node @232ca055). Static read only.

Path aliases used below

- `CN:S/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:CFG/` = `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`
- `BN:PUB/` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`
- `BN:VER/` = `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/`
- `BN:REC/` = `BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/`

Things I did NOT read in full (treat statements about them as second-hand): BlockNodeConnectionManager
selection/monitor logic beyond the cited lines, BN backfill plugin, BN ActiveSessionsBuffer eviction,
BN messaging facility back-pressure, BN historic/cloud plugins beyond their notification call sites.

---

## 1. The custody chain of one block

```mermaid
sequenceDiagram
    participant H as CN handle thread (BlockStreamManagerImpl)
    participant B as CN BlockBufferService (in-memory map)
    participant W as CN conn worker (BlockNodeStreamingConnection)
    participant P as BN PublisherHandler (one per CN stream)
    participant M as BN LiveStreamPublisherManager
    participant V as BN VerificationServicePlugin
    participant F as BN BlockFileRecentPlugin (+ other storage plugins)

    H->>B: openBlock(N) / addItem(N, bytes) (GrpcBlockItemWriter)
    W->>P: BlockItemSet(header N, items...) streamed while block still open
    P->>M: getActionForBlock(N) -> ACCEPT (first header for nextUnstreamed wins)
    M-->>V: forwarder task pushes item batches to messaging ring (UNVERIFIED, proof withheld)
    H->>B: addItem(proof) ; closeBlock(N)   (after TSS signature, possibly several blocks later)
    W->>P: BlockItemSet(..., proof) ; BlockEnd(N)
    P->>M: endOfBlock(N) -> forwarder releases proof with endOfBlock=true
    V->>V: hash block, verify TSS sig over root hash vs ledgerId (ordered: waits for N-1)
    V-->>F: VerificationNotification(success, block, rootHash, source=PUBLISHER)
    F->>F: Files.newOutputStream(path) write+close (no fsync, in place)
    F-->>M: PersistedNotification(N, succeeded=true, hash)
    M->>P: sendAcknowledgement(N', hash)  to EVERY connected handler (N' = N corrected for known gaps)
    P->>W: BlockAcknowledgement(block_number=N', block_root_hash)
    W->>B: acknowledgeBlock(N', endpoint)  -> highestAckedBlockNumber = max(old, N')
    B->>B: worker (1s): prune acked blocks older than highestAcked-10
```

Key facts about each hop

| Hop | What is checked | What is NOT checked |
|---|---|---|
| CN -> BN header | block number == BN `nextUnstreamed` (BN:PUB/LiveStreamPublisherManager.java:1099-1130) | publisher identity; header content; hash chain |
| BN verify | TSS signature over recomputed block root hash with `tssData.ledgerId` (BN:VER/verifier/TSSVerifier.java:93-108); PUBLISHER blocks verified strictly in order (BN:VER/session/OrderingRules.java:97-106) | nothing weaker than a threshold signature gets persisted, good |
| BN persist | header number == notification number (BN:REC/BlockFileRecentPlugin.java:386-394) | durability (no fsync / no atomic rename, :434-454); existing file for same number is truncated in place |
| BN ack | any `PersistedNotification.succeeded()` from ANY storage plugin with number > lastPersisted (BN:PUB/LiveStreamPublisherManager.java:586-634) | which plugin, which source (publisher/backfill), contiguity beyond the gaps the manager itself tracks |
| CN ack intake | nothing. `acknowledgeBlock(n, endpoint)` takes `max` (CN:S/BlockBufferService.java:531-550, 614-643) | n <= lastProduced; `block_root_hash` (never read anywhere in CN:S/); whether this CN/BN pair ever exchanged block n |

---

## 2. CN side

### 2.1 Components

- `BlockBufferService` (singleton): `ConcurrentHashMap<Long, BlockState> blockBuffer`; watermarks
  `earliestBlockNumber`, `lastBlockClosed`, `lastProducedBlockNumber`, `highestAckedBlockNumber`
  (CN:S/BlockBufferService.java:72-117); per-BN watermark map `highestAcknowledgementByBlockNode` (:157).
  One scheduled thread runs `BufferWorkerTask` every `workerInterval` (prune + saturation + delay checks, :1407-1425).
- `GrpcBlockItemWriter` -> buffer (`openBlock/addItem/closeBlock`, CN:S/GrpcBlockItemWriter.java:74-118);
  `FileAndGrpcBlockItemWriter` also writes block files under `blockStream.blockFileDir`.
- `BlockNodeStreamingConnection`: one worker thread per connection, pulls items of `streamingBlockNumber`
  from the buffer and sends them; response callbacks arrive on the gRPC client thread (`onNext`, :520-567).
- `BlockNodeObservingConnection`: ack-only stream used when `minAcksRequiredPerBlock > 1`
  (CN:S/BlockNodeConnectionManager.java:678-688, 917-930); accepts Acknowledgement and EndOfStream only (:71-93).
- `BlockBufferIO`: on-disk snapshot of unacked closed blocks (CN:S/BlockBufferIO.java).

### 2.2 Ack watermark: who can move it

All of these call `BlockBufferService.acknowledgeBlock(blockNumber, endpoint)` with a number taken verbatim
from the wire:

1. `BlockAcknowledgement.block_number` on the streaming connection (CN:S/BlockNodeStreamingConnection.java:204-207, 289-291)
2. `EndOfStream.block_number` on the streaming connection, for every status code including error codes (:327-341)
3. `BlockAcknowledgement.block_number` on an observing connection (CN:S/BlockNodeObservingConnection.java:100-109)
4. `EndOfStream.block_number` on an observing connection (:139-142)
5. Buffer restore from disk, `isAcknowledged` flag (CN:S/BlockBufferService.java:788-790, 651-660). In practice
   never true, because only blocks `> highestAcked` are written (:869-872) and the flag is computed as
   `blockNumber <= latestAcked` (CN:S/BlockBufferIO.java:265).

With `minAcksRequiredPerBlock == 1` (default) the fast path sets the global watermark directly (:547-550).
With k > 1 the watermark is the k-th highest per-BN watermark among non-expired BNs (:579-604); a
disconnected BN's watermark stops counting `disconnectedBlockNodeAckExpirationSeconds` (60) after
disconnect (:492-519). The global watermark is `max`-only and is reset only by `shutdown()` (:240).

Consumers of the watermark

- pruning: `isAcked = blockNumber <= highestBlockAcked` (:935) -> removed once older than
  `highestAcked - ackedBlocksToRetain + 1`, or as soon as the buffer is over a limit (:940-957)
- saturation/back-pressure: only blocks `> highestAcked` count (:1014-1017)
- persistence: only blocks `> highestAcked` are written to disk (:869-872)
- freeze: `acknowledgedThroughFuture(freezeBlock)` (:470-485; caller CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/Hedera.java:1799-1830, 1876-1894)
- stream position: an ack above the streaming or producing block moves `streamingBlockNumber` to ack+1 (CN:S/BlockNodeStreamingConnection.java:302-319)

### 2.3 Pruning state machine (per block, evaluated every `workerInterval`)

```mermaid
stateDiagram-v2
    [*] --> Open: openBlock
    Open --> Closed: closeBlock (proof written)
    Closed --> AckedRetained: highestAcked >= N
    AckedRetained --> Pruned: N < highestAcked-10+1, or buffer over maxBlocks/maxBytes
    Open --> Pruned: NOT acked, back-pressure disabled, buffer over limit ("Incomplete block is being pruned")
    Closed --> Pruned: NOT acked, back-pressure disabled, buffer over limit
    Open --> AckedRetained: ack >= N arrives from BN (other publisher supplied N)
```

`isBackpressureEnabled()` is true only for `streamMode == BLOCKS && writerMode == GRPC`
(CN:S/BlockStreamingBase.java:78-81). The shipped default `writerMode` is `FILE_AND_GRPC`
(CN:CFG/BlockStreamConfig.java), so by default unacknowledged blocks ARE discarded from the buffer once it
exceeds 150 blocks or 15 GB; the copy of record is then the local block file.

Back-pressure (GRPC-only mode): `HandleWorkflow.handleRound` calls `ensureNewBlocksPermitted()` first thing
(CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/workflows/handle/HandleWorkflow.java:319), which
blocks on a `CompletableFuture` with no timeout (CN:S/BlockBufferService.java:722-746) until saturation falls to
`recoveryThreshold` (85%).

### 2.4 Buffer persistence

- Triggers: `StateWriteToDiskCompleteNotification` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/state/listeners/WriteStateToDiskListener.java:59-64),
  i.e. every `state.saveStatePeriod` (default 900 s, CN:platform-sdk/consensus-state/src/main/java/org/hiero/consensus/state/config/StateConfig.java:68)
  and freeze state; plus `shutdown()` (CN:S/BlockBufferService.java:231).
- What: closed blocks with number > highestAcked (:869-872). Open blocks are not written.
- How: new directory named `System.currentTimeMillis()`, one `block-N.bin` per block via `Files.write`
  (`[int length][BufferedBlock]`), then every other directory is deleted (CN:S/BlockBufferIO.java:206-224, 280-285, 302-331).
  No fsync, no "complete" marker, no temp+rename. Block iteration order is ConcurrentHashMap order.
- Restore: pick the directory with the largest numeric name, parse each file, skip files that fail
  (CN:S/BlockBufferIO.java:87-128, 147-158); `putIfAbsent` into the buffer as closed blocks (CN:S/BlockBufferService.java:774-803).
- Blocks produced after the last state save are expected to be regenerated by PCES replay from the saved
  state; blocks that were awaiting proofs are recovered from `.pnd` files (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/BlockStreamManagerImpl.java:764-786, 800-834).

### 2.5 CN reaction to each BN response

| Response | CN action | Cite |
|---|---|---|
| Acknowledgement(n, hash) | ack n (hash ignored); if n > streaming or producing block, jump stream to n+1; latency QoS | CN:S/BlockNodeStreamingConnection.java:204-234, 278-320 |
| SkipBlock(n) | if n == streaming block, advance to n+1 | :383-401 |
| ResendBlock(n) | if n in buffer rewind; else close with TOO_FAR_BEHIND (n < earliest) or ERROR | :410-433 |
| BehindPublisher(n) | rate-limited (3 per 30 s, 5 s ignore window); rewind to n+1 if buffered, else TOO_FAR_BEHIND/ERROR | :442-494 |
| EndOfStream(code, n) | ack n; rate limit 5 per 30 s; TIMEOUT/DUPLICATE_BLOCK/BAD_BLOCK_PROOF/INVALID_REQUEST = transient (no cool-down), others cool-down | :327-377 |

EndStream sent by CN carries `earliest_block_number = earliest buffered` and
`latest_block_number = highestAckedBlockNumber` (not the latest produced block)
(CN:S/BlockNodePublisherConnection.java:475-483).

Start position of a new connection: BN's `serverStatus.nextExpectedBlock` ("wantedBlock") chosen by the
manager (CN:S/BlockNodeConnectionManager.java:388-409, 1204-1211); a BN whose wanted block is below the earliest
buffered block is treated as out of range and cooled down (:1386-1396). With no initial block the worker
defaults to the latest produced block (CN:S/BlockNodeStreamingConnection.java:1175-1183).

### 2.6 CN config knobs relevant to safety (defaults)

| Key | Default | Effect |
|---|---|---|
| blockStream.streamMode | BLOCKS | |
| blockStream.writerMode | FILE_AND_GRPC | back-pressure only when GRPC |
| blockStream.blockPeriod | 2s | |
| blockStream.maxBlockSizeBytes / maxBlockExecutionSizeBytes | 20 MiB / 40 MiB | |
| blockStream.buffer.maxBlocks | 150 | ~5 min of unacked blocks |
| blockStream.buffer.maxBytes | 15g | |
| blockStream.buffer.workerInterval | 1s | prune cadence |
| blockStream.buffer.actionStageThreshold / recoveryThreshold | 50.0 / 85.0 | |
| blockStream.buffer.ackedBlocksToRetain | 10 | ~20 s of acked history for Resend/Behind |
| blockStream.buffer.maxInProgressBlocks | 5 | |
| blockStream.buffer.minAcksRequiredPerBlock | 1 | one BN's word is enough |
| blockStream.buffer.disconnectedBlockNodeAckExpirationSeconds | 60 | |
| blockStream.buffer.isBufferPersistenceEnabled / bufferDirectory | true / /opt/hgcapp/blockStreams/buffer | |
| blockNode.maxEndOfStreamsAllowed / endOfStreamTimeFrame | 5 / 30s | |
| blockNode.maxBehindPublishersAllowed / behindPublisherTimeFrame / IgnorePeriod | 3 / 30s / 5s | |
| blockNode.highLatencyThreshold / highLatencyEventsBeforeSwitching | 30s / 5 | |
| blockNode.streamResetPeriod (+jitter) | 24h (30m) | |
| blockNode.defaultMessageHardLimitBytes | 131072000 | |
| hedera.nowFrozenWriteTimeout | 60s | max wait for freeze-block ack |
| state.saveStatePeriod | 900 | buffer snapshot cadence |

(CN:CFG/BlockBufferConfig.java, CN:CFG/BlockNodeConnectionConfig.java, CN:CFG/BlockStreamConfig.java,
CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/HederaConfig.java:95)

---

## 3. BN side

### 3.1 Publisher manager state

`LiveStreamPublisherManager` fields (BN:PUB/LiveStreamPublisherManager.java:99-171)

- `nextUnstreamedBlockNumber`: the only header number that can win ACCEPT
- `lastPersistedBlockNumber`: the ack watermark; also what `EndOfStream.block_number`,
  `BehindPublisher.block_number` and immediate acks report (`getLatestBlockNumber`, :321-324)
- `queueByBlockMap`: block -> deque of batches from the winning handler
- `blockProofs`, `endBlocksReceived`: proof is held back until BlockEnd arrives
- `blocksToResend`, `activeResendBlocks`, `persistedAheadOfAck`, `activeStreamHandlerByBlock`
- one forwarder virtual thread (`MessagingForwarderTask`, :1504-1639) drains exactly one block at a time
  (the lowest in the map, sticky on `lastForwardedBlockNumber`, :1609-1630)

Initial values come from the union of storage plugins' available ranges (`initializeBlockNumbers`, :905-934);
BlockFileRecentPlugin builds its range from file names found on disk, no content check
(BN:REC/BlockFileRecentPlugin.java:182-197, 551-573).

### 3.2 Header decision (`getActionForHeader`, :1099-1130)

| Condition | Action | Wire effect |
|---|---|---|
| n in `blocksToResend` | ACCEPT (first caller removes it) | this handler now owns the resend |
| n <= lastPersisted, within `duplicateBlockSkipWindow` (5) | SKIP_AND_ACK | SkipBlock(n) + Acknowledgement(lastPersisted) |
| n <= lastPersisted, older | END_DUPLICATE | EndOfStream(DUPLICATE_BLOCK) |
| lastPersisted < n < nextUnstreamed | SKIP | SkipBlock(n) (someone else is streaming it) |
| n == nextUnstreamed | ACCEPT via CAS, loser gets SKIP | |
| n > nextUnstreamed | SEND_BEHIND | BehindPublisher(lastPersisted) |

### 3.3 Ack rule (`handlePersisted`, :585-656)

On success for block b > lastPersisted: `blockToAcknowledge = min(b, earliestKnownGap-1)` where the gap set is
{in-flight queues, active resends, scheduled resends} (`correctForResendAndStreaming`, :715-728). Resend
entries more than `staleResendPruneBuffer` (100) blocks behind are first dropped ("gap is owned by backfill",
:1062-1085). If `blockToAcknowledge > lastPersisted`: set watermark, broadcast `BlockAcknowledgement` to every
handler in parallel (:626-632). Root hash is the persisted block's hash only when no correction happened,
otherwise empty (:624-625).

On failure with `blockSource == PUBLISHER` from any plugin: `endAllHandlersAndClearTracking(b, PERSISTENCE_FAILED)`
(:648-651, 673-700): every handler gets EndOfStream, all in-flight queues are dropped, `nextUnstreamed = b`.

Verification failure handling (`resolveFailureAction`, :535-561): BAD_BLOCK_PROOF -> resend + end the supplier;
parse/format failures -> resend, nobody ended; MISSING_VERIFICATION_DATA, UNKNOWN_ERROR,
UNRECOGNIZED_PROOF_TYPE, UNSUPPORTED_HAPI_VERSION, UNSUPPORTED_ITEM_TYPE -> END_ALL with Code.ERROR, no resend.

Stall handling (`checkForStalledHandlers`, :836-864): evaluated only when some block completes (BlockEnd or
persisted). A block whose owner has not sent BlockEnd is reclaimed when a block more than
`MaxFutureBlocksBeforeStalled` (3) higher completes; owner gets EndOfStream(TIMEOUT), block goes to
`blocksToResend`. There is no wall-clock timeout.

### 3.4 Persistence

`BlockFileRecentPlugin.handleVerification` -> `writeBlockToLivePath` -> `writeBlockOrFail`
(BN:REC/BlockFileRecentPlugin.java:313-454): `Files.newOutputStream(finalPath)` wrapped in ZSTD and a 16 KiB
buffer, `flush()`, `close()`, then `PersistedNotification(succeeded=true)`. Repository-wide grep for
`force(`, `.sync()`, `DSYNC`, `SYNC`, `ATOMIC_MOVE` under `block-node/*/src/main` finds only an app-state file
move (BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:656).
Readers are served through hard links to the same inode
(BN:REC/BlockFileBlockAccessor.java:62-63), so an in-place rewrite of an existing block is visible to them.

Other senders of PersistedNotification: blocks-file-historic (BN:block-node/blocks-file-historic/.../BlockFileHistoricPlugin.java:368-372),
cloud-storage-expanded (priority 0, .../ExpandedCloudStoragePlugin.java:473-474, 492, 509),
cloud-storage-archive (.../BlockUploadTask.java:278, 314, 346, 357).

### 3.5 BN config knobs relevant to safety (defaults)

| Key | Default | Cite |
|---|---|---|
| producer.MaxFutureBlocksBeforeStalled | 3 | BN:PUB/PublisherConfig.java |
| producer.staleResendPruneBuffer | 100 | |
| producer.duplicateBlockSkipWindow | 5 | |
| producer.publisherUnavailabilityTimeout | 300 s | |
| producer.perHandlerMessageBudget / totalMessageBudgetPerInterval / flowControlRefreshIntervalNanos | 100 / 1000 / 10 ms | |
| server.maxMessageSizeBytes (also per-block cumulative ceiling) | 131_072_000 | BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:40; BN:PUB/PublisherHandler.java:185, 818 |
| verification.allSourcesRequireOrdering / firstOrderedBlock | true / 0 | BN:VER/VerificationConfig.java |
| verification.activeSessionsBufferSize / recentlyVerifiedBlocksBufferSize | 101 / 100 | |
| files.recent.liveRootPath / compression / blockRetentionThreshold | /opt/hiero/block-node/data/live / ZSTD / 96_000 | BN:REC/FilesRecentConfig.java |
| block.node.earliestManagedBlock | 0 | BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/node/NodeConfig.java:22 |

---

## 4. Invariant scorecard

| # | Invariant | Verdict | Why |
|---|---|---|---|
| I1 | Every block is durably on >= 1 BN before any CN discards it | NOT enforced | (a) default FILE_AND_GRPC prunes unacked blocks; (b) ack is unvalidated; (c) BN ack precedes fsync; (d) minAcks=1 |
| I2 | A BN never stores two different blocks for one number | Holds for content (TSS signature over root hash). Representation may differ (direct vs state proof) and a second verified copy overwrites the first in place | BN:REC/BlockFileRecentPlugin.java:434-436 |
| I3 | A BN never acks an unverified block | Holds: persistence is driven only by successful VerificationNotification | BN:REC/BlockFileRecentPlugin.java:318-324 |
| I4 | A BN never acks a non-durable block | Violated: page-cache only | section 3.4 |
| I5 | Ack(n) implies the BN holds every block <= n | Not guaranteed: stale-resend pruning acks across a gap; watermark also advances on backfilled blocks | BN:PUB/LiveStreamPublisherManager.java:597-634, 1062-1085 |
| I6 | CN prunes only what it knows was stored | Violated: number is trusted, hash ignored | section 2.2 |
| I7 | Block numbers accepted by a BN are contiguous | Holds on the live path (`nextUnstreamed` CAS + ordered verification) | :1125-1126, 1220-1228 |
| I8 | Same block from several CNs is handled once | Holds: first header wins, others SKIP; duplicates after persist get SKIP_AND_ACK / DUPLICATE_BLOCK | :1113-1129 |
| I9 | CN restart creates no gap | Depends on PCES replay + `.pnd` recovery + non-atomic buffer snapshot; snapshot is best-effort | section 2.4 |
| I10 | BN restart mid-block corrupts nothing | In-memory queues are simply lost and CN re-negotiates via serverStatus. A crash during a block-file write leaves a truncated file that is counted as present on restart | BN:REC/BlockFileRecentPlugin.java:182-197 |

---

## 5. Failure paths

| Event | CN behaviour | BN behaviour | Residual risk |
|---|---|---|---|
| BN sends ack for a number the CN never produced (bug, wrong network, malicious) | watermark jumps; all current and future blocks <= n are "acked", pruned after 10-block retention, never persisted, back-pressure never engages, freeze wait completes; stream jumps to n+1 and idles | n/a | silent until restart; see finding 1 |
| BN host loses power after acking | has at most 10 acked blocks (~20 s) to resend; older ones gone from buffer | recent files may be empty/truncated but are listed as available | hole that only backfill from a peer BN or the CN block files can fill |
| All of a CN's BNs unreachable > 150 blocks, FILE_AND_GRPC | prunes oldest unacked; when BN returns its wanted block < earliest -> out of range, cool-down | waits for a block no publisher on that CN will offer | recovery needs BN-to-BN backfill or bucket download |
| Same, GRPC only | handle thread parks in `ensureNewBlocksPermitted` | | node stops handling rounds; > 1/3 stake in this state stops the network |
| Slow or silent publisher wins header N | others get SkipBlock(N), stream N+1.. | forwarder stays on N; nothing after N is verified (ordering) until a block > N+3 completes | acks delayed by >= 4 block periods; see finding 4 |
| Verification says block unusable for a BN-side reason (unsupported item type, no TSS data) | EndOfStream(ERROR) -> cool-down, reconnect, same block again | END_ALL every time | no skip/escape; with GRPC mode leads to network-wide back-pressure |
| Any storage plugin reports failure for a publisher block | EndOfStream(PERSISTENCE_FAILED) -> cool-down | all handlers dropped, tracking cleared | optional plugin outage takes publishing down |
| CN crash (kill -9) | restart: buffer snapshot from last state save (if complete) + replay regenerates later blocks; watermark starts at -1 | sees new connection; SKIP/Behind negotiation | snapshot directory may be partial |
| CN state-sync reconnect | blocks between fall-behind point and new state are never produced locally; stream waits on a missing block until a BN ack from another publisher jumps it | needs those blocks from another publisher or backfill | BN with a single publisher wedges |
| Freeze upgrade | waits <= 60 s for ack through freeze block if a streaming connection is active, otherwise proceeds; buffer snapshot on state write and on shutdown | | freeze block can cross the upgrade unacked; relies on snapshot |
| CN drops an unprovable pending block (`Cannot construct indirect proof`) | BlockState stays open forever in the buffer | never receives proof/BlockEnd from this CN | healed only by another publisher |

---

## 6. Threading summary (safety-relevant)

- CN: handle thread (produce, back-pressure wait); buffer worker (single scheduled thread: prune, saturation);
  per-connection worker thread (send); gRPC client thread (responses -> `acknowledgeBlock`, may `close()`);
  FreezeService executor (buffer snapshot). Watermarks are AtomicLongs; `awaitingRecovery` is a plain boolean
  touched only by the worker.
- BN: one PBJ thread per publisher stream (`onNext`); one forwarder virtual thread; messaging ring-buffer
  handler threads deliver verification/persisted notifications; `handlePersisted` fans acks out with
  `parallelStream()` on the common pool (BN:PUB/LiveStreamPublisherManager.java:628-632); scheduled executor for
  flow control and delayed handler shutdown.

## 7. What a formal model should cover (input for the Quint recommendation)

State: per-CN `{produced, closed, buffered set, highestAcked, streamingBlock}`, per-BN
`{nextUnstreamed, lastPersisted, durable set, pageCache set, in-flight owner per block, resend set}`.
Actions: produce/close, header race, SkipBlock/Resend/Behind, verify (ordered), persist, ack broadcast,
prune, CN crash/restart with snapshot, BN crash losing pageCache, CN reconnect jump, byzantine ack.
Properties worth checking: I1, I5, I6 above; liveness "if one honest CN-BN path is up, lastPersisted
eventually advances" under one stalling publisher; "watermark never exceeds max block actually durable
on an acking BN".
