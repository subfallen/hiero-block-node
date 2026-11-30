# CN block production -> writers: technical map

Scope: how a consensus node (CN) turns handled rounds into blocks, obtains block proofs, and hands
items to the three `BlockItemWriter` implementations; and what the durability chain looks like once
`blockStream.streamMode=BLOCKS`.

Citation prefix: `CN:` = the `hiero-consensus-node` repository root (HEAD 5c0d5a8c),
`BN:` = the `hiero-block-node` repository root (HEAD 232ca055).
Abbreviations used for paths:

- `BSM` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/BlockStreamManagerImpl.java`
- `FBW` = `.../blocks/impl/streaming/FileBlockItemWriter.java`
- `GBW` = `.../blocks/impl/streaming/GrpcBlockItemWriter.java`
- `FGW` = `.../blocks/impl/streaming/FileAndGrpcBlockItemWriter.java`
- `BBS` = `.../blocks/impl/streaming/BlockBufferService.java`
- `BNSC` = `.../blocks/impl/streaming/BlockNodeStreamingConnection.java`
- `Hedera` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/Hedera.java`
- `HW` = `.../app/workflows/handle/HandleWorkflow.java`

Everything below was read from production code, not docs. Things I did not verify are marked "(not verified)".

---

## 1. Components and responsibilities

| Component | Responsibility | Key location |
|---|---|---|
| `HandleWorkflow.handleRound` | Handle-thread entry. Calls `blockBufferService.ensureNewBlocksPermitted()` (back pressure gate) then `blockStreamManager.startRound`, writes RoundHeader / EventHeader / transaction items | HW:319-330 |
| `BlockStreamManagerImpl` (singleton per Dagger component) | Block boundaries, 5 per-block merkle subtree hashers, BlockHeader / BlockFooter emission, pending-block queue, proof completion (direct TSS or indirect state proof), fatal triage flush | BSM |
| `BlockStreamManagerTask` / `ParallelTask` / `SequentialTask` | Per-block async pipeline on a ForkJoinPool: serialize item (parallel), then hash + `writer.writePbjItemAndBytes` (strictly sequential chain) | BSM:1639-1786 |
| `BlockHashSigner` (`TssBlockHashSigner`) | `isReady()`, `sign(blockHash)` returns `Attempt{signatureFuture, submissionFuture, verificationKey, chainOfTrustProof}`. hinTS partial signatures are gossiped as transactions and aggregated in pre-handle (not on the handle thread) unless `tss.useDeterministicHintsSignatures=true` | `CN:.../app/tss/TssBlockHashSigner.java:113-178`, `.../hints/handlers/HintsPartialSignatureHandler.java` preHandle |
| `Supplier<BlockItemWriter>` | One new writer instance per block. Chosen once at Dagger construction from `blockStream.writerMode` | `CN:.../blocks/BlockStreamModule.java:96-114` |
| `FileBlockItemWriter` | `<blockFileDir>/block-<shard.realm.num>/<36-digit-number>.blk.gz` through `BufferedOutputStream(4MB) -> GZIPOutputStream(256KB) -> BufferedOutputStream(1MB) -> file`; `.mf` marker on close | FBW:346-463 |
| `GrpcBlockItemWriter` | Thin adapter onto `BlockBufferService.openBlock/addItem/closeBlock` | GBW:74-118 |
| `FileAndGrpcBlockItemWriter` | File leg first, then gRPC leg (if `streamToBlockNodes() && !streamWrappedRecordBlocks`) | FGW:45-74 |
| `BlockBufferService` | In-memory `blockNumber -> BlockState` map; ack watermark; prune; back pressure future; periodic persistence | BBS |
| `BlockNodeStreamingConnection` worker | Streams exactly one block at a time; only advances to N+1 after N is closed and BlockEnd sent | BNSC:907-956 |
| `Hedera.newPlatformStatus` | FREEZE_COMPLETE / CATASTROPHIC_FAILURE / BEHIND handling for the stream | Hedera:741-814 |
| `blocks/failure/*` | ISS triage staging to `failureBlockStaging.issBlockDir` (off by default); an external `mirror.py` uploader ships it | `CN:hedera-node/hedera-config/.../FailureBlockStagingConfig.java` |

## 2. Config knobs (actual defaults from the `@ConfigData` records)

`BlockStreamConfig` (`blockStream.*`), `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:40-98`:

| Property | Default | Scope | Effect |
|---|---|---|---|
| `streamMode` | **`BLOCKS`** | Network | RECORDS / BOTH / BLOCKS. Read once at `Hedera` construction (Hedera:575), so a change needs a restart. No override exists in `hedera-node/configuration/mainnet/*` in this repo |
| `writerMode` | **`FILE_AND_GRPC`** | Node | FILE / GRPC / FILE_AND_GRPC. `streamToBlockNodes()` is `writerMode != FILE` |
| `blockFileDir` | `/opt/hgcapp/blockStreams` | Node | Root for `.blk.gz`, `.mf`, `.pnd.gz`, `.pnd.json`, `.open.gz` |
| `roundsPerBlock` | 1 | Network | Only used when `blockPeriod` is zero |
| `blockPeriod` | 2s | Network | Block closes at the first round whose consensus time is >= 2s after the block's first round |
| `maxBlockSizeBytes` | 20971520 (20MB) | Network | BOTH mode only: suppress savepoint output |
| `maxBlockExecutionSizeBytes` | 41943040 (40MB) | Network | BLOCKS mode only: once exceeded, further non-exempt transactions get `THROTTLED_AT_CONSENSUS` until the block closes (BSM:1344-1368, HW:961,986) |
| `maxBlockSizeLimitEnabled` | true | Network | Gate for the above |
| `receiptEntriesBatchSize` | 8192 | Network | |
| `maxReadDepth` / `maxReadBytesSize` | 512 / 500000000 | Node | Parse limits for pending-block recovery and buffer restore |
| `blockFileBufferOuterSizeKb` / `InnerSizeKb` / `GzipSizeKb` | 4096 / 1024 / 256 | Network | FileBlockItemWriter buffers (FBW:372-375) |
| `enableCutover` | true | Network | Record-stream to block-stream cutover seeding (BSM:424-460) |
| `digestType` | SHA_256 | Network | Block root tree digest |
| `streamWrappedRecordBlocks` | false | Network | Pre-cutover WRB path; when true the normal stream is not forwarded to gRPC (FGW:45-48) |
| `quiescedHeartbeatInterval` | 1s | Node | |

`BlockBufferConfig` (`blockStream.buffer.*`), `.../BlockBufferConfig.java:51-63`: `maxBlocks=150`, `maxBytes=15g`,
`workerInterval=1s`, `actionStageThreshold=50.0`, `actionGracePeriod=20s`, `recoveryThreshold=85.0`,
`isBufferPersistenceEnabled=true`, `bufferDirectory=/opt/hgcapp/blockStreams/buffer`, `ackedBlocksToRetain=10`,
`maxInProgressBlocks=5`, `minAcksRequiredPerBlock=1`, `disconnectedBlockNodeAckExpirationSeconds=60`.

Others that shape this area:

- `hedera.nowFrozenWriteTimeout=60s` (`HederaConfig.java:95`): total freeze-round wait for proofs + BN acks.
- `tss.hintsEnabled=true`, `tss.historyEnabled=true`, `tss.signingThresholdDivisor=2`, `tss.useDeterministicHintsSignatures=false`, `tss.forceMockSignatures=false` (`TssConfig.java`).
- hinTS `SIGNING_ATTEMPT_TIMEOUT = 1 day` (`.../hints/impl/HintsContext.java:53`) only removes the map entry; it does not complete the signature future.
- Platform: `state.saveStatePeriod=900s`, `state.haltOnAnyIss=false`, `state.haltOnCatastrophicIss=false`, `state.automatedSelfIssRecovery=false` (`platform-sdk/consensus-state/.../StateConfig.java:68-74`), `event.creation.maximumPermissibleUnhealthyDuration=1s` (`EventCreationConfig.java:44`).
- `Hedera.SHUTDOWN_TIMEOUT = 10s` (Hedera:242) for the fatal triage flush.
- BN side: `producer.MaxFutureBlocksBeforeStalled=3`, `producer.publisherUnavailabilityTimeout=300` (`BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherConfig.java:49-52`).

**Back pressure is only active when `streamMode==BLOCKS && writerMode==GRPC`** (`.../streaming/BlockStreamingBase.java:79-82`).
With the default `FILE_AND_GRPC` the buffer prunes unacknowledged blocks instead of stalling (BBS:958-982).

## 3. Block lifecycle

### 3.1 State machine (one block)

```mermaid
stateDiagram-v2
    [*] --> Open: startRound with writer==null (BSM:686-745)\nnew writer, BlockHeader item
    Open --> Open: rounds; writeItem -> worker.addItem
    Open --> PendingProof: endRound && shouldCloseBlock (BSM:958-1076)\nfinal StateChanges, BlockFooter, addPendingBlock, sign()
    Open --> TriageOpen: fatalShutdownRequested (BSM:2062-2073)\nflushIncompleteBlock -> .open.gz
    PendingProof --> Complete: signature on this block's hash\nTssSignedBlockProof (BSM:1476-1478)
    PendingProof --> Complete: signature on a LATER block's hash\nindirect StateProof (BSM:1479-1519)
    PendingProof --> Dropped: generateStateProof throws ISE (BSM:1495-1509)\nflushIncompleteBlock, marked complete
    PendingProof --> OnDiskPending: fatal flush (BSM:2098-2112)\n.pnd.gz + .pnd.json
    PendingProof --> Lost: freeze timeout / BEHIND cancel / reconnect / process exit\n(nothing persisted)
    OnDiskPending --> PendingProof: recoverPendingBlocks on first block after start (BSM:764-786)\nonly if contiguous to current block
    Complete --> [*]: writer.closeCompleteBlock()
```

### 3.2 Boundary rule

`shouldCloseBlock` (BSM:1598-1617), evaluated in `endRound`:

1. `!blockHashSigner.isReady()` -> never close (this check precedes the freeze-round check).
2. `roundNumber == freezeRoundNumber || roundNumber == 1` -> close.
3. `blockPeriod == 0` -> `roundNumber % roundsPerBlock == 0`.
4. else close when `consensusTimeCurrentRound - blockTimestamp >= blockPeriod` (2s).

Signed states are only created at block boundaries or the freeze round
(`platform-sdk/consensus-transaction-handling/.../DefaultTransactionHandler.java:390-399`), so every saved state
sits on a block boundary, and PCES replay after a crash re-produces whole blocks.

### 3.3 Close sequence on the handle thread (BSM:958-1182)

1. `lifecycle.onCloseBlock(state)`; `state.commitSingletons()`; write boundary StateChanges; `worker.sync()`.
2. `endRoundStateHashes.get(lastRoundOfPrevBlock).join()` : **blocks the handle thread** until the platform has hashed the state of the previous block's last round (completed by `notify(StateHashedNotification)`, BSM:1989-1993).
3. Compute subtree roots; put `BlockStreamInfo` into state; write the final StateChanges item; `worker.sync()`.
4. Compute block root + 4 sibling hashes; write `BlockFooter{previousBlockRootHash, rootHashOfAllBlockHashesTree, startOfBlockStateRootHash}`; `worker.sync()`.
5. `addPendingBlock(new PendingBlock(..., writer, ...))`; `lastBlockHash = root`; `writer = null`.
6. `blockHashSigner.sign(root)`; `signatureFuture.thenAcceptAsync(...)` (no executor argument, so `ForkJoinPool.commonPool()`) -> `finishProofWithSignature`.

The proof is therefore always asynchronous: BlockHeader..BlockFooter are handed to the writer during the
block; the `BlockProof` item and `closeCompleteBlock()` happen later on a pool thread.

### 3.4 Proof completion (`finishProofWithSignature`, BSM:1436-1569, `synchronized(this)`)

- Find the pending block whose hash equals the signed hash; if none, ignore.
- `effectiveSignature = verificationKey ++ signature ++ wrapsProof` (when hinTS + history are on).
- Poll every pending block with number <= signed block:
  - signed block itself: `TssSignedBlockProof`.
  - earlier blocks: `BlockStateProofGenerator.generateStateProof` (`.../blocks/impl/BlockStateProofGenerator.java:83-180`): 3 merkle paths; path 2 carries, for each block in the gap, 4 sibling hashes + 1 timestamp-leaf hash. The generator rebuilds a map of all pending blocks for every proof. Proof size is linear in the gap; total work for n pending blocks is quadratic.
  - then `writer.writePbjItemAndBytes(proofItem)`, `writer.closeCompleteBlock()`, `markPendingBlockProofComplete`.
- There is no timeout on a pending block and no bound on `pendingBlocks`. The only metric is the counter `block.numIndirectProofs` (BSM:368-370); queue depth and oldest-pending age are not exported.
- Exceptions thrown by the writer inside the loop escape after the block was already polled; `.exceptionally` (BSM:1146-1182) only logs.

### 3.5 Sequence: handle thread to BN acknowledgement (default FILE_AND_GRPC)

```mermaid
sequenceDiagram
    participant H as Handle thread
    participant P as ForkJoinPool (Parallel/SequentialTask)
    participant F as FileBlockItemWriter
    participant B as BlockBufferService
    participant W as BNSC worker (virtual thread)
    participant BN as Block node
    participant S as hinTS (pre-handle threads)
    H->>B: ensureNewBlocksPermitted() (no-op unless BLOCKS+GRPC)
    H->>P: writeItem(BlockHeader N) ... items
    P->>F: openBlock(N) creates N.blk.gz ; writeItem (buffered, not on disk yet)
    P->>B: openBlock(N) ; addItem
    W->>BN: BlockItems(N) as they appear
    H->>P: final StateChanges, BlockFooter ; worker.sync()
    H->>S: sign(rootHash N) (partial sig submitted as a transaction)
    Note over H: block N+1 starts immediately with a new writer
    S-->>P: signatureFuture completes (commonPool)
    P->>F: write BlockProof ; close (gzip flush) ; create N.mf
    P->>B: addItem(BlockProof) ; closeBlock(N)
    W->>BN: BlockItems(proof) ; BlockEnd(N)
    BN-->>W: BlockAcknowledgement(N)
    W->>B: acknowledgeBlock(N) -> ack watermark, prune later
    Note over F: an external mirror.py uploader ships N.blk.gz once N.mf exists (not in this repo)
```

`BNSC` cannot start block N+1 until block N is closed in the buffer (BNSC:912-914), so proof latency is
head-of-line latency for the stream. The BN has only relative stall detection for a publisher that holds a
block open: `checkForStalledHandlers` fires when another publisher finishes a block more than
`MaxFutureBlocksBeforeStalled` (3) ahead (`BN:.../LiveStreamPublisherManager.java:836-864`); it has no wall-clock timeout.

## 4. Threading model

| Thread | What it does here | Blocking points |
|---|---|---|
| Platform handle thread | `startRound`, `writeItem`, `endRound`, freeze wait | `ensureNewBlocksPermitted` (unbounded `cf.get()`, BBS:732); `worker.sync()` (BSM:965,1021,1057; also `prngSeed`, BSM:1402); state-hash `join()` (BSM:968); freeze wait up to 60s (Hedera:1826) |
| Injected `ForkJoinPool` (`executor`, BSM:342) | `ParallelTask` serialization, `SequentialTask` hashing + writer calls (file I/O, gzip) | file I/O |
| `ForkJoinPool.commonPool()` | signature callback -> `finishProofWithSignature` under the manager monitor: proof build, file close (gzip of up to 4MB buffered data), `.mf` create, `.pnd` cleanup | monitor contention with fatal flush |
| BBS single-thread scheduler | prune / saturation / back pressure every `workerInterval` (1s) | |
| State-written listener thread | `blockBufferService.persistBuffer()` on every `StateWriteToDiskCompleteNotification` (`.../state/listeners/WriteStateToDiskListener.java:59-62`) | rewrites all closed unacked blocks |
| Platform status thread | FREEZE_COMPLETE / CATASTROPHIC_FAILURE handling | `awaitFatalShutdown(10s)` |

Pipeline failure semantics: any exception in a `SequentialTask` (hashing or `writer.*`) sets `pipelineFailure`
for that block (BSM:1754-1757); all later tasks skip; every later `worker.sync()` throws
`IllegalStateException("Block stream hashing pipeline failed")` (BSM:1661-1668). Nothing resets `worker` or
`writer` except a successful block close or the fatal flush, so the failure is permanent for the process.

## 5. Writers

### FileBlockItemWriter (FBW)

- `openBlock`: `Files.newOutputStream(<n>.blk.gz)` (creates or truncates in place, no temp file) wrapped in the three buffers (FBW:372-375). IOException -> `UncheckedIOException` after a FATAL log (FBW:388-389).
- `writeItem`: tag + varint length + bytes into the outer buffer (FBW:403-416). A block smaller than 4MB uncompressed reaches the OS only at close.
- `closeCompleteBlock`: `close()`, then create `<n>.mf` if absent ("Skipping block marker file ... already exists" otherwise) (FBW:437-463). No fsync of file or directory. Throws `UncheckedIOException` on failure.
- `flushPendingBlock`: close, rename `.blk.gz` -> `.pnd.gz`, write `.pnd.json` (PendingProof JSON: number, hash, previous hash, timestamp, 4 sibling hashes) (FBW:466-496).
- `flushIncompleteBlock`: close, rename to `.open.gz`; never recovered (FBW:499-522).
- The CN never deletes `.blk.gz`/`.mf`; reclamation is left to the external uploader's reaper.

### GrpcBlockItemWriter (GBW)

- `openBlock/write/close` delegate to BBS, which silently no-ops when streaming is disabled or the service is not started (BBS:348, 388, 418), and silently drops items for a missing or already-closed block (BBS:393-396).
- `flushPendingBlock` / `flushIncompleteBlock` serialise the buffered items to `.pnd.gz`(+`.pnd.json`) / `.open.gz` (GBW:121-196). `flushIncompleteBlock` deliberately leaves the `BlockState` open.

### FileAndGrpcBlockItemWriter (FGW)

- Every call runs the file leg first; an exception there prevents the gRPC leg from seeing the item (FGW:51-74).
- `flushPendingBlock` / `flushIncompleteBlock` only act on the file leg; the gRPC `BlockState` stays open (FGW:76-89).
- Two config lookups per item (`shouldForwardNormalBlockStreamToGrpc`, FGW:45-48) and an extra `toByteArray()` copy (FGW:62).

## 6. BlockBufferService facts that the production side depends on

- `openBlock` replaces any existing non-closed `BlockState` for that number (BBS:357-367).
- Saturation is the max of: unacked block count vs `maxBlocks` (150), unacked bytes vs `maxBytes` (15g), and **in-progress (opened, not closed, not the newest) blocks vs `maxInProgressBlocks` (5)** (BBS:1004-1029; `BlockBufferSaturationInfo.isSaturated`).
- With back pressure enabled (BLOCKS + GRPC) saturation blocks the next `handleRound`; unacked blocks are never pruned.
- Without back pressure (default FILE_AND_GRPC) unacked blocks, including unclosed ones, are pruned once `maxBlocks`/`maxBytes` is exceeded (BBS:958-982). 150 blocks at a 2s period is about 5 minutes.
- Persistence: `persistBufferImpl` writes closed blocks above the ack watermark into a new `<epochMillis>/block-N.bin` directory and then deletes older directories (BBS:857-886, `BlockBufferIO.java` Writer). Triggers: each state snapshot written to disk (default every 900s) and `shutdown()`. Non-atomic, no fsync. If nothing is unacked, the previous directory is left in place. Unclosed blocks are never persisted.
- `shutdown()` persists, then clears everything and fails ack futures (BBS:222-252). Called from `BlockNodeConnectionManager.shutdown()` at FREEZE_COMPLETE, CATASTROPHIC_FAILURE, `Hedera.shutdown()`, and when the Dagger component is rebuilt (restart/reconnect init, Hedera:1574-1576).

## 7. Durability chain per writer mode (streamMode=BLOCKS)

| Stage | FILE | FILE_AND_GRPC (default) | GRPC |
|---|---|---|---|
| Items during block | JVM heap buffer (<=4MB) then page cache | same + BBS heap | BBS heap only |
| Block complete (proof) | `.blk.gz` closed + `.mf` (page cache, no fsync) | same + closed `BlockState` | closed `BlockState` |
| Local durable copy | file, once the OS writes it back | file; buffer snapshot every 900s / at shutdown | buffer snapshot every 900s / at shutdown only |
| Off-box | external uploader -> bucket | BN ack (best effort, no back pressure) and/or uploader | BN ack; back pressure halts handling when 150 blocks / 15GB unacked or 5 blocks unclosed |
| Process crash | saved state + PCES replay regenerates blocks after the saved-state block; files are truncated and rewritten in place | same | same; blocks at or before the saved-state block that were unclosed at snapshot time are gone |
| No BN acks at all | n/a | buffer drops unacked blocks after about 150 blocks; the CN cannot re-serve them from its own files; a BN must use another CN, another BN, or the bucket | network handling halts on that node until a BN acks |

The CN has no code path that reads `.blk.gz` files back into the stream. In the default mode the fallback
when no BN acknowledges is therefore entirely outside the CN: local files plus whatever uploader the
deployment runs (the BN repo's HEAD commit 232ca055 adds recovery of missing blocks from the CN upload bucket).

## 8. Failure paths

### 8.1 Freeze / upgrade (Hedera:1783-1866)

After the freeze round is sealed the handle thread waits, for at most `nowFrozenWriteTimeout` (60s) in
total, on `pendingBlockProofsFuture()` (all pending proofs written), then, only if a streaming connection is
active at that instant, on `acknowledgedThroughFuture(freezeBlock)`. Timeout, interrupt or failure are all
logged and the freeze state is returned anyway. Event creation continues during FREEZING only while
`hasBufferedSignatureTransactions()` (Hedera:1529-1533; `PlatformStatusRule`), i.e. until this node has
submitted its own partial signature (`allBlocksSigned`, BSM:2155-2168).

At FREEZE_COMPLETE: `closeRecordStreams()` and `blockNodeConnectionManager().shutdown()` (Hedera:766-775).
**Pending blocks are not flushed to disk on this path** (the pre-#25268 code did
`pendingBlocks.forEach(b -> b.writer().flushPendingBlock(...))` in the freeze branch; that was removed by
commit b2d9338469). Closed but unacked blocks survive through the buffer snapshot.

### 8.2 Restart

`init()` reconstructs `lastBlockHash` from `BlockStreamInfo` (BSM:418-490). On the first block,
`recoverPendingBlocks()` runs only if `hintsEnabled && platformState.hasLastFrozenTime()` (BSM:725-733). It
scans every entry of `blockFileDir`, takes `.pnd.json` files in descending order and stops at the first
number that is not `currentBlock-1, -2, ...` (FBW:227-318). Recovered blocks get a fresh writer, their items
are replayed into it, and they wait for the next signature to be proven indirectly. Since the only remaining
producer of `.pnd.json` is the fatal flush (section 8.4), and a restart after a fatal flush resumes from an
older saved state, the contiguity condition is rarely met.

`loadContiguousPendingBlocks` calls `requireNonNull(entry.listFiles(filter))` on every entry of
`blockFileDir` (FBW:241-245); a regular file directly under that directory makes it throw, which
`recoverPendingBlocks` swallows (BSM:783-785).

### 8.3 BEHIND / reconnect

BEHIND: `hintsService.cancelSignings()` (Hedera:803-807); the cancellations are logged (BSM:1147-1151) and
the affected pending blocks stay in `pendingBlocks` of the old manager. Reconnect rebuilds the Dagger
component (new `BlockStreamManagerImpl`, new `BlockBufferService`, new connection manager); the old
connection manager is shut down (Hedera:1574-1576). The old manager's open and pending writers are never
closed. Blocks between the node's last produced block and the reconnect state's block are never produced by
this node.

### 8.4 ISS / CATASTROPHIC_FAILURE

- ISS notification: `FatalIssListenerImpl` only logs and optionally stages the ISS block
  (`.../state/listeners/FatalIssListenerImpl.java`). With the platform defaults (`haltOnAnyIss=false`,
  `haltOnCatastrophicIss=false`, `automatedSelfIssRecovery=false`) a self-ISS node keeps handling rounds and
  keeps producing and streaming blocks. Its block hashes differ from the majority's, so its signing attempts
  cannot reach the hinTS threshold (`totalWeight / signingThresholdDivisor`).
- CATASTROPHIC_FAILURE (Hedera:776-801): `notifyFatalEvent()` sets `fatalShutdownRequested`;
  `awaitFatalShutdown(10s)` waits for the handle thread to reach a round boundary, where
  `flushOpenAndPendingBlocksForTriage()` (BSM:2038-2079) writes every pending block as `.pnd.gz`+`.pnd.json`
  and the open block as `.open.gz`. After that `writeItem`, `startRound`, `endRound` are no-ops. Then ISS
  staging, connection shutdown, triage staging.

### 8.5 Writer I/O failure

`FileBlockItemWriter` throws on open, write and close failures. During the block this poisons the pipeline
(section 4). During proof completion the exception escapes `finishProofWithSignature` after the block was
polled from `pendingBlocks`: the block is neither proven nor counted as complete, and in FILE_AND_GRPC its
gRPC `BlockState` is never closed.

### 8.6 Signer not ready

No block closes (not even on the freeze round); all rounds accumulate in one block. In BLOCKS mode the 40MB
`maxBlockExecutionSizeBytes` throttle then rejects further user transactions until the block closes.

## 9. Invariants the code relies on

1. Exactly one writer per block; `writer != null` iff a block is open (BSM:686, 1076).
2. `SequentialTask`s for one block run in order, and `worker.sync()` is called before any subtree root is read.
3. The state hash of the previous block's last round eventually arrives (`endRoundStateHashes`), otherwise the handle thread blocks forever at BSM:968.
4. Proofs are written in block-number order (`synchronized finishProofWithSignature`, queue order).
5. `pendingBlocks` is contiguous; a gap makes `generateStateProof` throw and the block is dropped (BSM:1495-1509).
6. A signature for some later block eventually arrives; there is no other way out of `PendingProof` in normal operation.
7. Something outside the CN removes `.blk.gz`/`.mf` files and keeps `blockFileDir` from filling.
8. `blockFileDir` contains only directories (section 8.2).
9. Every `BlockState` opened in the buffer is eventually closed; the streaming worker has no way to skip an unclosed block.

## 10. Coherence of late proofs with the BN's end-of-block expectation

- Wire order per block is always header, items, footer, proof, then `BlockEnd`; a block is never ended without a proof.
- A late signature delays `BlockEnd(N)` and, because the worker is strictly sequential, all of N+1.. as well. When a later signature arrives, all waiting blocks are closed in one burst with indirect proofs and the stream catches up from the buffer.
- The BN verifies both proof kinds (`BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/verifier/BlockVerifier.java:102-126`).
- A publisher that holds block N open while other publishers finish N+4 is ended with `EndStream(TIMEOUT)` and N is rescheduled (`BN:.../LiveStreamPublisherManager.java:848-854`). With a single publisher, or when every publisher is waiting on the same signature, the BN simply waits.
