# Cross-cutting map: lifecycle, restart, upgrade, version skew, cutover (CN <-> BN)

Scope: what happens to the CN->BN publish protocol at the edges of normal operation. Static read of
BN HEAD 232ca055 and CN HEAD 5c0d5a8c. Citations are `BN:path:line` / `CN:path:line`.
Abbreviations: `S/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`,
`B/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/`,
`A/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/`,
`C/` = `hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`,
`P/` = `block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`,
`V/` = `block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/`.

Not verified here (out of scope / not read): TSS signing internals, BN persistence fsync semantics,
the CN-side uploader sidecar (not in either repo), platform freeze/PCES mechanics.

---

## 1. Config knobs that decide lifecycle behaviour (actual defaults)

| Knob | Default | Where | Lifecycle effect |
|---|---|---|---|
| `blockStream.streamMode` | **BLOCKS** | CN:C/BlockStreamConfig.java:67 | Read once at boot into `Hedera.streamMode` (CN:A/Hedera.java:575). BN doc still says default is BOTH (BN:docs/block-node/operations/version-compatibility.md "If blocks are not reaching") |
| `blockStream.writerMode` | **FILE_AND_GRPC** | CN:C/BlockStreamConfig.java:69 | Writer chosen once per Dagger graph (CN:B/BlockStreamModule.java:104-113) |
| `blockStream.enableCutover` | **true** | CN:C/BlockStreamConfig.java (enableCutover) | Gates the one-way BlockStreamInfo overwrite (section 9) |
| `blockStream.streamWrappedRecordBlocks` | false | same | When true the normal block stream is NOT forwarded to gRPC; WRBs are (CN:S/FileAndGrpcBlockItemWriter.java:45-48) |
| `blockStream.blockPeriod` | 2s | same | 150-block buffer = ~300 s |
| `blockStream.buffer.maxBlocks` / `maxBytes` | 150 / 15g | CN:C/BlockBufferConfig.java | saturation basis |
| `blockStream.buffer.actionStageThreshold` / `recoveryThreshold` | 50.0 / 85.0 | same | switch BN at 50%; release back pressure at <=85% |
| `blockStream.buffer.isBufferPersistenceEnabled` / `bufferDirectory` | true / `/opt/hgcapp/blockStreams/buffer` | same | restart buffer |
| `blockStream.buffer.ackedBlocksToRetain` | 10 | same | resend window after ack |
| `blockStream.buffer.maxInProgressBlocks` | 5 | same | unproven blocks count toward saturation |
| `blockStream.buffer.minAcksRequiredPerBlock` | 1 | same | >1 enables observer connections |
| `blockStream.buffer.disconnectedBlockNodeAckExpirationSeconds` | 60 | same | |
| `blockNode.blockNodeConnectionFileDir` | `data/config` | CN:C/BlockNodeConnectionConfig.java | directory watched for `block-nodes.json` |
| `blockNode.globalCoolDownSeconds` / `basic` / `extended` | 10 / 15 / 30 | same | reconnect pacing |
| `blockNode.maxEndOfStreamsAllowed` / `endOfStreamTimeFrame` | 5 / 30s | same | |
| `blockNode.maxBehindPublishersAllowed` / `TimeFrame` / `IgnorePeriod` | 3 / 30s / 5s | same | |
| `blockNode.streamResetPeriod` / `Jitter` | 24h / 30m | same | periodic reconnect |
| `blockNode.connectionMonitorCheckIntervalMillis` | 200 | same | monitor loop period |
| `blockNode.wantedBlockExpirationMillis` | 2000 | same | staleness of BN `nextExpectedBlock` |
| `blockNode.blockNodeStatusTimeout` | 1s | same | serverStatus probe |
| `hedera.nowFrozenWriteTimeout` | 60s | CN:C/HederaConfig.java:95 | max wait at freeze for proofs + acks |
| `tss.useDeterministicHintsSignatures` | false | CN:C/TssConfig.java:46 | if true, partial sigs only incorporated at handle |
| `blockStream.jumpstart.*` | blockNum -1 (unset) | CN:C/BlockStreamJumpstartConfig.java | WRB hash catch-up input |
| BN `producer.duplicateBlockSkipWindow` | 5 | BN:P/PublisherConfig.java | SkipBlock vs EndOfStream(DUPLICATE_BLOCK) |
| BN `producer.staleResendPruneBuffer` | 100 | same | |
| BN `producer.publisherUnavailabilityTimeout` | 300 (s) | same | |
| BN `node.earliestManagedBlock` | 0 | BN:block-node/app-config/.../node/NodeConfig.java:22 | lets a BN start mid-chain |
| BN `roster.bootstrap.tss.blockNodeSourcesPath` / `queryPeerInterval` | "" / 60000 ms | BN:block-node/roster-bootstrap-tss/.../RosterBootstrapTssConfig.java | peer source of ledger id |
| BN `roster.bootstrap.rsa.mirrorNodeBaseUrl` / `mnSubsequentQueryIntervalMillis` | "" / 60000 | BN:block-node/roster-bootstrap-rsa/.../RsaRosterBootstrapConfig.java | WRB address book source |
| BN `cloud.storage.download.*` | all empty (idle) | BN:block-node/cloud-storage-download/.../CloudStorageDownloadConfig.java | recover from CN upload bucket |
| BN helm `replicaCount` | 1 | BN:charts/block-node-server/templates/statefulset.yaml:13 | a pod restart is a full outage of that BN |

Derived switch (the single most important lifecycle fact):

```
isBackpressureEnabled() == (streamMode == BLOCKS && writerMode == GRPC)      CN:S/BlockStreamingBase.java:79-82
```

With the defaults (BLOCKS + FILE_AND_GRPC) back pressure is OFF: a saturated buffer prunes
*unacknowledged* blocks (CN:S/BlockBufferService.java:958-982) and the node keeps running. Nothing in the CN
re-reads `.blk.gz` files to re-stream them; recovery of blocks that left the buffer unacked is entirely
out-of-band (uploader sidecar + BN `cloud-storage-download` plugin, or BN-to-BN backfill).

---

## 2. Components and who owns what at the edges

CN
- `Hedera.onStateInitialized` rebuilds the whole Dagger graph on every init, including RECONNECT; the old
  `BlockNodeConnectionManager` is shut down first (CN:A/Hedera.java:1560-1578).
- `BlockNodeConnectionManager` is started as a side effect of Dagger provisioning (CN:B/BlockStreamModule.java:57-75).
  `start()` = `BlockBufferService.start()` (load buffer from disk, start 1 s worker) -> `BlockNodeConfigService.start()`
  (load + watch `block-nodes.json`) -> daemon thread `bn-conn-monitor` (CN:S/BlockNodeConnectionManager.java:246-283).
- `shutdown()` = stop blocking-IO executor -> config service shutdown -> `BlockBufferService.shutdown()` (persist closed
  unacked blocks, **clear the buffer**, reset watermarks, fail ack futures) -> `onTerminate(SHUTDOWN)` on every node
  (CN:S/BlockNodeConnectionManager.java:214-241, CN:S/BlockBufferService.java:222-252).
- `BlockStreamManagerImpl` owns block numbering (`blockNumber = BlockStreamInfo.blockNumber + 1`,
  CN:B/impl/BlockStreamManagerImpl.java:723), the pending-proof queue, and the fatal/triage flush.
- `BlockBufferService` owns `highestAckedBlockNumber`, `earliestBlockNumber`, `lastProducedBlockNumber`.

BN
- `LiveStreamPublisherManager` owns `lastPersistedBlockNumber` (== ack watermark), `nextUnstreamedBlockNumber`
  (== `nextExpectedBlock` published via serverStatus), `blocksToResend`.
- Initialisation after restart: `lastPersisted = storedBlocks.getLast().rangeEnd()` (or -1),
  `nextUnstreamed = max(earliestManagedBlock, lastPersisted + 1)` (BN:P/LiveStreamPublisherManager.java:905-934).
- `VerificationServicePlugin` + `VerificationDataProvider` own the verification root of trust: one `TssData`
  (ledger id) and an RSA address-book history.

Threads touching lifecycle on the CN: handle thread (freeze wait, back pressure), platform status thread
(FREEZE_COMPLETE / CATASTROPHIC_FAILURE), `bn-conn-monitor` (200 ms), buffer worker (1 s single-thread scheduler),
`BlockNodesConfigWatcher` (platform daemon), per-connection worker + virtual-thread blocking IO executor,
state-saved notification thread (`persistBuffer`).

---

## 3. CN startup: which block, and how it learns what the BN has

```mermaid
sequenceDiagram
    participant H as Hedera (init)
    participant M as ConnectionManager
    participant Buf as BlockBufferService
    participant BN as Block node
    H->>M: Dagger provides -> start()
    M->>Buf: start(): loadBufferFromDisk()
    Note over Buf: newest numeric dir under bufferDirectory<br/>every block restored as CLOSED, unacked
    loop every 200 ms (bn-conn-monitor)
        M->>BN: serverStatus (1 s timeout) per candidate
        BN-->>M: nextExpectedBlock (= nextUnstreamed, or -1 below earliestManagedBlock)
        M->>M: isBlockNodeWithinRange(wanted, earliest, lastProduced)
        M->>BN: open publish stream, streamingBlockNumber = wantedBlock
    end
    Note over M,BN: if wanted == -1: streamingBlockNumber = lastProducedBlockNumber on first loop
```

- Selection: by priority group, in-range candidates first, else globally lowest "ahead" wanted block
  (CN:S/BlockNodeConnectionManager.java:300-347, 379-438).
- Range test (CN:S/BlockNodeConnectionManager.java:1357-1408):
  - `lastProduced == -1` (fresh boot, empty buffer): every reachable BN is accepted.
  - `wanted < -1`: out of range, cool down.
  - `wanted != -1 && wanted < earliestAvailable`: out of range, cool down scaled by distance
    (>=35% of maxBlocks -> 30 s, >=20% -> 15 s; CN:S/BlockNode.java:608-631).
  - otherwise in range (including wanted > lastProduced: "ahead").
- The new connection's first block is the BN's `wantedBlock` (CN:S/BlockNodeConnectionManager.java:1193-1215), cached
  for at most 2 s (CN:S/BlockNode.java:560-574).
- The worker resolves the block each loop (CN:S/BlockNodeStreamingConnection.java:1174-1225):
  - block present -> stream it;
  - block absent and `< earliestAvailable` -> `EndStream(TOO_FAR_BEHIND)` and close;
  - block absent otherwise -> wait silently (assumed "not produced yet").
- There is no handshake message. The publish protocol has no version or capability negotiation and no
  chain-identity check; the only pre-stream exchange is the unary `serverStatus`.

Fresh-boot corner: BN wants X, CN will produce Y > X. Connection opens with `streamingBlockNumber = X`,
`earliest == -1` so it waits; when the CN opens Y, `earliest = Y`, X < Y -> TOO_FAR_BEHIND -> BN gets
`notifyTooFarBehind(latest)` and asks backfill to fetch up to `latest` (BN:P/PublisherHandler.java:936-941,
BN:block-node/backfill/.../BackfillPlugin.java:686-).

Invariant the wait branch relies on: *the buffer is contiguous from `earliest` to `lastProduced`*. It is not
after a reconnect or after a stale buffer directory is loaded (section 5), see finding "hole in buffer".

---

## 4. Steady-state edges on the wire (only what matters for lifecycle)

BN header decision (BN:P/LiveStreamPublisherManager.java:1099-1131):

| Offered block n | Action | Wire |
|---|---|---|
| in `blocksToResend` | ACCEPT (first), SKIP (others) | - / SkipBlock |
| `n <= lastPersisted`, gap <= 5 | SKIP_AND_ACK | SkipBlock + BlockAcknowledgement(lastPersisted) |
| `n <= lastPersisted`, gap > 5 | END_DUPLICATE | EndOfStream(DUPLICATE_BLOCK) |
| `lastPersisted < n < nextUnstreamed` | SKIP | SkipBlock |
| `n == nextUnstreamed` | ACCEPT (CAS winner) | - |
| `n > nextUnstreamed` | SEND_BEHIND | BehindPublisher(lastPersisted) |

CN reactions:
- Ack(n): cumulative, source-agnostic. `acknowledgeBlock(n, endpoint)`; if n > streaming or > produced, jump to n+1
  (CN:S/BlockNodeStreamingConnection.java:278-320). `block_root_hash` in the ack is never compared with the CN's own
  hash (no reference in CN:S/).
- EndOfStream(code, blockNumber): `blockNumber` is treated as an ack (CN:S/BlockNodeStreamingConnection.java:341).
  TIMEOUT / DUPLICATE_BLOCK / BAD_BLOCK_PROOF / INVALID_REQUEST -> close, no cool down; everything else
  (SUCCESS, ERROR, PERSISTENCE_FAILED, UNKNOWN) -> close + 15 s cool down; >5 in 30 s -> 30 s cool down
  (CN:S/BlockNodeStreamingConnection.java:346-378, CN:S/CloseReason.java).
- BehindPublisher(b): stream b+1 if buffered, else `EndStream(TOO_FAR_BEHIND)` when b+1 < earliest, else
  `EndStream(ERROR)` (CN:S/BlockNodeStreamingConnection.java:442-493).
- ResendBlock(b): same shape (CN:S/BlockNodeStreamingConnection.java:410-433).

BN ack source: `handlePersisted` for a block persisted from ANY source (publisher, backfill, bucket download)
advances `lastPersistedBlockNumber` and acks every connected publisher, clamped only by blocks this manager
knows are in flight or awaiting resend (BN:P/LiveStreamPublisherManager.java:586-650, 715-).

---

## 5. CN crash-restart with a persisted buffer

Write path (CN:S/BlockBufferService.java:857-886, CN:S/BlockBufferIO.java):
- Triggers: every `StateWriteToDiskCompleteNotification` (CN:A/state/listeners/WriteStateToDiskListener.java:59-64)
  and `shutdown()`.
- Content: blocks that are CLOSED (have a proof) and `> highestAcked`. Open/unproven blocks are never persisted.
- Layout: `<bufferDirectory>/<epochMillis>/block-<n>.bin`, `[int length][BufferedBlock protobuf]`,
  `Files.write(CREATE_NEW)`, no fsync, no temp+rename, no manifest. Older directories are deleted after the new one
  is fully written.
- If there is nothing to persist the method returns before `bufferIO.write`, so the previous directory is NOT
  cleaned up (CN:S/BlockBufferService.java:874-877).
- `isAcknowledged` in the file is always false by construction (only unacked blocks are written).

Read path (CN:S/BlockBufferService.java:751-835):
- Picks the directory with the highest numeric name; files that fail to parse are skipped individually.
- Each block is restored CLOSED; `lastProducedBlockNumber` and `lastBlockClosed` are raised to the restored max.
  `earliestBlockNumber` is not set until the first prune (1 s later).
- Replay interplay: after restart the platform replays rounds after the saved state, `BlockStreamManagerImpl`
  re-opens those block numbers; `openBlock` ignores a block already present and closed
  (CN:S/BlockBufferService.java:357-361), `addItem`/`closeBlock` ignore closed blocks, so the restored copy wins.

Failure paths:
- Kill -9 / OOM: only what was persisted at the last state save survives; blocks after the saved state are
  regenerated by replay (their proofs depend on signing completing again - not verified here).
- Power loss mid-write: newest directory may hold zero-length or truncated files; they are skipped with an error
  log; the older complete directory has not yet been deleted only if the crash happened before `cleanupOldFiles`,
  but the reader still prefers the newest (partial) directory.
- Stale directory: persisted at save S1 (blocks 100-105 unacked), everything acked by S2 (no write, no cleanup),
  crash, restart from S2 at block ~500. Blocks 100-105 come back as unacked, `lastProduced = 105`. Harmless when the
  BN is at ~500 (first ack >= 105 prunes them), but creates the non-contiguous buffer described in section 3.
- Pending-proof blocks: `.pnd.json` + `.pnd.gz` recovery exists (`recoverPendingBlocks`,
  CN:B/impl/BlockStreamManagerImpl.java:725-732, 764-786) and is gated on `platformState.hasLastFrozenTime()`,
  but the only writer of those files today is the catastrophic-failure triage flush
  (CN:B/impl/BlockStreamManagerImpl.java:2098-2112; callers 2057, 2089). See section 6.

---

## 6. CN freeze-upgrade

```mermaid
sequenceDiagram
    participant HT as Handle thread
    participant BSM as BlockStreamManagerImpl
    participant Buf as BlockBufferService
    participant PS as Platform status thread
    HT->>BSM: endRound(freezeRound) closes freeze block F, sign(F)
    HT->>HT: awaitFreezeRoundBlockProofsAndAcks (<= nowFrozenWriteTimeout = 60 s)
    Note over HT: allOf(pendingBlockProofsFuture, noOpenWrbWritersFuture)<br/>then, only if hasActiveStreamingConnection(), acknowledgedThroughFuture(F)
    alt completes
        HT-->>HT: return freeze state
    else timeout / exception
        HT-->>HT: WARN "returning the freeze state to the platform anyway"
    end
    PS->>PS: FREEZE_COMPLETE
    PS->>Buf: connectionManager.shutdown() -> persist CLOSED unacked blocks, clear buffer
```

- Code: CN:A/Hedera.java:1794-1895; FREEZE_COMPLETE handler CN:A/Hedera.java:766-775.
- Ack wait is skipped entirely when there is no active streaming connection at that instant
  (CN:A/Hedera.java:1869-1885) - a BN that is mid-reconnect means no wait.
- What survives a timeout:
  - proven-but-unacked blocks: persisted to the buffer directory at shutdown, restored after the upgrade
    (format `BufferedBlock` must stay readable by the next release);
  - **unproven blocks (incl. possibly the freeze block)**: not persisted by the buffer (not closed), not flushed as
    `.pnd` (that writer was removed from the freeze path in CN commit b2d9338469; before it,
    `endRound` flushed all pending blocks at the freeze round). After restart `recoverPendingBlocks` finds nothing.
    In FILE / FILE_AND_GRPC mode the `.blk.gz` stays on disk without `.mf` marker and without proof.
- After the upgrade the CN starts at `F + 1`. If no BN holds F, every BN answers `BehindPublisher(F-1)`, the CN
  answers `EndStream(TOO_FAR_BEHIND)`, BN backfill finds no source. Only exit: operator action
  (`earliestManagedBlock`, or injecting F by other means).
- Partial signatures after the freeze round rely on pre-handle incorporation
  (CN:A/hints/handlers/HintsPartialSignatureHandler.java:93-135); with `tss.useDeterministicHintsSignatures=true`
  they are only incorporated at handle (same file :142-151), which does not run after the freeze round.
- WRB writers still open at `BlockRecordManagerImpl.close()` are flushed with `PendingProof.DEFAULT`
  (CN:A/records/impl/BlockRecordManagerImpl.java:429-437), which the pending-block loader rejects (no block
  timestamp / sibling hashes; CN:S/FileBlockItemWriter.java loadContiguousPendingBlocks) - so they are triage
  artefacts, not recoverable blocks.

Catastrophic failure (ISS) path: `notifyFatalEvent` -> `awaitFatalShutdown` (flush open block as `.open.gz`, pending as
`.pnd.gz` + `.pnd.json`) -> stage ISS block -> `connectionManager.shutdown()` (CN:A/Hedera.java:776-806).

---

## 7. CN reconnect (state sync after falling behind)

- `BEHIND`: in-flight signings are cancelled (CN:A/Hedera.java:807-811); blocks awaiting proof on this node will
  never close.
- On reconnect completion `onStateInitialized(RECONNECT)` shuts down the old manager (persist + clear) and builds a
  new graph (load from disk). `BlockStreamManagerImpl.init` continues from the received state's
  `BlockStreamInfo.blockNumber + 1`.
- Result: the buffer holds [old closed unacked blocks] + [new blocks], with a hole for everything the node never
  produced. Other CNs normally covered the hole at the BN, so the first ack jumps the stream forward
  (CN:S/BlockNodeStreamingConnection.java:303-319).
- Schema `restart()` hooks also run with trigger RECONNECT (CN:A/state/merkle/MerkleSchemaRegistry.java:189-200).

---

## 8. BN restart, rolling upgrade, version skew

BN graceful stop: every handler gets `EndOfStream(SUCCESS, blockNumber = lastPersisted)` then `onComplete`
(BN:P/LiveStreamPublisherManager.java:397-409). CN treats SUCCESS as a non-transient end: 15 s node cool down.
In-flight, unverified or unpersisted blocks are dropped at the BN; the CN still holds them unacked.

BN start: `nextExpectedBlock` comes from stored ranges only (section 2). The first block after restart is accepted
on number alone; "Only handle failed verifications ... first block received after a restart"
(BN:P/LiveStreamPublisherManager.java:478-490).

"Zero-downtime upgrade" (BN:docs/block-node/operations/zero-downtime-upgrade.md) is CN-side failover, not BN HA:
- requires a second BN in each CN's `block-nodes.json` with a different priority;
- the helm chart is a single-replica StatefulSet;
- the primary must backfill the window from a peer, and backfill is off unless
  `backfill.blockNodeSourcesPath` is set (doc says so explicitly);
- switch back happens when the monitor sees a higher-priority candidate
  (CN:S/BlockNodeConnectionManager.java:835-856), subject to the 10 s global cool down.

Version skew handling on the BN (BN:V/hasher/BlockHasher.java:236-383, BN:P/LiveStreamPublisherManager.java:535-562):

| Condition in a block from a newer CN | Failure type | Publisher-side effect |
|---|---|---|
| unknown item, field number >= 20, category 3..15 | hashed by numbering rule | accepted |
| unknown item, category 0 or 19 | ignored | accepted |
| unknown item, field < 20, or category 1, 2, 16-18 | UNSUPPORTED_ITEM_TYPE | **END_ALL: EndOfStream(ERROR) to every publisher, tracking cleared, no resend** |
| REDACTED_ITEM / FILTERED_SINGLE_ITEM | UNSUPPORTED_ITEM_TYPE | END_ALL |
| proof oneof not recognised | no verifier -> MISSING_MANDATORY_ITEM | resend scheduled, streams stay open (loops) |
| no TSS data loaded | MISSING_VERIFICATION_DATA | END_ALL |
| TSS library rejects ledger id / signature format | BAD_BLOCK_PROOF | end supplier only, resend scheduled |
| footer hash not 32 bytes (other digest) | UNSUPPORTED_STREAM_FORMAT | resend scheduled, streams stay open |
| known item + extra unknown field | UNSUPPORTED_STREAM_FORMAT | resend scheduled |

`UNSUPPORTED_HAPI_VERSION` is defined and mapped but never produced by block-verification (no producer found by
grep); the header's `hapiProtoVersion`/`softwareVersion` are not compared with anything.

CN side has no notion of "this BN cannot verify my release": ERROR -> 15 s cool down -> retry forever; after 5 EoS in
30 s -> 30 s. With back pressure on (BLOCKS + GRPC) that ends in a stalled handle thread after ~150 unacked blocks;
with it off the blocks leave the buffer unacked.

Documented fences (BN:docs/block-node/operations/version-compatibility.md): BN 0.41/CN 0.77 (hash tree change, BN
store reset recommended) and BN 0.45/CN 0.79 (TSS library change: ledger id and signature format change, BN TSS data
and block store must be reset "at the same time as their Consensus Nodes"). Both are flag-day upgrades.

Verification data lifecycle on the BN:
- TSS: a single current `TssData`; replaced by any datum with a ledger id and a strictly greater `validFromBlock`
  (BN:block-node/facility-app-state/.../ApplicationStateFacilityPlugin.java:279-299, BN:V/VerificationDataProvider.java:136-163).
  Sources: bootstrap file, peer BNs polled every 60 s (`RosterBootstrapTssPlugin.queryPeerTssData`,
  BN:block-node/roster-bootstrap-tss/.../RosterBootstrapTssPlugin.java:168-175), or a `LedgerIdPublication` found in
  block 0 while it is being hashed, i.e. before that block is verified (BN:V/hasher/BlockHasher.java:266-277).
  Verification passes only `(ledgerId, signature, rootHash)` to the native library (BN:V/verifier/TSSVerifier.java:98-100),
  so roster rotations need no BN-side data as long as the signature carries its chain of trust.
- RSA (WRBs): address-book history by block number from bootstrap file, peer BNs or the mirror node REST API,
  refreshed every 60 s. Acceptance rule is `validCount > 0` with unknown signers skipped
  (BN:V/verifier/RSAProofVerifier.java:206-212).

---

## 9. `block-nodes.json` dynamic changes

- Loaded at start and on ENTRY_CREATE/MODIFY for a path named exactly `block-nodes.json` in the watched directory
  (CN:S/BlockNodeConfigService.java:334-345). ENTRY_DELETE = empty config (all connections terminated).
- Parse failure or zero valid entries or duplicate `address:streamingPort` -> keep previous config
  (CN:S/BlockNodeConfigService.java:176-232). A syntactically valid file with an empty `nodes` list is honoured as
  "no block nodes" (:194-202).
- Each accepted load bumps a version; the monitor diffs by streaming endpoint: add / update (`onConfigUpdate`) /
  remove (`onTerminate(CONFIG_UPDATE)`) (CN:S/BlockNodeConnectionManager.java:718-781).
- Watcher exit paths call `shutdown()` of the config service: interrupt, closed watch service, or `key.reset()`
  returning false (CN:S/BlockNodeConfigService.java:348-362). `shutdown()` sets `latestConfigRef = null`
  (:156), which the monitor interprets as "All block node configurations removed" and terminates every connection
  (CN:S/BlockNodeConnectionManager.java:722-730). Nothing restarts the watcher.
- A Kubernetes ConfigMap/Secret volume updates by swapping the `..data` symlink; no event carries the name
  `block-nodes.json`, so live reload does not fire there (inference from the filter at :334, not tested).

---

## 10. Cutover RECORDS -> BOTH -> BLOCKS

What the CN code keys on:
- `streamMode` selects which managers run each round (CN:A/Hedera.java:1766-1783): RECORDS = record manager only;
  BOTH = both, record file closed in lockstep with the block; BLOCKS = block stream manager only.
- gRPC content before cutover: with `streamWrappedRecordBlocks=true` the `@Named("wrb")` writer (always gRPC,
  CN:B/BlockStreamModule.java:122-131) publishes WRBs numbered as record blocks, and the preview block stream is kept
  off gRPC (CN:S/FileAndGrpcBlockItemWriter.java:45-48).
- The actual cutover is a schema `restart()` hook, `V0740BlockStreamSchema.restart`
  (CN:B/schemas/V0740BlockStreamSchema.java:58-259): if `!genesis && enableCutover && !BlockInfo.previewStreamOverwritten`
  it overwrites `BlockStreamInfo` with data derived from `BlockInfo` (block number = last record block, trailing hashes,
  previous WRB root hash, intermediate hashing state). The preview values are logged and lost.
- The state flag `previewStreamOverwritten=true` is written only when
  `isUpgrade && trigger != RECONNECT && trigger != GENESIS && streamMode != RECORDS && overwriteExecuted`
  (CN:A/Hedera.java:1100-1107, 1699-1708).
- `BlockStreamManagerImpl.init(state, lastBlockHash, cutoverSchemaExecuted)` then seeds from cutover data
  (CN:B/impl/BlockStreamManagerImpl.java:418-460) and the first post-cutover block is `lastRecordBlock + 1`, whose
  previous-block hash is the last WRB root hash - block numbering is continuous across the boundary for the BN.
- Jumpstart: `WrappedRecordBlockHashMigration` runs from `ServicesMain` at boot when `jumpstart.blockNum >= 0`
  (CN:A/ServicesMain.java:243-252) to bring WRB hash state up to date from the on-disk hashes file.

What BN operators must do by hand (BN:docs/block-node/Cutover-Process.md,
BN:docs/block-node/operations/preparing-your-block-node-for-wrb-cutover.md):
reset the block store to drop preview blocks, provision the RSA roster (file or mirror node URL), configure
backfill sources and backfill weeks of WRB history, provision the TSS bootstrap file (on mainnet the ledger id is
not in block 0), and at the BN 0.45 fence reset TSS data.

Reversibility:
- State: the overwrite destroys the preview `BlockStreamInfo` and sets a one-way flag; there is no inverse migration.
- Streams: in BLOCKS mode the record manager is not advanced (`BlockInfo.lastBlockNumber` "stays at the last record
  block", CN:B/impl/BlockStreamManagerImpl.java:636), so switching back to BOTH/RECORDS would resume the record
  stream with a hole and a stale running hash. Treat BLOCKS as one-way.
- BN: block stores were reset for the cutover; rolling back the CN release does not bring preview data back.

Loss / stall windows around the boundary:
1. Freeze block or earlier blocks unproven after 60 s at the cutover freeze (section 6).
2. Last WRBs whose RSA signatures did not complete: only obtainable from the offline-wrapped RBH node.
3. First TSS block on a BN without TSS data: MISSING_VERIFICATION_DATA -> END_ALL for every CN.
4. BN that still holds preview blocks at numbers >= the first authoritative block: `n <= lastPersisted` ->
   SkipBlock/DUPLICATE_BLOCK and an ack for data it does not have.

---

## 11. Invariants the code relies on (and where they can break)

| Invariant | Relied on by | Breaks when |
|---|---|---|
| Ack(n) from a BN means that BN durably holds every block <= n | CN prune (CN:S/BlockBufferService.java:935-957), freeze wait | BN acks on any persisted notification incl. backfill ahead of a gap; BN restored from an older volume; BN holding preview blocks |
| CN buffer is contiguous from `earliest` to `lastProduced` | wait branch in `switchBlockIfNeeded` | reconnect, stale buffer directory |
| Every closed block eventually gets a proof before shutdown | freeze wait, buffer persistence (closed only) | signing slower than 60 s at freeze; node BEHIND |
| BN can verify whatever the current CN release emits | END_ALL policy, CN retry loop | CN upgraded before BN across a fence; new item in a reserved category |
| One ledger id for the life of the BN | single `TssData` | TSS library change (0.45 fence); bad peer data |
| `block-nodes.json` watcher lives as long as the manager | config lifecycle | watch key invalidated |
| Cutover overwrite happens exactly once, on all nodes, at an upgrade | BlockStreamInfo consistency | `enableCutover` true while the flag is unset on a non-upgrade restart or reconnect |
