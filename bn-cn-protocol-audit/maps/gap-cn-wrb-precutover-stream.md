# Map: CN wrapped-record-block (WRB) production and gRPC streaming before the BLOCKS switch

Scope: the path that is live on the wire immediately before `blockStream.streamMode=BLOCKS`, and the boundary into native blocks.
Repos: CN `hiero-consensus-node` @ 5c0d5a8c, BN `hiero-block-node` @ 232ca055. All statements are from production code read directly.
Path prefixes: `CN:app/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/`, `CN:cfg/` = `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`, `BN:ver/` = `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/`.

## 1. What a WRB is

A WRB is a block-stream `Block` with exactly four items, numbered with the **record block number**:

| # | Item | Built where | Content |
|---|------|-------------|---------|
| 0 | `BlockHeader` | `CN:app/records/impl/WrappedRecordFileBlockHashesCalculator.java:83-92` | `number` = record block number, `blockTimestamp` = first record's consensus time, `hashAlgorithm` from `blockStream.digestType` |
| 1 | `RecordFileItem` | same file `:66-80` | one item holding the whole `RecordStreamFile` (all `RecordStreamItem`s of the 2 s record block) **and** all sidecar files |
| 2 | `BlockFooter` | `CN:app/records/impl/BlockRecordManagerImpl.java:979-985` | `previousBlockRootHash`, `rootHashOfAllBlockHashesTree` from this node's in-memory wrapped chain; `startOfBlockStateRootHash` = empty-subtree hash |
| 3 | `BlockProof{signedRecordFileProof}` | `BlockRecordManagerImpl.java:992-1010` | `version` = `hedera.recordStream.recordFileVersion`, list of `(nodeId, RSA signature)` |

Block root hash = `BlockRootTree.computeBlockRootHash(tsHash, prevRoot, allPrevRoot, empty, empty, empty, outputItemsRoot, empty, empty)` (`BlockRecordManagerImpl.java:644-672`), where `outputItemsRoot` is a 2-leaf tree over the serialized header and record-file items (`Calculator:98-102`).

**What the proof signs.** The RSA signatures are over the **legacy record-file hash** returned by the real V6 record writer (`BlockRecordWriterV6.close`, hash of the bytes written to disk) - `signAndCloseWrbAsync` waits on `recordFileHashFutures[blockNumber]` and calls `blockHashSigner.sign(recordFileHash, LIST_OF_PARTIAL_SIGNATURES)` (`BlockRecordManagerImpl.java:910-916, 948-952`). The signature does **not** cover the block root hash, the footer, or the header. BN recomputes `SHA-384(int32be(6) || record_file_contents bytes)` from the item and checks each signature (`BN:ver/verifier/RecordFileSignedPayload.java:37-40`, `BN:ver/verifier/RSAProofVerifier.java:124-200`).

Consequences that the rest of the design leans on:
- The WRB `record_file_contents` bytes are produced by a second, independent serialisation (PBJ `RecordStreamFile` in the calculator, sidecar splitting mirrored in `WrappedRecordSidecarUtils`) and must be byte-identical to what the V6 writer hashed. Nothing on the CN compares the two before the block is closed.
- Footer values (`previousBlockRootHash`, `rootHashOfAllBlockHashesTree`) are authenticated by nothing. Their only source is the jumpstart config plus the migration vote (section 6).
- Each CN assembles its own signature list (first set exceeding half the weight to reach its pre-handle), so the proof bytes of block N differ between CNs while the root hash is the same when chains agree.

## 2. Config knobs and defaults

| Property | Default | Scope | Effect on this path |
|---|---|---|---|
| `blockStream.streamMode` | `BLOCKS` | network | RECORDS / BOTH / BLOCKS. WRBs only arise in RECORDS and BOTH (`CN:cfg/BlockStreamConfig.java:38`) |
| `blockStream.writerMode` | `FILE_AND_GRPC` | node | `streamToBlockNodes()` = `writerMode != FILE` (`BlockStreamConfig.java:84-86`); this alone gates `BlockBufferService` and the connection manager (`CN:app/blocks/impl/streaming/BlockStreamingBase.java:45-50`) |
| `blockStream.streamWrappedRecordBlocks` | `false` | network | cached at construction in `BlockRecordManagerImpl.java:305`; read **per call** in `FileAndGrpcBlockItemWriter.java:45-48` |
| `blockStream.enableCutover` | `true` | network | gates `V0740BlockStreamSchema.restart` (`CN:app/blocks/schemas/V0740BlockStreamSchema.java:66`) |
| `blockStream.digestType` | `SHA_256` | network | WRB tree hash |
| `hedera.recordStream.logPeriod` | `2` s | node | record block period (RECORDS mode); in BOTH the record file closes when the preview block closes |
| `hedera.recordStream.liveWritePrevWrappedRecordHashes` | `true` | network | required for any WRB computation (`BlockRecordManagerImpl.java:1052`) |
| `hedera.recordStream.writeWrappedRecordFileBlockHashesToDisk` | `false` | network | appends `(tsHash, outputRoot)` per block to `wrappedRecordHashesDir`; the jumpstart input |
| `hedera.recordStream.computeHashesFromWrappedRecordBlocks` | `true` | network | enables jumpstart migration when `streamMode != BLOCKS` |
| `hedera.recordStream.sidecarMaxSizeMb` | `256` | network | sidecar roll-over; all sidecar files of the block go into the one `RecordFileItem` |
| `blockStream.jumpstart.blockNum` | `-1` | network | `> 0` turns on WRB hash computation (`votingBlockNumInitialized`, `BlockRecordManagerImpl.java:1157-1163`) and vote initialisation at upgrade |
| `blockStream.jumpstart.previousWrappedRecordBlockHash`, `streamingHasher*` | empty / -1 | network | trusted seed of the chain |
| `blockStream.jumpstart.currentBlockConsensusTimestampHash`, `currentBlockOutputItemsTreeRootHash` | empty | network | optional match check; skipped when either is empty (`WrappedRecordBlockHashMigration.java:~300`, `validateJumpstartBlockHashesMatch`) |
| `blockStream.buffer.maxBlocks` | `150` | network | unacked blocks kept before pruning when back pressure is off |
| `blockStream.buffer.maxInProgressBlocks` | `5` | network | open-block saturation metric |
| `blockStream.buffer.ackedBlocksToRetain` | `10` | network | |
| `blockStream.buffer.isBufferPersistenceEnabled` | `true` | node | snapshot of closed unacked blocks on shutdown |
| `hedera.nowFrozenWriteTimeout` | `60s` | network | handle-thread wait at the freeze round |
| `tss.signingThresholdDivisor` | `2` | network | RSA list completes when signature weight `>` total/2 (`CN:app/hints/impl/RsaContext.java:165, 263`) |
| `tss.useDeterministicHintsSignatures` | `false` | network | false: RSA signatures incorporated at pre-handle; true: at handle (`CN:app/hints/handlers/HintsPartialSignatureHandler.java:101-105, 133-136`) |
| `blockNode.defaultMessageHardLimitBytes` | `131072000` | node | a single item above this cannot be sent (`BlockNodeStreamingConnection.java:734-759`) |
| BN `server.maxMessageSizeBytes` | `131_072_000` | BN | same ceiling on the receiving side |
| BN `roster.bootstrap.rsa.*` | mirror/peer URLs empty | BN | RSA address-book history source |

Conditions that must **all** hold for a record block to be streamed as a WRB: `streamWrappedRecordBlocks=true` at construction; `liveWritePrevWrappedRecordHashes=true`; `jumpstart.blockNum > 0` or `BlockInfo.votingComplete`; (`votingComplete` or block number `>=` `votingCompletionDeadlineBlockNumber`); the block has at least one record; `writerMode != FILE`; `BlockBufferService` started. When any is false nothing is streamed and nothing is logged above INFO/DEBUG (`BlockBufferService.openBlock/addItem/closeBlock` return silently when not started, `:348, 388, 418`).

## 3. Components

- `BlockRecordManagerImpl` (handle thread): owns record block boundaries, the in-memory wrapped chain (`prevWrappedRecordBlockHashes` streaming hasher + `previousWrappedRecordBlockRootHash`), `openWrbWriters`, `recordFileHashFutures`, `noOpenWrbWritersFuture`.
- `WrappedRecordFileBlockHashesCalculator` / `WrappedRecordSidecarUtils`: rebuild the record file and sidecar metadata as protobuf, serialise, hash.
- `@Named("wrb") Supplier<BlockItemWriter>` -> always a fresh `GrpcBlockItemWriter` (`CN:app/blocks/BlockStreamModule.java:122-131`), which writes straight into the single `BlockBufferService`.
- `FileAndGrpcBlockItemWriter`: the preview/native writer. When `streamWrappedRecordBlocks=true` it writes to file only (`:45-74`). Not applied when `writerMode=GRPC` (plain `GrpcBlockItemWriter` is used, `BlockStreamModule.java:107-108`).
- `DualBlockHashSigner` -> `RsaContext.Signing`: per record-file-hash signature collector, keyed in `rsaSignings` (`CN:app/tss/DualBlockHashSigner.java:60-76`).
- `HintsPartialSignatureHandler`: receives other nodes' RSA signatures (`constructionId == 0`).
- `WrappedRecordBlockHashMigration`, `V0750/V0760BlockRecordSchema`, `MigrationRootHashVoteHandler`: jumpstart and vote.
- `V0740BlockStreamSchema`: the cutover overwrite.
- BN: `stream-publisher` is proof-type agnostic (no reference to `RecordFileItem` or `SignedRecordFileProof` in `stream-publisher/src/main`); `BlockVerifier.createVerifiers` picks a verifier per proof oneof (`BN:ver/verifier/BlockVerifier.java:99-135`); `RSAProofVerifier`; `VerificationDataProvider.rsaPublicKeysForBlock` -> `ApplicationStateFacility.getAddressBookForBlock`; `RsaRosterBootstrapPlugin`.

## 4. Threading

| Work | Thread |
|---|---|
| Record block open/close, `updateWrappedBlockHashes`, calculator (serialise whole record file, SHA leaf hash, sidecar re-serialise + gzip-to-null for hashing), `writer.openBlock` + header + record-file item into the buffer | **handle thread**, synchronously at block close (`BlockRecordManagerImpl.java:1035-1103, 842-896`) |
| Real record file write + legacy hash | `StreamFileProducerConcurrent` executor (`finishCurrentBlock`, `:209-229`) |
| `blockHashSigner.sign` + gossip submission of this node's RSA signature | completion thread of the record-file-hash future |
| Incorporation of other nodes' RSA signatures | pre-handle threads (default) or handle thread (`useDeterministicHintsSignatures=true`) |
| Footer + proof + `closeCompleteBlock` | `ForkJoinPool.commonPool` (`thenAcceptAsync`, `BlockRecordManagerImpl.java:919`) |
| RSA signing timeout | `RsaContext.executor`, single scheduled thread |
| Buffer pruning/saturation | `BlockBufferService` single scheduled thread, every `workerInterval` (1 s) |
| Streaming | connection worker thread |
| Freeze wait | handle thread, up to `nowFrozenWriteTimeout` (`CN:app/Hedera.java:1799-1867`) |

Can WRB production block the handle thread? Not on block node state: back pressure is `streamMode == BLOCKS && writerMode == GRPC` only (`BlockStreamingBase.java:79-82`), so in RECORDS/BOTH `ensureNewBlocksPermitted()` (`HandleWorkflow.java:319`) never parks. It does add synchronous CPU and allocation per block close (section 9), and it blocks at the freeze round for up to 60 s if any WRB writer is still open.

## 5. Normal sequence

```mermaid
sequenceDiagram
  participant H as handle thread (BlockRecordManagerImpl)
  participant W as record writer executor
  participant S as RSA signer (rsaSignings)
  participant G as gossip / other CNs pre-handle
  participant B as BlockBufferService
  participant C as streaming worker
  participant BN as block node
  H->>H: closeCurrentRecordFileIfOpen(N)
  H->>H: computeWithItems -> header, RecordFileItem, hashes; advance in-memory chain
  H->>B: openBlock(N), addItem(header), addItem(recordFile)
  H->>W: finishCurrentBlock() (async)
  C->>BN: BlockItems(header, recordFile) as soon as buffered
  W-->>S: recordFileHash -> sign(hash, LIST_OF_PARTIAL_SIGNATURES)
  S->>G: HintsPartialSignature(constructionId=0, hash, RSA sig)
  G-->>S: other nodes' signatures (pre-handle) until weight > total/2
  S-->>B: (common pool) addItem(footer), addItem(proof), closeBlock(N)
  C->>BN: BlockItems(footer, proof), BlockEnd(N)
  BN-->>C: BlockAcknowledgement(N)
```

The worker advances strictly to `N+1` after `BlockEnd(N)` (`BlockNodeStreamingConnection.java:~938-945`), and does not send `BlockEnd` until the block is closed (`maybeAdvanceBlock`). So the stream lags by the RSA collection latency, and a WRB that never closes holds everything behind it.

## 6. Chain seeding: jumpstart and vote

```mermaid
stateDiagram-v2
  [*] --> NotComputing: jumpstart.blockNum <= 0 and !votingComplete
  NotComputing --> Voting: upgrade with jumpstart.blockNum > 0 (V0760 resets votingComplete=false, deadline = lastBlock + 10)
  Voting --> Finalized: a vote value reaches > 1/3 weight before the deadline (MigrationRootHashVoteHandler)
  Voting --> LocalChain: block number >= deadline, votes now ignored
  Finalized --> Voting: any later upgrade while jumpstart.blockNum > 0
  LocalChain --> Voting: any later upgrade while jumpstart.blockNum > 0
```

- Start-up order: `initializeStatesApi` (schemas, including `V0760.cleanupStaleWrappedRecordHashes`, which **deletes** the hashes file when `writeWrappedRecordFileBlockHashesToDisk=false`, `V0760BlockRecordSchema.java:59, 107-117`) runs before `migration.execute` (`CN:app/ServicesMain.java:205-252`). The migration then needs that file (`WrappedRecordBlockHashMigration.resolveRecentHashesPath`). After a successful run the file is truncated (`execute` finally-block).
- Migration validation: hash lengths, hasher count, non-empty file, optional match of block `blockNum`'s `(tsHash, outputRoot)` against the file, consecutive numbering after `blockNum`. Any failure logs and returns with `result == null`; the node carries on.
- Each node with a result submits one `MigrationRootHashVote` (`SystemTransactions.maybeSubmitStartupMigrationRootHashVote`).
- `MigrationRootHashVoteHandler.handle`: ignore after completion or after the deadline (`:79`); finalise when the tally for the incoming value is `> 1/3` of roster weight (`:154`); replay `migrationWrappedHashes` queue on top; write to state; `syncFinalizedMigrationHashes` replaces the live hasher.
- While voting (`queueingEnabled`): WRB hashes are computed and queued in state but the WRB is **not streamed** (`BlockRecordManagerImpl.java:876-879`); those block numbers never enter the buffer.
- After the deadline without completion: streaming resumes from **this node's local values**; nothing is written to state (`votingComplete` false, `:1061-1065`), so the values are node-local and lost at restart.
- Seeding at construction (`BlockRecordManagerImpl.java:333-394`): from state, unless `leafCount == 0 && !votingComplete && migrationResult != null`, in which case from the migration result plus a replay of the queued hashes. A node with no migration result and nothing in state starts from an empty hasher and whatever `BlockInfo.previousWrappedRecordBlockRootHash` holds.

## 7. Buffer behaviour with WRBs

- One `BlockBufferService`, one number space assumed (`ConcurrentMap<Long, BlockState>`, single `highestAckedBlockNumber`, `lastProducedBlockNumber = max`).
- Who writes into it:

| streamMode | writerMode | streamWrb | Preview/native blocks to buffer | WRBs to buffer |
|---|---|---|---|---|
| BOTH | FILE_AND_GRPC | true | no (`FileAndGrpcBlockItemWriter:45-48`) | yes |
| BOTH | GRPC | true | **yes** (plain `GrpcBlockItemWriter`) | **yes** - two number spaces before cutover, same numbers with different content after |
| BOTH | FILE | true | no | no (buffer not started) |
| BOTH | FILE_AND_GRPC | false | yes | no |
| BLOCKS | FILE_AND_GRPC | true | **no** | no (no record blocks) - nothing reaches block nodes |
| BLOCKS | GRPC | true/false | yes | no |
| RECORDS | != FILE | true | no | yes |

- Back pressure never applies to WRBs. When unacked WRBs exceed `maxBlocks` (150, about 5 minutes) or `maxBytes`, the oldest unacked blocks are removed, open ones with a WARN and closed ones at TRACE (`BlockBufferService.java:958-982`). A WRB has no file sink on the CN: the block file directory holds preview blocks, so a pruned WRB exists nowhere on that node.
- Open WRBs: the newest open block is not counted; older open blocks count against `maxInProgressBlocks` (`:1004-1012`). 3 older open WRBs (RSA latency above roughly 6 s) reach the 50% action stage, 5 reach "saturated".
- Snapshot: only closed, unacked blocks are written at shutdown (`persistBufferImpl`, `:869-879`). An open WRB is not.
- RECORDS mode: `Hedera.initializeDagger` shuts the old connection manager down only when `streamMode != RECORDS` (`Hedera.java:1573-1576`), but the manager is constructed and started in every mode because `SystemFileUpdates` injects it and `start()` only checks `writerMode != FILE` (`BlockNodeConnectionManager.java:246-250`). After a reconnect in RECORDS mode the old manager, monitor thread, connection and buffer stay alive next to the new ones.

## 8. Failure paths of a single WRB

| Event | Code | Result |
|---|---|---|
| Writer open / item write throws | `BlockRecordManagerImpl.java:889-893` | WARN, block not in `openWrbWriters`; a partially opened `BlockState` may remain open in the buffer |
| Record file close fails | `StreamFileProducerConcurrent.recordFileHashFuture` -> exceptional | `exceptionally` logs WARN (`:925-936`); writer stays in `openWrbWriters`, `BlockState` stays open |
| `rsaContext` not ready | `DualBlockHashSigner:61-63` -> caught at `:953-962` | same |
| Own signature submission fails | `submissionFuture` exceptional | `allBlocksSigned()` false until a later block's submission succeeds; no retry for this block |
| Fewer than half the weight ever reaches this node | `RsaContext.Signing` | future never completes; the 1-day timer only logs and removes the map entry (`RsaContext.java:201-216`) |
| Platform goes BEHIND | `Hedera.java:807-811` cancels all RSA signings | INFO "Signing cancelled"; writer and `BlockState` are not cleaned up |
| `RosterSignatures` parse failure, or exception writing footer/proof | `:997-1000`, `:985-989` | same |
| Shutdown / FREEZE_COMPLETE | `close()` `:431-438` | each open WRB flushed as `<recordBlockNo>.pnd.gz` + `.pnd.json` with `PendingProof.DEFAULT` in the block file directory; nothing reads these back |

In every "stays open" row: the worker cannot pass the block; in BOTH mode the buffer and manager are rebuilt only by a reconnect or restart; `noOpenWrbWritersFuture` stays incomplete so the next freeze round waits the full 60 s on the handle thread.

`rsaSignings` entries are removed only by the 1-day timer or by BEHIND (`RsaContext.java:213`, `Hedera.java:809`); completion does not remove them. At one record block per 2 s that is up to 43,200 live entries, each holding the collected signatures and a scheduled task.

## 9. Per-block cost on the handle thread

At each record block close with `liveWritePrevWrappedRecordHashes=true` and jumpstart/voting initialised (independent of `streamWrappedRecordBlocks`):
1. `endUserTransaction` keeps every `RecordStreamItem` and sidecar record of the open block in lists (`:767-773`).
2. `List.copyOf` of both lists, then another `ArrayList` copy (`:815-816`, `Calculator:63`).
3. Each sidecar record serialised once for the roll-over decision and again for hashing; the hashing stream wraps a `GZIPOutputStream` over a null sink, so the sidecar bytes are compressed and discarded (`WrappedRecordSidecarUtils.java:36-37, 102-117`).
4. The whole `RecordFileItem` serialised to `Bytes`, then `toByteArray()` copied for the leaf hash (`Calculator:95-101`).
5. Root hash of the all-previous-blocks hasher, block root hash.
6. Header and record-file item appended to the buffer.
With `writeWrappedRecordFileBlockHashesToDisk=true` the same computation runs a second time on the disk writer's executor (`WrappedRecordFileBlockHashesDiskWriter.appendAsync`).

## 10. Freeze and the cutover boundary

At the freeze round (`Hedera.sealConsensusRound` -> `awaitFreezeRoundBlockProofsAndAcks`):
1. BOTH mode: the record block closes when the preview block closes; WRB N (last record block) is opened and its RSA signing starts.
2. Wait on `pendingBlockProofsFuture` and `noOpenWrbWritersFuture`; then, if a streaming connection is active, on `acknowledgedThroughFuture(freezeBlockNumber)` where `freezeBlockNumber = blockStreamManager.blockNo()` - the **preview** block number (`Hedera.java:1810, 1894`). The buffer holds record block numbers. Before cutover these are different number spaces.
3. Timeout 60 s, then the state is returned regardless.
4. FREEZE_COMPLETE: `blockRecordManager.close()` flushes open WRBs to `.pnd.*`; connection manager shutdown persists closed unacked WRBs.

Signatures for WRB N after the freeze round can only arrive through pre-handle of events gossiped while FREEZING (`isGossipAvailableForNodeTransactions(FREEZING) == true`, `Hedera.java:1169-1173`); with `useDeterministicHintsSignatures=true` they are only incorporated at handle, which no longer runs.

Cutover restart (`enableCutover=true`, `!BlockInfo.previewStreamOverwritten`):
- `V0740BlockStreamSchema.restart` sets `BlockStreamInfo.blockNumber = BlockInfo.lastBlockNumber` (= N), seeds the all-previous-roots hasher from `BlockInfo.wrappedIntermediatePreviousBlockRootHashes` / `wrappedIntermediateBlockRootsLeafCount` (**state values, only written while `votingComplete`**), moves `*.blk.gz, *.mf, *.pnd.gz, *.pnd.json` to `<blockDir>-preview-archive` (so a flushed, unproven WRB N is archived, not recovered), sets `previewStreamOverwritten`.
- First native block is N+1. Its parent hash is `BlockInfo.previousWrappedRecordBlockRootHash` when present (`BlockStreamManagerImpl.firstPostCutoverParentHash`, `:~646-660`).
- Buffer snapshot reload: closed unacked WRBs `<= N` come back and are contiguous with native N+1 when the upgrade also sets `streamWrappedRecordBlocks=false` or `writerMode=GRPC`.

```mermaid
sequenceDiagram
  participant CN as CN (pre-upgrade)
  participant BN
  participant CN2 as CN (post-upgrade)
  CN->>BN: WRB N-1 (RSA) / ack
  Note over CN: freeze round closes record block N
  CN->>BN: header N, RecordFileItem N
  Note over CN: wait up to 60 s for RSA list; ack wait keyed on preview number
  alt list completes
    CN->>BN: footer, proof, BlockEnd N
  else times out
    Note over CN: N flushed to .pnd, archived at restart, not in snapshot
  end
  Note over CN2: V0740: BlockStreamInfo.blockNumber = N
  CN2->>BN: snapshot WRBs <= N (if any), then native N+1 (TSS)
```

After cutover in BOTH mode the record stream continues in lockstep with native blocks (same numbers). `BlockRecordManagerImpl` has no `previewStreamOverwritten` check on the WRB path, so with `streamWrappedRecordBlocks=true` it keeps emitting WRBs for N+1, N+2, ... while the native blocks with the same numbers go to file only.

## 11. BN side for WRBs

- Publisher plugin: no WRB awareness; a WRB is 2 item batches (header + record file, footer + proof) and a `BlockEnd`.
- Hashing: `BlockHasher` requires footer hashes to be non-empty and digest sized (`BN:ver/hasher/BlockHasher.java:424-429`); there is no comparison with the stored previous block.
- Proof selection per proof oneof: `signedBlockProof` -> TSS, `signedRecordFileProof` -> RSA, `blockStateProof` -> state proof; not restricted by block number or by what neighbouring blocks used.
- RSA keys: `getAddressBookForBlock(blockNumber)` over a `RangedAddressBookHistory`. `RsaRosterBootstrapPlugin.start` returns immediately when a history was loaded from file (`RsaRosterBootstrapPlugin.java:183-190`); only without a file does it poll a peer BN or the mirror node (subsequent interval 60 s).
- RSA verdict: unknown node id -> skipped; known node id whose signature does not verify -> block rejected at once; otherwise accepted with at least one valid signature.

## 12. Invariants the code relies on

1. The calculator's protobuf bytes equal the V6 writer's file bytes (otherwise no signature verifies at the BN).
2. Record block numbers in the buffer are gap-free. Broken by: voting-window blocks, writer failure, pruning.
3. Every WRB eventually collects more than half the weight of RSA signatures at this node.
4. All nodes hold the same wrapped chain values. True only after a finalised vote.
5. The preview block number and the record block number are interchangeable at freeze. False before cutover.
6. `streamWrappedRecordBlocks` is turned off in the same upgrade that performs the cutover or switches to BLOCKS.
7. Jumpstart properties are removed before the next upgrade (otherwise `V0760` re-opens voting).
8. The BN's RSA address-book history covers the current roster and keys.

## 13. Test coverage of this path (for orientation only)

`WrbStreamingSuite` (CN test-clients) has two cases: one node, simulator, 20 blocks, checks that `RecordFileItem`s arrive and are well-formed; and that none arrive with the flag off. It forces `jumpstart.blockNum=1` to enable emission. No case covers proof verification by a real BN, signature shortfall, BN outage with pruning, restart, freeze, or the cutover boundary with WRBs in flight.
