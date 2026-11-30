# CN ISS / catastrophic-failure path and the diverged-but-honest publisher

Scope: CN HEAD 5c0d5a8c, BN HEAD 232ca055. Static reading only.
Abbreviations (all CN paths under `hedera-node/hedera-app/src/main/java/com/hedera/node/app/` unless prefixed):
`HED` = Hedera.java, `BSM` = blocks/impl/BlockStreamManagerImpl.java, `IDSC` = blocks/failure/IssDetectionStagingCoordinator.java,
`IBR` = blocks/failure/IssBufferBlockReader.java, `IBRes` = blocks/failure/IssBlockResolver.java, `TBSC` = blocks/failure/TriageBlockStagingCoordinator.java,
`BBS` = blocks/impl/streaming/BlockBufferService.java, `BNSC` = blocks/impl/streaming/BlockNodeStreamingConnection.java,
`BNCM` = blocks/impl/streaming/BlockNodeConnectionManager.java, `GW` = blocks/impl/streaming/GrpcBlockItemWriter.java,
`HW` = workflows/handle/HandleWorkflow.java. Platform: `PSDK` = CN:platform-sdk.
BN: `LSPM` = block-node/stream-publisher/.../LiveStreamPublisherManager.java, `PH` = .../PublisherHandler.java.

## 1. Why "self-ISS node keeps streaming" (cn-block-production-8) was refuted

The halt flags do not gate the status transition.

- `state.haltOnAnyIss=false`, `state.automatedSelfIssRecovery=false`, `state.haltOnCatastrophicIss=false`
  (PSDK:consensus-state/.../StateConfig.java:72-74). They are only read by `DefaultIssHandler`
  (PSDK:consensus-iss-detection/.../internal/DefaultIssHandler.java:60,100-104,174), where `halted` is a private
  flag that only suppresses later scratchpad writes, and `automatedSelfIssRecovery` calls `fatalError(..., SystemExitCode.ISS)`.
- Independently, `DefaultPlatformMonitor.issNotification` submits `CatastrophicFailureAction` for
  `IssType.SELF_ISS` **and** `CATASTROPHIC_ISS`, unconditionally
  (PSDK:consensus-status-monitor/.../internal/DefaultPlatformMonitor.java:31,122-127). `OTHER_ISS` does nothing.
- Wiring: `issNotification -> statusMonitor.issNotificationInputWire` then `-> AppNotifier.sendIssNotification`
  (PSDK:swirlds-platform-core/.../ConsensusLayerWiring.java:236-237). Status output is soldered to
  `executionLayer::newPlatformStatus` as an inline lambda (ConsensusLayerWiring.java:267), i.e. `Hedera.newPlatformStatus`
  runs **on the status monitor's sequential scheduler thread** (`status.monitor.statusMonitor = SEQUENTIAL CAPACITY(500)`,
  StatusMonitorWiringConfig.java:15-16), before the gossip/state/notifier solders at 268-271.

So a self-ISS node always reaches `CATASTROPHIC_FAILURE`, and `HED:776-801` then stops its block stream and tears down its
BN connections. What remains true is the window between the diverging round and that status change.

### 1.1 Detection lag (how long the diverged node keeps producing)

- ISS detector inputs: hashed states (`ConsensusLayerWiring.java:201`) and **post-handle** state-signature system
  transactions (`handleSignaturesOutputWire`, ConsensusLayerWiring.java:183-186). Signatures only arrive when the
  handle thread finishes rounds.
- Decision rule: consensus hash for round R exists once one partition has `MAJORITY` (> 1/2) of weight
  (ConsensusHashFinder.java:144); `SELF_ISS` when self hash differs (RoundHashValidator.java:162, DefaultIssDetector.java:445-446);
  catastrophic when no partition can reach majority (ConsensusHashFinder.java:151-155).
- Lag = hash round R + sign + gossip signature transactions + consensus on them + handle of that round on the diverged
  node. Roughly one consensus latency (seconds). With `blockStream.blockPeriod=2s`, `roundsPerBlock=1`
  (hedera-config BlockStreamConfig.java:51-54) that is about 2 to 4 blocks opened after the diverging block B.
  (Inference from the wiring; not measured.)

### 1.2 What the diverged node streams in that window

- gRPC writer puts every item in the buffer as it is produced (`GW:88-109`); the block is only `closeBlock`ed after the
  proof (`GW:115-118`). A hinTS signature needs `> totalWeight / tss.signingThresholdDivisor` (default divisor 2,
  hedera-config TssConfig.java:56-57; hints/impl/HintsContext.java:442-443); the RSA/WRB list needs the same threshold
  (hints/impl/RsaContext.java:163-165, 263). A diverged minority never gets either, so its blocks stay open
  (`SIGNING_ATTEMPT_TIMEOUT = 1 day`, HintsContext.java:53, RsaContext.java:50).
- The connection worker streams header + items of the open block and then waits; it advances only by
  (a) `SkipBlock(current)` -> current+1 (`BNSC:383-395`), or
  (b) **any** `BlockAcknowledgement(n)` with `n > streamingBlockNumber` -> jump to n+1 (`BNSC:302-319`). The ack's
  `block_root_hash` is ignored. Because the BN fans every ack out to every handler (LSPM:628-632), a diverged CN is
  re-synchronised to the tip by acks for the honest fork and re-enters the header race for each new block.
- Provability: honest diverged CN -> never (TSS or RSA). The BN-side "single RSA signature accepted" weakness
  (bn-messaging-verify-persist-ack-3) matters only for a node that deliberately emits a one-signature proof; the honest CN
  code never builds one below threshold.
- Result per BN: while live, the diverged CN can win the first-header CAS (LSPM:1220-1228) for a block and then never
  complete it. See section 5.

### 1.3 Buffer side effects on the diverged node

- Foreign acks raise `highestAckedBlockNumber` (`BBS:614-643`). `pruneBuffer` treats `blockNumber <= highestAcked` as
  acked **without checking `isClosed()`** (`BBS:935-957`), so the node's own open divergent blocks are dropped once they
  are older than `highestAcked - ackedBlocksToRetain + 1` (`ackedBlocksToRetain=10`, BlockBufferConfig.java:60), about 20 s.
- In-progress saturation: open, non-newest blocks count against `maxInProgressBlocks=5` (`BBS:1004-1026`,
  BlockBufferConfig.java:61). Back pressure exists only for `streamMode=BLOCKS && writerMode=GRPC`
  (BlockStreamingBase.java:79-82); defaults are `BLOCKS` / `FILE_AND_GRPC` (BlockStreamConfig.java:42-46).
  In BLOCKS+GRPC the handle thread parks in `ensureNewBlocksPermitted` at the top of `handleRound` (`HW:319`,
  `BBS:722-746`) about 5 block periods (10 to 11 s) after the first unprovable block. A parked handle thread produces
  no more state-signature transactions for the ISS detector (1.1).

## 2. CATASTROPHIC_FAILURE sequence (HED:776-801)

```mermaid
sequenceDiagram
    participant ISS as IssDetector (seq. scheduler)
    participant SM as Status monitor thread
    participant NE as Notification engine (async)
    participant H as Handle thread
    participant BSM as BlockStreamManagerImpl
    participant ST as IssDetectionStagingCoordinator
    participant CM as BlockNodeConnectionManager / BBS
    ISS->>SM: IssNotification(SELF_ISS, R)
    ISS->>NE: AppNotifier.sendIssNotification (AsyncFatalIssListener, ASYNC ORDERED)
    NE->>ST: captureAndStage(R): firstIss CAS, virtual thread capture (IDSC:143-163)
    SM->>SM: CatastrophicFailureAction -> CATASTROPHIC_FAILURE
    SM->>SM: Hedera.newPlatformStatus (inline)
    Note over SM: shutdownGrpcServer(); clprRuntime().stop() (HED:778-779, unguarded)
    SM->>BSM: notifyFatalEvent() -> fatalShutdownRequested=true (BSM:1996-2002)
    SM->>BSM: awaitFatalShutdown(10 s) (HED:786, BSM:2005-2032)
    alt round in progress
        H->>BSM: endRound finally / next startRound -> flushOpenAndPendingBlocksForTriage (BSM:940-942, 676-680)
        BSM-->>SM: fatalShutdownFuture complete (or 10 s timeout -> pending-only flush, BSM:2021-2029)
    else no round in progress (incl. handle thread parked in back pressure)
        SM->>BSM: flushOpenAndPendingBlocksForTriage on the status thread (BSM:2011-2013)
    end
    SM->>ST: stageDetectedIssOnFailure() (HED:794, IDSC:190-225)
    SM->>CM: blockNodeConnectionManager().shutdown() (HED:796-799)
    Note over CM: BBS.shutdown: persist closed+unacked snapshot, clear buffer, release back pressure (BBS:222-252)
    SM->>ST: triage staging (HED:803-805, TBSC:69-105)
```

Details:

- `SHUTDOWN_TIMEOUT = 10 s` (`HED:242`).
- After `fatalShutdownRequested`: `startRound` opens nothing (`BSM:676-680`), `writeItem` drops (`BSM:1222-1224, 1234`),
  `willCloseBlock=false` (`BSM:918-920`), `endRound` flushes and returns false (`BSM:954-957`), `prngSeed` returns null
  (`BSM:1397-1399`). The process keeps running and keeps handling rounds with no block output.
- Flush (`BSM:2038-2079`): `worker.sync()`, then under `synchronized(this)` drain `pendingBlocks` to
  `<n>.pnd.gz` + `<n>.pnd.json` ("recoverable" pending block, `BSM:2098-2112`, `GW:121-154`), then the open block to
  `<n>.open.gz` (`GW:162-196`). In GRPC mode both are rebuilt from `BlockState` in the buffer, which is why the flush and
  the ISS staging must precede `BBS.shutdown()` (`BBS:236` clears the buffer).
- `roundInProgress` / `fatalShutdownRequested` are both volatile and written-then-read in opposite order on the two
  threads (`BSM:673-676` vs `2001, 2011`), so at least one side sees the other; the flush body is one-shot under
  `fatalShutdownLock` (`BSM:2039-2042`). `writer` / `worker` are plain fields read by the status thread in the
  no-round case (`BSM:2048, 2062`).
- Back pressure is evaluated before `startRound` (`HW:319-322`), so a handle thread parked there has
  `roundInProgress=false` and the status thread flushes directly, no 10 s wait.
- `BNCM.shutdown()` (`BNCM:214-240`): `blockingIoExecutor.shutdownNow()`, config service shutdown, `BBS.shutdown()`,
  `node.onTerminate(SHUTDOWN)` per node. No status other than a process restart starts it again from this path.

### 2.1 Ordering and blocking properties

| Step | Thread | Bound | Guard |
|---|---|---|---|
| `grpcServerManager().stop()`, `clprRuntime().stop()` | status monitor | none | none; a throw skips every later step |
| `notifyFatalEvent` | status monitor | O(1) | n/a |
| `awaitFatalShutdown` | status monitor | 10 s wait, then file I/O (gzip of each pending block and the open block) | per-block try/catch; `markPendingBlockProofComplete` outside it (`BSM:2110`) |
| `stageDetectedIssOnFailure` | status monitor | no timeout; takes `stageLock` shared with the detection virtual thread (`IDSC:269`); FILE modes: one `resolve` = directory listing + gunzip/parse from newest inward (`IBRes:109-157`, up to `maxReadBytesSize=500 MB` per file); GRPC: buffer scan + gzip write (`IBR:67-149`) | `catch Throwable` (`IDSC:222`) |
| `blockNodeConnectionManager().shutdown()` | status monitor | see connection-manager map | none |
| triage staging | status monitor | file copies | `catch Throwable` (`TBSC:103`) |

Until the shutdown step runs, the BN still sees a live publisher that may own a block slot. The gossip, state and
notifier modules receive the CATASTROPHIC_FAILURE status only after `newPlatformStatus` returns.

## 3. blocks/failure package

Config `failureBlockStaging.*` (hedera-config FailureBlockStagingConfig.java:54-69): `issBlockStagingEnabled=false`,
`triageStagingEnabled=false`, `issBlockDir=/opt/hgcapp/issBlocks`, `precedingBlocks=0`, `captureTimeout=30s`.
Everything in the package is a no-op at defaults; it only writes local files for an external uploader.

| Class | Role |
|---|---|
| `FatalIssListenerImpl` (state/listeners) | `AsyncFatalIssListener`; logs and calls `captureAndStage(round)` for SELF_ISS / CATASTROPHIC_ISS (DefaultAppNotifier.java:58-65) |
| `IssDetectionStagingCoordinator` | records the first ISS (`firstIss` CAS, `IDSC:153-156`), runs detection-time capture on a virtual thread, and a one-shot capture at CATASTROPHIC_FAILURE; de-dup via `stagedRounds` + `stageLock` |
| `IssBlockResolver` | FILE / FILE_AND_GRPC: finds the block containing a round among `.blk.gz` (only with `.mf`), `.pnd.gz`, `.open.gz`; caches first/last round and unreadable numbers |
| `IssBufferBlockReader` | GRPC: finds the block in `BlockBufferService` and writes `<n>.iss.gz` |
| `TriageBlockStagingCoordinator` | copies the files produced by the fatal flush |
| `StagingFiles` | temp + `ATOMIC_MOVE` copies and `.mf` markers |

Detection path: FILE modes poll `resolve` every 250 ms up to `captureTimeout` outside the lock (`IDSC:334-352`); GRPC
reads the buffer once (`IDSC:254-258`). Failure path resolves once.

### 3.1 IssBufferBlockReader thread-safety

Reads only concurrent structures: `earliestBlockNumber` / `lastProducedBlockNumber` atomics (`BBS:687-706`),
`blockBuffer` `ConcurrentHashMap` (`BBS:72, 442`), `BlockState.bufferedItems` `ConcurrentHashMap` and `itemIndex`
(`BlockState.java:49, 160-161, 313-342`). `itemCount()` can run ahead of the `put` (increment at 160, put at 161); a
null item is skipped (`IBR:162, 181`). No lock is taken on the live stream, nothing can deadlock, and I/O errors are
caught. Semantics, not safety, are the weak point:

- The block is a best-effort snapshot. If the ISS round sits in a block that is still receiving items, a partial block
  is written and the round is marked staged (`IDSC:274-277`), so the failure path will not retry.
- The premise in the Javadoc (`IBR:28-33`, FailureBlockStagingConfig.java:20-24, `IDSC:252-253`) that a BN never
  acknowledges the ISS block is false with more than one publisher per BN (1.3): the block and its
  `precedingBlocks` context can be pruned about 10 blocks after a foreign ack. Outside BLOCKS+GRPC unacked blocks are
  also pruned at `maxBlocks=150` (`BBS:958-982`).
- `BBS.shutdown()` racing a detection-path capture just yields nulls and an empty result.

## 4. Diverged fork artefacts left on the CN

| Artefact | Written by | Read back by | Validated against state? |
|---|---|---|---|
| buffer snapshot (`blockBuffer.bufferDirectory`, default `/opt/hgcapp/blockStreams/buffer`): closed blocks above the ack watermark | `BBS.shutdown` -> `persistBufferImpl` (`BBS:857-886`) at FREEZE_COMPLETE, CATASTROPHIC_FAILURE, component rebuild | `BBS.start` -> `loadBufferFromDisk` (`BBS:751-810`), newest directory wins | no: keyed by block number only; persisted ack flag restores the watermark (`BBS:788-790`) |
| `.pnd.gz` + `.pnd.json` | fatal flush | `recoverPendingBlocks` when `hintsEnabled` and the state has a last-frozen time (`BSM:725-733, 764-786`); only number contiguity with the first block opened (`FileBlockItemWriter.java:255-265`) | no hash check against `lastBlockHash` |
| `.open.gz` | fatal flush | nothing | n/a |

`BBS.openBlock(n)` returns without replacing when a **closed** block n already exists (`BBS:357-361`); `addItem` and
`closeBlock` then silently no-op for n (`BBS:393-396, 422-425`). This is what makes replay after a normal restart
idempotent, and it is also why a snapshot from a different fork wins over freshly produced blocks with the same numbers.

## 5. BN behaviour with a publisher that never completes its block

Defaults: `producer.MaxFutureBlocksBeforeStalled=3`, `duplicateBlockSkipWindow=5`, `staleResendPruneBuffer=100`
(BN PublisherConfig.java:47-60). CN: `maxEndOfStreamsAllowed=5` per `endOfStreamTimeFrame=30s`,
`highLatencyThreshold=30s`, `wantedBlockExpirationMillis=2000` (hedera-config BlockNodeConnectionConfig.java:58-59,65,80).

```mermaid
sequenceDiagram
    participant D as Diverged CN
    participant H as Healthy CNs
    participant M as BN manager
    participant F as Forwarder / verification
    D->>M: header N (first) -> CAS N->N+1 -> ACCEPT (LSPM:1125-1126, 1220-1223)
    H->>M: header N -> SKIP (LSPM:1123-1124)
    M-->>H: SkipBlock(N)
    D->>M: items of N, no proof, no BlockEnd
    F->>F: forwards D's items of N (lowest queue), then waits
    H->>M: N+1 .. N+3 complete (queued, not forwarded)
    H->>M: BlockEnd(N+4) -> checkForStalledHandlers: N+4 > N+3 (LSPM:848-854)
    M-->>D: EndOfStream(TIMEOUT)
    M-->>H: ResendBlock(N) as the reply to that BlockEnd (LSPM:345-347)
    H->>M: header N (claims resend), items, proof, BlockEnd
    F->>F: N verified, persisted, then N+1..N+4
    M-->>H: acks N .. N+4 in a burst
```

- Release conditions for block N: owner's connection ends (`blockIsEnding`, LSPM:354-370), a later block M > N+3
  completes, or N is persisted from another source. There is no timer.
- Delay for N and everything queued behind it: about 4 block periods plus the proof latency of N+4 plus one resend,
  i.e. roughly 10 to 12 s at a 2 s block period, against roughly 2 to 3 s normally. If the diverged CN reaches
  CATASTROPHIC_FAILURE first, the slot is released at detection lag + flush + staging + shutdown.
- No per-publisher memory: handlers are keyed by a per-connection id; there is no peer identity, failure count or
  de-prioritisation in LSPM. The flow-control penalty (LSPM:1394-1484) is about message rate only.
- CN side: `TIMEOUT`, `BAD_BLOCK_PROOF`, `DUPLICATE_BLOCK`, `INVALID_REQUEST` are "transient", no cool-down
  (`BNSC:365-370`); only more than 5 EndOfStreams in 30 s closes with `TOO_MANY_END_STREAM_RESPONSES` (`BNSC:346-362`).
  A reconnecting CN starts at the BN's `nextExpectedBlock` if the status is fresher than 2 s
  (BlockNode.java:546-574, `BNCM:1204-1211`), otherwise at its latest produced block (`BNSC:1175-1183`); both are the tip.
- A proof that fails (not reachable by an honest diverged CN): `BAD_BLOCK_PROOF` -> resend scheduled,
  `EndOfStream(BAD_BLOCK_PROOF)` to the sender on its next request, resend delivered on the next `BlockEnd` from any
  handler (bn-publisher-manager map section 9). Delay about one block period plus the resend.
- The forwarder has already pushed the diverged CN's items for N into the block-item ring before the stall
  (existing finding on unverified items reaching live subscribers applies).

## 6. Network restart from an earlier state (block numbers reused)

Let N0 = last block in the restart state, Nold = last block the BN persisted from the abandoned fork.

BN (`getActionForHeader`, LSPM:1099-1130) decides on the **number only**:

| Header n from the new fork | BN action |
|---|---|
| n <= Nold, Nold - n <= 5 | `SkipBlock(n)` + `BlockAcknowledgement(Nold)` |
| n <= Nold, further back | `EndOfStream(DUPLICATE_BLOCK, block_number = Nold)` |
| n == Nold + 1 | ACCEPT; verification hashes the footer's `previousBlockRootHash` as an input (BN block-verification/.../hasher/BlockHasher.java:421-446) but never compares it with stored block Nold |

There is no content or root-hash comparison for a duplicate number, and no publisher-plugin, verification or
persistence code path that replaces or truncates stored blocks on request. The optional state-management plugin
detects a `startOfBlockStateRootHash` mismatch and sets `applyHalted`
(BN state-management-hashgraph/.../StateManagementPlugin.java:781-818) but that only stops its own state view.
Operator docs describe a full reset only (BN docs/block-node/operations/resetting-and-upgrading-the-block-node.md);
the DR playbook index was removed in e9a21395 and listed no rollback scenario.

CN:

- `serverStatus.nextExpectedBlock = Nold+1 > latestProduced` -> every BN is an "ahead" candidate
  (`BNCM:423-436`); the connection is created with `streamingBlockNumber = Nold+1` and idles until that block exists
  (`BNSC:1197-1217`). Blocks N0+1..Nold are never offered.
- BLOCKS+GRPC: those blocks are unacked; at `maxBlocks=150` (5 min at 2 s) back pressure parks the handle thread
  (`BBS:1014-1026`), on every CN at the same time, before Nold+1 can be produced if Nold - N0 >= 150.
  `state.saveStatePeriod=900s` is 450 blocks.
- If instead a header <= Nold is sent (status older than 2 s -> start at latest produced), the BN's
  ack / EndOfStream number Nold is applied as a cumulative ack (`BNSC:278-320, 341`): the CN marks its new blocks
  N0+1..Nold acknowledged and prunes them.
- FILE_AND_GRPC (default): no back pressure; unacked blocks are pruned at 150; the file leg has the new fork.
- Any buffer snapshot with numbers > N0 additionally overrides new blocks of the same number on the gRPC leg (section 4).

## 7. Invariants relied on, and where they do not hold

1. "A BN never acknowledges a diverged block" (IBR, FailureBlockStagingConfig): acks are by number and fanned out to all publishers.
2. "An ack for n means my block n is stored" (BNSC:278-320): false for a diverged node and after a rollback.
3. "A closed buffered block with number n is the block I am about to produce" (BBS:357-361): true only on the same fork.
4. "A contiguous `.pnd.json` belongs to my chain" (FileBlockItemWriter.java:255-265): number-only.
5. "ISS detection always fires" (cn-block-production-8 refutation): needs the handle thread to keep completing rounds.
6. "The winner of the header race will finish or disconnect" (LSPM): only bounded by other publishers' progress.

## 8. Tests

`suites/misc/IssHandlingTest.java` (tag ISS) has no block-node involvement; nothing under
`suites/blocknode` mentions ISS, CATASTROPHIC_FAILURE or divergence; no BN suite or publisher unit test mentions
fork/divergence/rollback (grep over BN tools-and-tests/suites and stream-publisher tests).
