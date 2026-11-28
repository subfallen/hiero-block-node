# Block proof liveness and latency as a protocol dependency (CN hinTS/history signing -> BN verification)

Scope: everything between "CN closes block N" and "BN can verify block N", across roster / hinTS key rotations.
Read at CN HEAD 5c0d5a8c and BN HEAD 232ca055. Citations are `CN:` / `BN:` + repo-relative path + line.
Short path aliases used below:

- `CN:app/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/`
- `CN:cfg/` = `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`
- `BN:ver/` = `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/`

Things I could not read (black boxes): the native TSS library (`TSS.verifyTSS`, `HintsLibraryBridge`,
`WRAPSLibraryBridge`), so the threshold the BN-side library enforces, WRAPS verify cost and signature byte sizes are
not confirmed. CN-side verifiers of the same aggregate use a fixed 1/3 threshold
(`CN:app/history/impl/HintsKeyWitnessVerifier.java:39,129`).

---

## 1. Why this is part of the CN<->BN protocol

A block is only *closed* in the CN buffer when its `BlockProof` item has been written
(`finishProofWithSignature` -> `writer.closeCompleteBlock()`, `CN:app/blocks/impl/BlockStreamManagerImpl.java:1521-1524`).
Until then:

- the streaming worker cannot finish block N on the wire and cannot move to N+1 (already reported elsewhere);
- the BN cannot verify, persist or acknowledge N;
- the CN buffer counts N as "in progress"; `blockBuffer.maxInProgressBlocks` (default 5,
  `CN:cfg/BlockBufferConfig.java:61`) of them saturate the buffer
  (`CN:app/blocks/impl/streaming/BlockBufferService.java:1004-1012,1025-1026`,
  `BlockBufferSaturationInfo.java:38-40`) and, in `streamMode=BLOCKS` + `writerMode=GRPC`, park the handle thread in
  `ensureNewBlocksPermitted()` with no timeout (`BlockBufferService.java:722-746`, called at
  `CN:app/workflows/handle/HandleWorkflow.java:319`).

So the liveness of hinTS signing is the liveness of the publish protocol, and in GRPC writer mode it is the liveness of
consensus handling.

## 2. Components

| Component | Responsibility | Where |
|---|---|---|
| `BlockStreamManagerImpl` | Closes a block when the signer is ready and the period elapsed; queues a `PendingBlock`; asks for a signature; writes direct or indirect proofs in block order | `CN:app/blocks/impl/BlockStreamManagerImpl.java:1598-1617` (close rule), `:1061-1071` (pending), `:1079-1182` (sign + callbacks), `:1436-1569` (proof) |
| `TssBlockHashSigner` | Readiness gate and composition of `Attempt` = (verification key, chain-of-trust proof, signature future, submission future, construction id) | `CN:app/tss/TssBlockHashSigner.java:107-117,140-182` |
| `HintsServiceImpl.sign` | One signing attempt per (block hash, active construction id); submits this node's partial signature | `CN:app/hints/impl/HintsServiceImpl.java:197-221` |
| `HintsContext` / `HintsContext.Signing` | Active (+ previous, during a 3-block mixed mode) construction snapshot; per-attempt aggregation state | `CN:app/hints/impl/HintsContext.java:162-227` (install), `:266-279,343-359` (mixed mode), `:437-459` (threshold), `:553-759` (attempt) |
| `HintsPartialSignatureHandler` | pre-handle: validate BLS partial signature and incorporate; handle: retry if still needed | `CN:app/hints/handlers/HintsPartialSignatureHandler.java:93-124,127-152,168-213` |
| `HintsSubmissions` / `ConsensusSubmissions` / `AppContext.Gossip.submitFuture` | Build + submit node transaction, only if gossip is available; retry envelope | `CN:app/hints/impl/HintsSubmissions.java:143-163`, `CN:app/tss/ConsensusSubmissions.java:59-84`, `CN:hedera-node/hedera-app-spi/src/main/java/com/hedera/node/app/spi/AppContext.java:90-152` |
| `HintsKeyAccessorImpl` / `SequentialContentManager` | Node-local BLS private key, `data/keys/tss/hints/<seq>/bls.bin`; get-or-CREATE | `CN:app/hints/impl/HintsKeyAccessorImpl.java:45-53`, `CN:app/tss/SequentialContentManager.java:74-79,141-159` |
| `HintsControllerImpl` | Builds the next hinTS scheme (key collection, preprocessing vote) | `CN:app/hints/impl/HintsControllerImpl.java:214-259,571-584,707-730` |
| `HistoryServiceImpl` | Holds the latest `HistoryProof`; supplies the WRAPS chain-of-trust proof for the active verification key | `CN:app/history/impl/HistoryServiceImpl.java:408-442` |
| `TssHandoffCoordinator` | Promotes next hinTS + history constructions together (or not at all) | `CN:app/tss/TssHandoffCoordinator.java:52-87,250-274,292-353` |
| `HandleWorkflow.reconcileTssState` | Per round: activate signing from state, drive hinTS + history controllers | `CN:app/workflows/handle/HandleWorkflow.java:1490-1601`, callbacks `:1225-1314` |
| `BlockStateProofGenerator` | Indirect proof for block M from a later signed block N | `CN:app/blocks/impl/BlockStateProofGenerator.java:76-181` |
| BN `BlockVerifier` / `TSSVerifier` / `StateProofVerifier` | One verifier per proof; TSS verify = `TSS.verifyTSS(ledgerId, signature, hash)` | `BN:ver/verifier/BlockVerifier.java:98-136`, `TSSVerifier.java:70-108`, `StateProofVerifier.java:110-165,253-273` |
| BN `VerificationDataProvider` | Holds exactly one `TssData` (ledger id, informational roster, validFromBlock) | `BN:ver/VerificationDataProvider.java:59-61,136-163` |
| BN `ApplicationStateFacilityPlugin` | Persists/dispatches TssData; installs only strictly later `validFromBlock` | `BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:279-300,326-332` |
| BN `RosterBootstrapTssPlugin` | Polls peer BNs' `serverStatusDetail` for TssData | `BN:block-node/roster-bootstrap-tss/src/main/java/org/hiero/block/node/roster/bootstrap/tss/RosterBootstrapTssPlugin.java:149-175` |
| BN `LiveStreamPublisherManager.resolveFailureAction` | Maps verification failure type to stream scope | `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:535-561` |

## 3. Config knobs and constants (actual defaults)

CN `tss.*` (`CN:cfg/TssConfig.java:21-81`):

| Knob | Default | Effect here |
|---|---|---|
| `hintsEnabled` | true | hinTS signing used when streamMode != RECORDS (`TssBlockHashSigner.java:81`) |
| `historyEnabled` | true | signature carries WRAPS chain-of-trust proof; threshold denominator is the full roster weight |
| `forceMockSignatures` | false | if true, "signature" = hash of block hash, always ready (`TssBlockHashSigner.java:150-159`) |
| `useDeterministicHintsSignatures` | false | false: aggregate at PRE-HANDLE; true: aggregate only at HANDLE (`HintsPartialSignatureHandler.java:118-120,145`) |
| `signingThresholdDivisor` | 2 (validated to 2 or 3 with real history, `:83-95`) | threshold = floor(totalWeight / divisor); need strictly more (`HintsContext.java:442-443,737`) |
| `validateBlockSignatures` | false | aggregate is NOT self-verified before use (`HintsContext.java:741-748`) |
| `bootstrapHintsKeyGracePeriod` / `transitionHintsKeyGracePeriod` | 60s / 300s | after it, a scheme may complete with only > 2/3 of target weight (`HintsControllerImpl.java:579-583`) |
| `tssKeysPath` | `data/keys/tss` (node-local) | BLS key under `hints/<seq>/bls.bin` |
| `wrapsVoteJitterPerRank` | 30s | staggered WRAPS proving |
| `needsFreshGenesisWrapsProof` | false | re-anchors ledger id; refused once proofs carry chain of trust (`CN:app/history/impl/ProofControllers.java:310-320`) |

Hard-coded: `SIGNING_ATTEMPT_TIMEOUT = 1 day` (`HintsContext.java:53`), `MIXED_MODE_BLOCKS = 3` (`:58`),
partial-signature validation cache `expireAfterAccess(max(1, 2*blockPeriod))` (`HintsPartialSignatureHandler.java:81-84`).

CN block stream / buffer: `blockStream.streamMode=BLOCKS`, `writerMode=FILE_AND_GRPC`, `blockPeriod=2s`,
`roundsPerBlock=1` (`CN:cfg/BlockStreamConfig.java:42-54`); `blockBuffer.maxInProgressBlocks=5`,
`actionStageThreshold=50`, `recoveryThreshold=85`, `maxBlocks=150`, `workerInterval=1s`
(`CN:cfg/BlockBufferConfig.java:52-63`). Submission retry envelope: `networkAdmin.timesToTrySubmission=50`,
`retryDelay=5s`, `distinctTxnIdsToTry=10` (`CN:cfg/NetworkAdminConfig.java:63-70`).
Platform: `observingStatusDelay=10s`, `activeStatusDelay=10s`
(`CN:platform-sdk/consensus-status-monitor/src/main/java/org/hiero/consensus/status/monitor/config/PlatformStatusConfig.java:23-24`).

BN: `roster.bootstrap.tss.blockNodeSourcesPath=""` (no peers), `queryPeerInterval=60000 ms`
(`BN:.../RosterBootstrapTssConfig.java`); TSS bootstrap file
`/opt/hiero/block-node/application-state/tss-bootstrap-roster.json`
(`BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateConfig.java:45`).

## 4. Happy path: block N from close to BN verification

```mermaid
sequenceDiagram
    participant H as CN handle thread
    participant FJ as ForkJoinPool.commonPool
    participant G as gossip / event creation
    participant P as peers' PRE-HANDLE threads
    participant W as CN streaming worker
    participant BN as Block node
    H->>H: endRound: shouldCloseBlock (signer ready AND consensus time >= blockPeriod)
    H->>H: footer written, addPendingBlock(N), lastBlockHash = root(N)
    H->>H: hintsService.sign(root N): signings.computeIfAbsent((root, activeConstructionId))
    H->>FJ: submitPartialSignature (runAsync on common pool)
    FJ->>G: BLS-sign with local key, priority node transaction (bypasses ingest throttle and health gate)
    G-->>P: self event carrying HintsPartialSignature gossiped (pre-consensus)
    P->>P: preHandle: verifyBls, Signing.incorporateValid
    Note over P: when weight of valid partials > floor(total/2): aggregateSignatures, future.complete
    P->>FJ: thenAcceptAsync(finishProofWithSignature)
    FJ->>FJ: synchronized: direct proof for N, indirect proofs for older pending blocks, closeCompleteBlock
    W->>BN: remaining items + BlockProof + EndOfBlock
    BN->>BN: hash block, TSS.verifyTSS(ledgerId, vk||sig||WRAPS, root) under global fair lock
    BN-->>W: BlockAcknowledgement after persistence
```

Key facts:

- The signature the BN sees is `verificationKey || aggregateSignature || wrapsProof` when history is enabled
  (`BlockStreamManagerImpl.java:1456-1468`). It is self-describing: the BN supplies only the ledger id
  (`BN:ver/verifier/TSSVerifier.java:96-97`).
- Aggregation happens on whichever thread crosses the threshold: a platform pre-handle thread (default) or the handle
  thread (retry path / deterministic mode) (`HintsContext.java:717-758`).
- Proof completion runs on `ForkJoinPool.commonPool()` (`thenAcceptAsync` with no executor,
  `BlockStreamManagerImpl.java:1082`). The same pool runs partial-signature signing/submission
  (`CN:app/ServicesMain.java:363`), hinTS key validation / preprocessing (`HintsControllerImpl.java:358,673,710,746`)
  and WRAPS proving (`CN:app/history/impl/WrapsHistoryProver.java:1058,1163`). The submission retry loop *sleeps*
  `retryDelay` (5 s) on that pool thread (`AppContext.java:139-147`).
- Each node aggregates the first signer set that crosses its own threshold, and may prove a block directly or
  indirectly. Proof bytes for the same block therefore differ between CNs (same root hash, different proof).
- The partial signatures are full consensus transactions: after pre-handle they still reach consensus, are dispatched
  on the handle thread and are written into the block stream as transaction + result items
  (`HandleWorkflow.java:712-725`); they are exempt from the block execution budget (`:929-939`).

### Q1. Who must be online, how many round trips, how long

Requirements for the proof of block N at node X (default config):

1. Signer set S with `sum(weight) > floor(totalWeight / 2)` where
   - `totalWeight` = full target roster weight frozen at preprocessing (`HintsControllerImpl.java:248-251`,
     `HintsContext.java:470,484`), and
   - only *scheme members* count (`nodeWeights = generationWeights.schemeWeights()`, `HintsContext.java:483`;
     non-members are rejected at `:380-383,665,723-726`).
2. Every member of S has itself handled the round that closes N (a node signs only blocks it closes,
   `BlockStreamManagerImpl.java:1079`), with platform status ACTIVE, CHECKING or FREEZING at that moment
   (`CN:app/Hedera.java:1169-1181`); otherwise the submission is silently skipped and never retried
   (`ConsensusSubmissions.java:62-66`).
3. Each member's partial signature verifies under the hinTS key it published for the scheme (needs its original
   `bls.bin`).
4. The event carrying it reaches X and is pre-handled while X still accepts the construction.

Round trips: **0 consensus round trips, 1 gossip hop** per signer in the default mode. With
`useDeterministicHintsSignatures=true` add one full consensus latency (event -> consensus -> handle) because
incorporation happens only in `handle` (`HintsPartialSignatureHandler.java:133-135,145`).

Latency, in block periods (blockPeriod 2 s):

| Case | Proof latency after X closes N | Pending depth at X |
|---|---|---|
| Typical, default mode | handle skew to the median-weight signer + event creation + 1 WAN gossip hop + BLS verify; well under 1 period | 1 |
| X is ahead of the weight-median node by d seconds | about d | ceil(d/2) |
| X is behind (catch-up, replay): peers' partials were pre-handled before X closed N; `sign()` finds a completed attempt (`HintsServiceImpl.java:205-210`) | about 0 | 0-1 |
| Deterministic mode | + consensus latency, so >= 1-2 periods | 2-3 |
| Lagging node after a construction handoff: partials for the new construction fail `crsForConstruction` at pre-handle (`:112-115`) and are retried at handle (`:145-151`) | + consensus latency until the node has handled the handoff | 2-3 |
| Signer weight <= 1/2 (see section 6) | unbounded: until a later block is signed | grows by 1 per period |

Mapping onto limits: the in-progress count excludes the newest open block
(`BlockBufferService.java:1005-1008`), so 5 closed-but-unproven blocks = about 10 s without a signature saturate the
buffer; "action stage" (50%) is reached at 3 (about 6 s). Connection switching ignores the in-progress facet
(`CN:app/blocks/impl/streaming/BlockNodeConnectionManager.java:789-821`), but back pressure does not
(`BlockBufferSaturationInfo.java:38-40`). Recovery needs max saturation <= 85%, i.e. <= 4 in progress.
In FILE / FILE_AND_GRPC there is no back pressure; the pending queue and the open `BlockState`s just grow.

### Q2. Is aggregation independent of the handle thread?

Yes in the default mode. `preHandle` both validates and incorporates (`HintsPartialSignatureHandler.java:116-120`), and
creates the `Signing` if this node has not closed the block yet (`:195-213`). So a node whose handle thread is parked by
BlockBufferService still completes proofs for blocks it has already closed, as long as event intake/pre-handle is
running. Submission is a priority transaction and is not subject to ingest throttles or the transaction-pool health
gate (`CN:app/workflows/ingest/SubmissionManager.java:153-155`).

What still depends on handle:

- A node only *signs* a block when its own handle thread closes it. A parked node contributes no weight to newer blocks.
- A parked node stops creating events after the platform's unhealthy threshold (`PlatformHealthRule`,
  `CN:platform-sdk/consensus-event-creator-impl/src/main/java/org/hiero/consensus/event/creator/impl/rules/PlatformHealthRule.java:41`),
  so anything still in its transaction pool is not gossiped.
- Deterministic mode and the handle-time retry path.

Circular wait in the default mode (new; see findings): once >= 5 blocks are unproven on GRPC-mode nodes, they park
before opening another block. The only things that can prove the stuck blocks are (a) more partial signatures on those
same block hashes, or (b) a signature on a *later* block (indirect proof). (b) is impossible because no later block is
produced by the parked majority; (a) only happens if the missing signers still close those exact blocks while their
gossip status allows submission. Signers that were restarted (replay / 10 s OBSERVING) or reconnected never sign them.

## 5. State machines

### Signing attempt (`HintsContext.Signing`)

```mermaid
stateDiagram-v2
    [*] --> Collecting: sign() on handle thread, or first peer partial in pre-handle
    Collecting --> Collecting: incorporateValid (new party, weight below threshold)
    Collecting --> Completed: weight > floor(total/divisor), aggregate ok -> future.complete
    Collecting --> Failed: aggregate null (construction no longer accepted) or invalid -> completeExceptionally
    Collecting --> Cancelled: platform BEHIND -> cancelSignings (Hedera.java:807-811)
    Collecting --> Abandoned: construction leaves mixed mode -> incorporateValid returns silently (HintsContext.java:720)
    Completed --> Removed: 24 h timer -> signings.remove
    Abandoned --> Removed: 24 h timer, logs "Completing signing attempt ... without obtaining a signature"; future is NOT completed
    Failed --> Removed: 24 h timer
```

- No path completes or fails the future on a deadline. The 1-day timer only removes the map entry and bumps
  `hintsSigningNoSigCompletions` (`HintsContext.java:606-621`).
- A completed attempt is not removed and its timer is not cancelled (`:749-754`), so every block leaves one `Signing`
  and one scheduled task alive for 24 h (about 43,200 per day at 2 s blocks).
- After removal a late partial signature would create a fresh attempt nobody listens to
  (`HintsPartialSignatureHandler.java:168-171,195-213`).

### Pending block (`BlockStreamManagerImpl.pendingBlocks`)

```mermaid
stateDiagram-v2
    [*] --> Pending: block closed in endRound, footer written
    Pending --> ProvenDirect: its own signature future completes
    Pending --> ProvenIndirect: a later block's signature completes first (state proof to that block)
    Pending --> Dropped: indirect proof impossible (gap) -> flushIncompleteBlock, logged ERROR (1495-1509)
    Pending --> FlushedToDisk: fatal shutdown / freeze paths (.pnd)
    ProvenDirect --> [*]
    ProvenIndirect --> [*]
```

Proofs are written strictly in block order under the manager monitor (`:1436,1473`). A signature for a block that is no
longer pending is ignored (`:1449-1452`). On the signature future failing: cancellation -> INFO; invalid aggregate ->
ERROR; nothing is retried (`:1146-1182`). The only recovery for an unsigned block is an indirect proof from a later
signed block.

### hinTS construction lifecycle (what "rotation" means)

- Trigger: an upgrade candidate roster, or a **weight-rotation candidate roster set at every staking period boundary**
  (`CN:app/workflows/handle/steps/StakePeriodChanges.java:156-176`).
- Key collection: nodes publish hinTS keys; prior publications for the same (party count, CRS) are reused
  (`CN:app/hints/impl/HintsControllers.java:223-224`, `HintsControllerImpl.java:190-200`); a node republishes only if
  state has no publication for it (`:708`).
- Preprocessing starts when all expected nodes published, or after the grace period once valid keys cover
  `> 2/3` of target weight (`HintsControllerImpl.java:571-583`;
  `CN:hedera-node/hedera-roster-service-impl/src/main/java/com/hedera/node/app/service/roster/impl/RosterTransitionWeights.java:36`).
  Nodes that missed the cut-off are not parties of the scheme and cannot sign until the next construction.
- History (WRAPS) construction proves the new verification key; `tryJointHandoff` promotes both only when both are
  complete and bound to each other (`TssHandoffCoordinator.java:69-87,292-353`).
- Weight rotation hands off mid-run inside the handle of the completing history vote
  (`HandleWorkflow.java:1268-1287`); upgrades hand off at restart (`Hedera.java:2047-2059`) and roster adoption is
  refused if the prepared constructions are not ready (`Hedera.java:1922-1962,2044-2045`). So the network never adopts a
  roster it cannot sign for; it keeps the old one.
- At handoff `HintsContext` enters mixed mode: the previous construction stays acceptable until block
  `lastStartedBlock + 3` starts (`HintsContext.java:212-223,351-359,266-279`). After that, unfinished attempts of the old
  construction are dead and depend on an indirect proof.
- A warning is logged if scheme coverage <= 5/6 of the full weight (`HintsContext.java:229-243`).

## 6. Q3: signing threshold vs consensus threshold

- Consensus needs > 2/3 of weight creating events. Signing needs > 1/2 of **full** weight, but only **scheme members**
  can contribute.
- With 100% scheme coverage, signing is strictly easier than consensus: if consensus is live, proofs are attainable.
- With coverage c (the code allows any c > 2/3), signing tolerates the loss of only `c - 1/2` of total weight among
  members, while consensus tolerates < 1/3 anywhere. Example c = 0.70: 21% of weight (all members) offline, the 30%
  non-members online -> 79% online, consensus live, signer weight 49% -> every block unprovable.
- Duration: until enough members return *and sign a new block*, or until the next construction completes and hands off
  (next staking-period rotation or upgrade).
- Other ways for a node's weight to silently drop out of signing while it still helps consensus:
  - closed the block while REPLAYING_EVENTS / OBSERVING / BEHIND (`Hedera.java:1169-1181`);
  - its `bls.bin` was lost or unreadable: a new key is generated and used (`SequentialContentManager.java:74-79`),
    its partial signatures fail `verifyBls` on every peer and are dropped with a DEBUG log at most
    (`HintsPartialSignatureHandler.java:117-123,233-245`); there is no metric for rejected partial signatures
    (`CN:app/hints/impl/HintsSigningMetrics.java:41-49`).
- Missing key after an upgrade / roster change (new construction not finished, CRS, WRAPS not ready): the signer keeps
  using the *active* construction; `shouldCloseBlock` requires `blockHashSigner.isReady()`
  (`BlockStreamManagerImpl.java:1598-1602`), and at genesis/cutover no block closes until hinTS and the genesis WRAPS
  proof exist (already reported). Blocks are not produced under a scheme that is not complete.

## 7. Q4: a failed or never-completed signature

| Question | Answer |
|---|---|
| Does anything time it out? | No. 24 h later the attempt is removed and a counter incremented; the block's future stays incomplete forever (`HintsContext.java:606-621`). |
| Is the partial signature resubmitted? | No. Submitted once at block close; skipped entirely if gossip is unavailable; the future then completes normally (`ConsensusSubmissions.java:62-66`, `HintsSubmissions.java:143-163`). |
| Is the block retried on a later block? | Yes, implicitly: the next signature that completes proves every older pending block indirectly (`BlockStreamManagerImpl.java:1473-1519`). |
| Cost | Each indirect proof embeds the sibling hashes of every block up to the signed one (`BlockStateProofGenerator.java:129-171`): quadratic in the backlog (already reported). Until then every pending block holds its writer / open BlockState. |
| Observability | `block.numIndirectProofs` counter (`BlockStreamManagerImpl.java:368-370`), `hintsSignaturesProduced`, latency gauges. No gauge for pending-proof depth, per-node signer participation or rejected partials. |

## 8. Q5: BN side

What the BN needs to verify a TSS block: only the network **ledger id**. Verification key, aggregate signature and WRAPS
chain-of-trust proof travel inside `TssSignedBlockProof.block_signature`. Consequences:

- A hinTS scheme rotation (daily weight rotation, roster change at upgrade) is invisible to the BN: no stored state
  changes, `TssData.validFromBlock` is not consulted when verifying (`BN:ver/verifier/TSSVerifier.java:72-76` uses
  `currentTssData()` for every block). A BN that was offline across any number of rotations can verify the live stream
  as long as the ledger id is unchanged and its TSS library understands the proof format.
- No END_ALL happens at a rotation block. First block under a new (WRAPS proof, ledger id, verification key) pays the
  full WRAPS check; the library caches the last 8 combinations
  (`BN:ver/NativeVerificationLibrary.java:23-27`); all TSS verifications are serialised behind one fair lock
  (`:44,90-97`, already reported).
- The CN refuses to move the ledger id once proofs carry the chain of trust
  (`CN:app/history/impl/ProofControllers.java:310-320`).

Where the ledger id comes from on the BN (`BN:docs/design/tss-block-proof-verification.md:156-176` matches the code):

1. `LedgerIdPublication` transaction found in **block 0 only**, and only while the node holds no TSS data
   (`BN:ver/hasher/BlockHasher.java:268-276`).
2. Persisted bootstrap file, loaded at start (`ApplicationStateFacilityPlugin.java:691-702`).
3. Peer BNs via `serverStatusDetail`, every 60 s, only if `blockNodeSourcesPath` is configured
   (`RosterBootstrapTssPlugin.java:149-175`).

Both installers accept only a strictly later `validFromBlock`
(`ApplicationStateFacilityPlugin.java:297-300`, `VerificationDataProvider.java:145`).

Failure mapping (`LiveStreamPublisherManager.java:535-561`):

| BN condition | Verification result | Publisher effect |
|---|---|---|
| No TssData held | `MISSING_VERIFICATION_DATA` (`TSSVerifier.java:73-74`) | END_ALL: every publisher gets `EndOfStream(ERROR)`, tracking cleared, no resend; repeats for every block |
| Wrong ledger id, or library rejects format | `BAD_BLOCK_PROOF` (`TSSVerifier.java:98-106`) | END_SUPPLIER with `BAD_BLOCK_PROOF` + resend scheduled; each CN that supplies the block is ended in turn |
| Proof oneof not recognised by this BN build | no verifier -> `MISSING_MANDATORY_ITEM` (`BlockVerifier.java:63-67,129-133`) | resend to all, streams stay open (already reported as endless resend) |
| Native library cannot load at start | BN shuts down (`VerificationServicePlugin.java:150-168`) | - |

The publisher plugin and server-status do not look at whether TssData is present, so a BN without a ledger id accepts
connections and whole blocks before failing them.

On a network that enables TSS long after block 0 (mainnet: ledger id is published in the TSS adoption transaction, per
`BN:docs/block-node/Cutover-Process.md:131-132`), path 1 can never fire; every BN depends on the file or on peers.

## 9. Threading model

| Work | Thread |
|---|---|
| Block close, `sign()`, attempt creation, chain-of-trust lookup | CN handle thread |
| BLS partial sign + submit | `ForkJoinPool.commonPool()` |
| Partial validation + aggregation (default) | platform pre-handle threads |
| Partial retry / deterministic aggregation | handle thread |
| `finishProofWithSignature`, indirect proof generation | common pool, under `synchronized(BlockStreamManagerImpl)` |
| 24 h attempt timers | one `newSingleThreadScheduledExecutor` owned by `HintsContext` (`HintsContext.java:63`) |
| hinTS key validation, preprocessing, WRAPS proving | common pool |
| BN TSS verify | verification virtual threads, one global fair lock |

`HintsContext.constructionLock` is a fair RW lock: BLS verify and aggregation hold the read lock
(`HintsContext.java:509-548`); `setConstruction`, `onBlockStarted` (every block, handle thread) and `clear` take the
write lock (`:195,267,247`). A long native call under the read lock delays the handle thread at block start.

`HistoryServiceImpl.historyProof` is a plain field (`HistoryServiceImpl.java:79`) written and read on the handle
thread; `getCurrentChainOfTrustProof` throws `IllegalArgumentException` if its metadata is not the signing key
(`:433-442`). That call sits in `sign()` after the pending block was queued and the partial signature submitted
(`TssBlockHashSigner.java:161-173`, `BlockStreamManagerImpl.java:1061-1079`). I found no reachable mismatch (joint
handoff sets both on the handle thread; reconnect and restart refresh it through the schema restart hook,
`CN:app/history/schemas/V071HistorySchema.java:107-115`, `Hedera.java:946-953`), but there is no guard if one appears.

## 10. Invariants the code relies on

1. Every signer closes the same block with the same root hash (attempt key = (hash, construction id)).
2. A node that closes a block while gossip is unavailable will be covered by other signers.
3. Scheme members keep the BLS key they published; the key directory survives redeploys.
4. Scheme coverage stays far enough above 1/2 that member outages inside the consensus fault budget do not drop
   signer weight to <= 1/2.
5. A later block always gets signed, so indirect proofs bound the life of any unsigned block.
6. BN holds the correct ledger id before the first TSS block arrives, and it never changes afterwards.
7. BN TSS library version understands the CN's proof format (no negotiation).

## 11. Failure paths at a glance

| Event | CN effect | BN / protocol effect |
|---|---|---|
| Signer weight <= 1/2 for one block | block pending, proven indirectly by next signed block | block N delayed by >= 1 period; proof for N is a state proof |
| Signer weight <= 1/2 for >= 5 blocks, GRPC mode | handle thread parks on every such node; no new block; see finding | stream idles mid-block (BN has header/items, no proof) |
| Same, FILE_AND_GRPC | pending queue and open BlockStates grow; unacked/open blocks pruned past 150 | BN receives nothing new; later a burst of quadratic indirect proofs |
| Node BEHIND | all attempts cancelled (`Hedera.java:807-811`) | that node's open blocks never get proofs (reported) |
| Node restart | blocks closed during replay + OBSERVING get no local partial signature; proofs come from peers' partials in replayed/gossiped events | none if peers signed |
| Lost `bls.bin` | new key silently generated; node's partials rejected everywhere; no alarm | none directly; signer margin shrinks |
| Daily weight rotation | new scheme; old attempts valid for 3 more block starts | first block under new key pays WRAPS verify |
| BN without ledger id | - | every block fails, all publishers ended with ERROR each time |
| BN with wrong ledger id / old TSS library | - | every supplier ended with BAD_BLOCK_PROOF, resend loop |
