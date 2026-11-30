## Top recommendations

### How this list was built

Three independent proposals (reliability lead, protocol architect, chaos/test engineer) were merged against the verified findings. None of the three re-read production code, so the feasibility claims they disagree on, or that the ranking depends on, were checked in the code for this section (listed below). Where a verifier corrected a finding, the corrected version is used.

Finding tags: severity `H`/`M`/`L`, status `c` = confirmed, `pc` = partially-confirmed, `u` = unverified. No finding in the supplied set carries the status uncertain or disputed. Quint results M1-M4 are model-derived; M1 and M3 were traced step by step to code, M2 and M4 were not. After the audit M1 and M3 were reproduced by unit tests at BN 232ca055 and a fix is proposed in https://github.com/subfallen/hiero-block-node/pull/1 (not merged); M2 and M4 have not been run against code.

Paths: `LSPM` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java`, `BBS` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockBufferService.java`, `STREAMING/` = the directory of `BBS`.

**The fact that orders everything.** Back pressure on round handling exists only when `blockStream.streamMode=BLOCKS` (default, `@NetworkProperty`) and `blockStream.writerMode=GRPC` (default is `FILE_AND_GRPC`, `@NodeProperty`; CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:42-46). Buffer defaults are `maxBlocks=150`, `ackedBlocksToRetain=10`, `maxInProgressBlocks=5`, `minAcksRequiredPerBlock=1` (CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockBufferConfig.java:52-62).

- With shipped defaults a block node cannot stop consensus. The residual risks are block loss or gaps on the BN tier, per-node failures from local file I/O, BN wedges that need a manual restart, and loss across a freeze.
- With `writerMode=GRPC` every BN wedge becomes a halt of that CN within about 5 minutes (150 blocks at `blockPeriod=2s`) or about 10 s (5 unproven blocks), and a wedge shared by CNs holding more than 1/3 of stake is a network halt.

### Feasibility checks made in code for this section

| Claim in a proposal | What the code says | Effect on the recommendation |
|---|---|---|
| CN can verify `block_root_hash` with "no BN change, effort S" | The CN buffer does not hold a block hash: `BlockState` has no hash field (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockState.java:34-89) and `GrpcBlockItemWriter.closeCompleteBlock()` passes only the number (`STREAMING/GrpcBlockItemWriter.java:115-116`). The BN sends an empty hash whenever the acked number is clamped below the notified block (`LSPM:623-625`), and for cloud-driven acks (gap-bn-optional-plugins-ack-path-4). | The ack bound check is S and local. The hash compare is S-M (plumb the hash into the buffer). "Empty hash never counts" would stall acks at `minAcks=1` today, so it cannot be strict until the BN always populates the hash. |
| BN can enforce `knownPublishers` at `addHandler`/`open()` as a default-on S stopgap | `addHandler` receives only `(replies, handlerMetrics, correlationId)` (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/StreamPublisherPlugin.java:210-212); the handler has no peer address. `knownPublishers` is the address-book endpoint set (BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:147, 341), used only by BN:block-node/health/src/main/java/org/hiero/block/node/health/InboundStatusHandler.java:42-45. Address-book endpoints are listening addresses, not necessarily the egress source address of a CN behind NAT. The chart has no NetworkPolicy template. | Not S and not safe as default-on. Tier 0 is a network-level allow-list as a verified go-live item; in-process admission moves to Tier 1 and needs an authenticated identity to be reliable. |
| Verification failures can be attributed to the supplying handler because "`activeStreamHandlerByBlock` already has this" | The entry is removed in `endOfBlock` (`LSPM:339`), before verification of the proof finishes. | Attribution needs a supplier record kept until the verification result arrives. Effort S-M, not S. |
| Raising `ackedBlocksToRetain` toward 150 is a zero-code mitigation | Correct. The floor is soft: acked blocks are pruned first whenever `blockBuffer.size() > maxBlocks` or bytes exceed `maxBytes` (`BBS:936-958`), before any unacked block. It is a `@NetworkProperty`. | Kept in Tier 0. Stay a margin below `maxBlocks`. |
| Fixing x-liveness-12 gives an operator escape hatch without a consensus transaction | The release path returns early when the mode no longer qualifies (`BBS:1297-1301`), so the bug is real. `writerMode` is node-local, and `enableBackPressure` also returns early when the mode does not qualify (`BBS:1338-1341`), so a restart with `writerMode=FILE_AND_GRPC` already releases a parked node. | The fix is still worth making (S), but the working escape hatch today is a restart with the node-local property changed. Whether a node-local property change is applied to a running, parked node was not verified. |
| Fault tooling exists in CI | Neither repo references toxiproxy. The Solo runner's only network fault is a Chaos Mesh `NetworkChaos` delay with optional loss (BN:tools-and-tests/scripts/solo-e2e-test/scripts/solo-test-runner.sh:678-810); it also has `restart`, `node-down` and `node-up` (same file, 851-862). CN `BlockNodeAction` has start/stop and canned-response verbs only (CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/spec/utilops/BlockNodeOp.java:312-337). | Every experiment that needs a black hole, one-way drop, bandwidth cap or disk fault needs new harness work. |

### Disagreements between the proposals and how they are resolved

| Topic | Positions | Resolution |
|---|---|---|
| Durable CN spool before cutover | Architect: land the spool (L) before the `BLOCKS` cutover. Reliability lead: defer it; freeze the cutover on `FILE_AND_GRPC`. | Defer (Tier 2). In `FILE_AND_GRPC` the CN already writes every block to `blockFileDir`, so the cutover does not depend on the RAM buffer for durability, only for gRPC servability. An L-sized rewrite of the buffer just before a one-way migration adds more risk than it removes. The spool is a hard precondition for `writerMode=GRPC`, not for the cutover. The S interim steps go to Tier 0 and the file read-back to Tier 1. |
| `minAcksRequiredPerBlock` | x-safety-12 recommends >= 2 for mainnet. Reliability lead and architect: keep 1 until a degraded mode and real second streams exist. | Keep 1. With k > 1 the watermark freezes as soon as fewer than k endpoints ack, with no timeout or validation (gap-x-multi-ack-observer-mode-1), the extra acks come from BNs the CN never sent the block to (-2), and pruning can outrun the stream cursor (-3). k > 1 without hash-verified acks counts replicas of an unverified block. Do not merge the proposed default of 3 (CN PR #28398, as cited in the findings). |
| Where the test harness ranks | Architect: last by structural gain, first by schedule. Test engineer: plugin-level fuzz first, proxy and checker second. | No real conflict. The harness is not a production change, so it is not in the tiers; it is the second section, ordered by yield per unit of effort, and its first two entries need no infrastructure and start now. |
| Publisher admission | Reliability lead: must-fix, including in-process `knownPublishers`. Architect: rank 8, because ops docs already restrict the port. | Split, per the code check above. Network-level restriction verified per BN is Tier 0 because nothing in-process backs it up. In-process admission is Tier 1. |
| BN write durability | Reliability lead: must-fix core. Architect: next release. | Split. Temp file plus atomic rename, partial-file cleanup and skip-if-stored are Tier 0: a process crash or `ENOSPC` mid-write (no power loss needed) leaves a truncated file at the final path that restart trusts by name, and the in-place rewrite under readers is confirmed. `fsync` and startup validation are Tier 1: they cover host crash, and in the cutover mode the CN still holds its own file. |
| CN local file failure isolation | Reliability lead: must-fix M. Architect: not ranked. | Split. A single I/O error poisons one node; a network halt needs the fault on more than 1/3 of stake at once. Tier 0 takes the cheap parts (disk alerting, the confirmed lost-key fix, the proof-completion ordering fix). Per-leg isolation in the writer is Tier 1. |
| Previous-hash linkage check on the BN | Reliability lead: S, must-fix. Architect: part of an M item. | Tier 1. The era gate for RSA proofs closes the replay-above-cutover hole on its own and is S. The linkage check interacts with the adopted ordering baseline on an empty store (bn-backfill-recovery-2, gap-x-concurrency-2-6) and with backfill arriving out of order, so it needs the baseline fix and a decision on what a mismatch does, or it will reject honest blocks. |

### Tier 0: must-fix before `streamMode=BLOCKS` on mainnet

Ordered by (halt or loss risk removed) / effort.

#### T0-1. Freeze the cutover configuration and reject the dangerous combinations at startup

- **Findings:** cn-block-buffer-1 (H/pc), cn-block-buffer-3 (M/pc), gap-x-tss-proof-liveness-2 (M/pc), gap-cn-iss-fatal-path-4 (L/pc), x-safety-6 (M/pc), gap-x-multi-ack-observer-mode-1/-2/-3 (M/pc), x-liveness-12 (L/c), cn-block-buffer-4 (M/pc), gap-cn-wrb-precutover-stream-3/-7 (M/pc), x-lifecycle-upgrade-10 (M/pc), cn-tests-4 (M/pc); Quint M2 (model-derived).
- **Rationale:** every network-halt path that depends on a third-party BN needs `writerMode=GRPC`, and most need a second non-default setting. Holding the defaults removes them at near-zero cost.
- **Change:**
  - Cut over on `writerMode=FILE_AND_GRPC`, `minAcksRequiredPerBlock=1`, `tss.useDeterministicHintsSignatures=false`, `quiescence.enabled=false`. Treat `writerMode=GRPC` as a separate, later rollout gated on T1-1, T1-2, T2-1 and experiment E5.
  - Startup validation (fail fast, or ERROR plus metric): `GRPC` with deterministic hinTS signatures; `minAcks` greater than the number of configured BNs; `streamWrappedRecordBlocks=true` once `previewStreamOverwritten` is set; `enableCutover=true` on a non-upgrade start.
  - Complete the pending back-pressure future whenever `isBackpressureEnabled()` is false (`BBS:1297-1301`), with a unit test that flips the mode under a pending future.
  - Raise `ackedBlocksToRetain` from 10 to roughly 120 so a lagging failover BN can still be served from the buffer.
  - Document the release procedure for a parked node: restart with node-local `writerMode=FILE_AND_GRPC`.
- **Effort:** S. **Owner:** CN.

#### T0-2. Fix the BN arbitration wedges reachable by honest traffic

- **Findings:** bn-publisher-handler-2 (H/c), bn-publisher-handler-1 (H/pc), bn-publisher-manager-4 (M/pc; Quint M3), x-lifecycle-upgrade-9 (M/pc), x-liveness-10 (M/pc); Quint M1 (traced to code). After the audit, M1 and M3 were reproduced by unit tests and a fix for both is proposed in https://github.com/subfallen/hiero-block-node/pull/1 (not merged).
- **Rationale:** each leaves a default-config BN connected, `/healthz` 200, and acks stopped or cycling, with a manual restart as the only recovery. The aggregate latch needs only 10 or more handlers that each exhaust their budget in one tick (`perHandlerMessageBudget=100`, `totalMessageBudgetPerInterval=1000`, 10 ms refresh; `LSPM:1414-1441`), which is ordinary fan-in for a few dozen CNs replaying a backlog. Per the verifier, the latch is not unconditionally permanent, but nothing in steady traffic clears it.
- **Change:**
  - `EndOfBlock`: require the number to match and a `BlockProof` as the last item; otherwise treat as a mid-block abandon (`blockIsEnding` plus `EndOfStream(INVALID_REQUEST)`).
  - Aggregate pause: compute consumption as a per-interval counter, or always refill on the tick after a pause; exclude parked handlers.
  - Resend-stall baseline: store the tip (`nextUnstreamed - 1`) at claim time, not the ack watermark.
  - After a persistence failure never ack past the failed block: clamp to the contiguous stored tip. M1 was reproduced after the audit by a hand-written unit test (not by ITF replay); the proposed fix in https://github.com/subfallen/hiero-block-node/pull/1 (not merged) covers this item and the resend-stall item above.
  - Throw `UNRECOGNIZED_PROOF_TYPE` when a block has proofs and none is recognised; cap resends per (block, reason) and escalate to a typed refusal.
- **Effort:** S each, M in total with tests. **Owner:** BN.

#### T0-3. Stop one publisher's bytes or one secondary store from ending every CN's stream

- **Findings:** x-security-2 (H/pc), bn-publisher-manager-3 (M/pc), gap-bn-optional-plugins-ack-path-1/-2 (M/pc), gap-bn-optional-plugins-ack-path-4 (L/pc), gap-x-tss-proof-liveness-5 (M/pc), bn-messaging-verify-persist-ack-11 (M/pc), spec-conformance-3 (M/pc), cn-streaming-connection-6 (L/pc).
- **Rationale:** `END_ALL` converts a local or single-publisher condition into a fleet-wide reconnect every block. Honest triggers: a CN release ahead of the BN build, a BN holding no ledger id, a single S3 `UploadPart` 503 on a BN that runs a cloud plugin. In default mode this is repeated gaps and pages; in `GRPC` mode it is a halt.
- **Change:**
  - `handlePersisted`: ignore `succeeded=false` unless it comes from the provider the ack is based on and the block is above `lastPersisted`; never lower `nextUnstreamedBlockNumber` below `lastPersisted + 1`; only that provider's success may advance the ack.
  - Keep a supplier-by-block record until the verification result arrives (the existing map is cleared at `LSPM:339`) and end only the supplying stream for failures derived from publisher bytes. Reserve `END_ALL` for faults known before looking at publisher bytes.
  - While no TSS data is held, or after a persistence failure, refuse publishers at the first header and report not-ready (shared with T0-8).
  - CN: back off per (BN, block) after the second `BAD_BLOCK_PROOF` or `INVALID_REQUEST` for the same block instead of reconnecting on the next 200 ms tick.
  - Ops rule until the code lands: no `cloud-storage-expanded` or `cloud-storage-archive` on publisher-facing BNs, and every publisher-facing BN has a ledger id before cutover.
- **Effort:** S-M. **Owner:** BN (CN for the back-off).

#### T0-4. Make the CN ack watermark bounded, and stop `EndOfStream` from acting as an ack

- **Findings:** cn-streaming-connection-1 (M/pc), bn-publisher-handler-4 (M/pc), x-safety-11 (M/c), x-safety-12 (M/pc), gap-cn-iss-fatal-path-6 (L/c), gap-cn-iss-fatal-path-3 (M/pc), x-safety-13 (M/pc).
- **Rationale:** one out-of-range number from any configured BN, in a `BlockAcknowledgement` or in `EndOfStream.block_number` for any code (`STREAMING/BlockNodeStreamingConnection.java:329-341`), becomes the process-lifetime watermark. It releases the freeze wait, prunes unacked and unclosed blocks, and jumps the stream cursor.
- **Change:**
  - Reject an ack above the last locally closed block: do not apply it, close with a non-transient reason, raise a metric.
  - `EndOfStream.block_number` and `BehindPublisher.block_number` never raise the watermark.
  - Never prune a block that is not closed.
  - Plumb the block root hash into the buffer at close and compare it with a non-empty `block_root_hash`. A mismatch does not count, does not move the cursor, alarms, and applies a long cool-down. Treat an empty hash as accepted-but-unverified with a counter until the BN always populates it (T1-3); do not make it strict now.
- **Effort:** S for the bounds, S-M for the hash compare. **Owner:** CN.

#### T0-5. Stop losing unproven blocks across a freeze

- **Findings:** x-lifecycle-upgrade-1 (H/pc), x-safety-11 (M/c), cn-block-production-4 (M/pc), gap-x-concurrency-2-3 (L/pc), gap-cn-wrb-precutover-stream-6 (M/pc).
- **Rationale:** the cutover is itself a freeze-upgrade, and freezes are the one event where every CN stops at the same block. After `hedera.nowFrozenWriteTimeout` (60 s) the freeze state is returned with unproven blocks, and since #25268 nothing flushes them to `.pnd`, so `recoverPendingBlocks` has nothing to recover. All nodes can drop the same block.
- **Change:**
  - On the freeze timeout branch flush every `PendingBlock` (contents and `PendingProof`) durably so recovery can close them after restart; log ERROR and raise a metric whenever a freeze ends on the timeout.
  - Do not skip the ack wait when no streaming connection is active; attempt to establish one within the bound.
  - Proof completion: peek, write, close, then poll, in try/finally, so a write or close exception leaves the block retryable instead of losing it and leaving its `BlockState` open.
  - For WRBs wait on the record block number, not the preview number.
- **Effort:** M. **Owner:** CN. Validate with E8 step 1.

#### T0-6. BN block files: atomic placement and no in-place rewrite

- **Findings:** bn-messaging-verify-persist-ack-10 (M/c), bn-messaging-verify-persist-ack-1 (H/pc), gap-x-concurrency-2-1 (L/pc), bn-messaging-verify-persist-ack-11 (M/pc).
- **Rationale:** a block is written directly at its final path and restart rebuilds the available set from file names. A crash or `ENOSPC` mid-write leaves a truncated block that the BN then claims, acks, serves, and answers honest resends for with SKIP/DUPLICATE. A second verified copy truncates the live file under concurrent readers.
- **Change:** write to a temp name in the same directory, `ATOMIC_MOVE` into place, delete the temp file on failure, skip the write when the block is already stored (compare root hash, alarm on mismatch). Apply the same to historic staging.
- **Effort:** S-M. **Owner:** BN. `fsync` and startup validation follow in T1-3.

#### T0-7. Gate RSA proofs by block-number era on the live path

- **Findings:** bn-messaging-verify-persist-ack-3 (H/c), gap-cn-wrb-precutover-stream-3 (M/pc), gap-cn-wrb-precutover-stream-5 (H/pc).
- **Rationale:** a `signedRecordFileProof` verifies with one valid signature at any block number, and per the verifier a genuine historical record file with its genuine signatures appears to verify as a wrapped record block for any number whose era key map still holds a signer, with no key compromise. A BN that stores a wrong block N answers every honest CN with SKIP/DUPLICATE. After cutover that is loss of the authoritative record on that BN.
- **Change:** record or configure the cutover height on the BN; reject `signedRecordFileProof` above it and native proofs at or below it on the publisher path. On the CN stop WRB emission once `previewStreamOverwritten` is true.
- **Effort:** S. **Owner:** both. The cutover height has to reach BN operators through the cutover runbook (T0-10).

#### T0-8. Page-level alerts and a truthful BN readiness signal

- **Findings:** gap-x-ops-readiness-signals-1/-2/-3 (M/pc), gap-x-ops-readiness-signals-9/-10 (L/pc), gap-x-ops-readiness-signals-4 (L/c), gap-x-ops-readiness-signals-7 (L/c), bn-server-runtime-5 (M/pc), cn-block-buffer-2 (M/pc, logging part), cn-block-buffer-9 (L/pc), x-liveness-13 (L/u).
- **Rationale:** every stall mode above presents as `/healthz` 200 and a flat line among absolute block numbers. CN and BN are run by different organisations, so time to detect and attribute dominates the outage. This is also the oracle for the experiments below.
- **Change:**
  - Ship rule files in both repos, starting with the five derived expressions of gap-x-ops-readiness-signals-10: BN aggregate-pause rate near 100/s; CN `buffer_oldestBlock > buffer_latestBlockAcked + 1`; zero active streaming connections for 30 s (page severity, not Low); back-pressure state >= 2; ack lag.
  - New signals: BN seconds-since-last-ack, oldest unacked block, contiguous newest block; CN unacked-prune counter with a WARN log (TRACE today, `BBS:971-975`), configured-BN count.
  - BN readiness distinct from liveness: false when a required plugin failed to start, persistence is failing, no ledger id is held, or acks are stalled while publishers are connected.
  - Fix the stale metric names in the CN alert table; log BN handler connect and disconnect at INFO.
- **Effort:** S (M with the readiness split). **Owner:** both.

#### T0-9. Cheap default-mode survivability fixes

- **Findings:** cn-streaming-connection-4 (L/pc), spec-conformance-10 (L/pc), bn-backfill-recovery-7 (M/c), bn-backfill-recovery-5 (M/c), gap-x-tss-proof-liveness-3 (M/c), cn-block-production-2 (M/pc, alerting part), cn-connection-manager-1 (M/pc), x-security-1 (H/pc, ops part), bn-server-runtime-3 (M/pc, ops part).
- **Rationale:** in the cutover configuration a BN outage past the buffer horizon is repaired only by the `BehindPublisher` -> `TOO_FAR_BEHIND` -> backfill chain, which has no enabled end-to-end test (bn-tests-3) and several S-sized defects. The other items are confirmed, small, and silent when they fire.
- **Change:**
  - CN sends valid `TOO_FAR_BEHIND` bounds (never -1, never `latest < earliest`); BN acts on the code even when the range fields are inconsistent.
  - BN lowers the live-tail high-water mark in `finally`; penalises the peer that supplied a block failing verification and retries the range elsewhere.
  - CN never creates a hinTS BLS key at signing time when state already holds a publication for this node: ERROR, metric, do not submit.
  - CN config watcher never clears the last good BN configuration when the watcher dies.
  - Free-space alerting on `blockFileDir` and on the BN data volumes.
  - Go-live checklist item verified per BN: publish port reachable only from CN source addresses (the BN has no in-process admission; see the code check above).
- **Effort:** S each. **Owner:** both.

#### T0-10. Cutover rehearsal and runbook as a gate

- **Findings:** x-lifecycle-upgrade-11 (M/pc), x-lifecycle-upgrade-10 (M/pc), gap-cn-wrb-precutover-stream-2 (M/pc), bn-tests-1 (M/pc), bn-tests-11 (M/pc), cn-tests-8 (M/pc).
- **Rationale:** the state migration is one-way with no documented rollback or roll-forward, and BN readiness is a list of manual per-operator steps. T0-1 to T0-9 are unproven until a real CN x real BN run in `BLOCKS` mode with injected faults passes a storage oracle.
- **Change:** run E2, E5 (default-mode leg), E7 and E8 as exit criteria. Write and rehearse the runbook: BN readiness gate (ledger id present, store free of preview data, backfill at the cutover block, cutover height configured), refusal of the overwrite when WRB vote state is incomplete, and the roll-forward procedure.
- **Effort:** M-L. **Owner:** both.

### Tier 1: should-fix soon after cutover, and before load grows or `writerMode=GRPC` is considered

| # | Change | Findings | Rationale | Effort | Owner |
|---|---|---|---|---|---|
| T1-1 | **CN failure detection.** Ack deadline (oldest block with `BlockEnd` sent and unacked for 10-15 s closes and rotates); worker catches `Throwable` and closes in `finally`; monitor treats a terminal or stalled connection as missing; move to CLOSING and notify the manager before any I/O; skip `EndStream` when closing for TIMEOUT or CONNECTION_ERROR. | cn-streaming-connection-2 (M/pc), cn-streaming-connection-7 (M/pc), x-concurrency-4 (L/pc), cn-streaming-connection-5 (L/pc), cn-transport-13 (L/c), x-concurrency-10 (L/u) | A BN that reads but never acks is detected only at about 75 unacked blocks (about 150 s), and never with a single BN. Not Tier 0 because in default mode the consequence is delay, covered by the T0-8 alert. | S-M | CN |
| T1-2 | **BN slot leases and time-driven resend.** Wall-clock deadline on slot ownership (no bytes for about 2 block periods, or no `BlockEnd` in N periods); push `ResendBlock` to a connected handler on abandon and on a timer; hard bound on time parked in `onNext`; `serverStatus.nextExpectedBlock` reports `lastPersisted + 1`. | x-security-4 (H/pc), gap-x-quiescence-idle-windows-1 (M/pc), gap-cn-iss-fatal-path-3 (M/pc), bn-publisher-manager-8 (L/pc), x-security-10 (M/pc), bn-publisher-handler-6 (L/pc), bn-publisher-manager-12 (L/u); Quint M2 | Slots are released only by other blocks completing, so a quiet or fully parked network never recovers. Precondition for `GRPC` mode and for quiescence. | M | BN |
| T1-3 | **BN ack is contiguous and durable.** `fsync` file and directory before `PersistedNotification` (group commit is fine at a 2 s period); validate the newest K blocks at startup; seed the manager from what providers can serve (contiguous tip), not grow-only `storedBlocks`; always populate `block_root_hash`; publish `nextExpectedBlock` at start. Then make the CN hash check strict. | bn-messaging-verify-persist-ack-1 (H/pc), bn-publisher-handler-4 (M/pc), gap-bn-optional-plugins-ack-path-3 (M/pc), gap-bn-optional-plugins-ack-path-4 (L/pc), gap-bn-optional-plugins-ack-path-8 (L/u), gap-bn-optional-plugins-ack-path-9 (L/u); Quint M4 | Completes the ack contract that T0-4 and T0-6 start. Becomes critical the moment the CN's local file stops being the copy of last resort. | M | BN |
| T1-4 | **CN serves closed blocks from `blockFileDir`** when a requested block is below the in-memory window (`FILE_AND_GRPC` only). | cn-block-buffer-2 (M/pc), cn-tests-2 (M/pc), cn-block-buffer-4 (M/pc), bn-backfill-recovery-3 (M/pc) | Turns a BN outage longer than 5 minutes from a backfill dependency into ordinary catch-up. First step toward T2-1. The on-disk form is a whole gzipped block, not buffered items, so this needs a read-and-reframe path. | M | CN |
| T1-5 | **Chain continuity and trust root on the BN.** Check `footer.previousBlockRootHash(N)` against stored N-1; explicit ordering baseline `max(stored max, earliestManagedBlock - 1)`; stake-weighted RSA threshold that ignores unverifiable signatures; keep refreshing a file-loaded address book; pin the ledger id and scan every verified block for `LedgerIdPublication`; check the batch block number against the session. | bn-messaging-verify-persist-ack-3 (H/c), gap-cn-iss-fatal-path-1 (M/pc), bn-backfill-recovery-1 (H/pc), bn-backfill-recovery-2 (M/pc), gap-cn-wrb-precutover-stream-5 (H/pc), gap-x-tss-proof-liveness-5 (M/pc), gap-x-concurrency-2-6 (L/c), gap-x-concurrency-2-7 (L/pc) | bn-backfill-recovery-1 is opt-in (`blockNodeSourcesPath` defaults to empty), which is why it is not Tier 0. Baseline fix must land with the linkage check. | M | BN |
| T1-6 | **CN connection manager.** Exponential back-off with full jitter per BN and a dwell before fail-back; switch only when the trigger concerns the active node; compare saturation with the previous distinct sample; probe priority groups concurrently off the monitor thread; treat a throttled status probe as reachable. | cn-connection-manager-2 (M/pc), cn-connection-manager-3 (M/c), cn-connection-manager-4 (M/c), cn-connection-manager-7 (M/c), bn-server-runtime-8 (M/c), cn-connection-manager-8 (L/pc), cn-connection-manager-6 (L/u), cn-transport-10 (L/u) | Fixed 15 s / 30 s cool-downs synchronise every CN's reconnect to a restarting BN; the saturation guard compares a 1 s sample with itself on about four of five 200 ms ticks. | M | CN |
| T1-7 | **CN writer.** One writer per connection; a write past its deadline is fatal for the stream (reset, resume by block number on a new stream), never re-sent in place; progress-based deadline; `TCP_NODELAY`; proof and `BlockEnd` in one write. BN treats a repeated header for the in-progress block as abandon-and-restart or refuses it. | cn-streaming-connection-3 (M/c), x-concurrency-3 (L/c), x-performance-1 (M/pc), x-performance-3 (L/pc), bn-publisher-handler-11 (L/c), cn-tests-6 (M/pc), cn-streaming-connection-10 (L/u) | The cancel-mid-frame-then-resend path is confirmed and has only run against a mock. The timeout formula needs about 6.4 Mbit/s sustained on one flow during catch-up. | M | both |
| T1-8 | **BN lifecycle.** JVM as PID 1 with its own shutdown hook; DRAINING state (readiness false, stop accepting headers, `EndOfStream` at block boundaries, bounded wait for in-flight persistence) before `stopAll()`; graceful `EndOfStream` delivery (half-close and drain, not a fixed 10 ms then socket close); single CAS-guarded handler shutdown; `startupProbe`. | bn-server-runtime-2 (M/pc), bn-server-runtime-4 (M/c), bn-publisher-handler-9 (M/c), bn-publisher-handler-7 (M/pc), bn-server-runtime-10 (L/pc), bn-server-runtime-11 (L/pc), bn-publisher-manager-14 (L/pc) | Every rolling BN upgrade currently resets streams without an `EndOfStream`. | M | BN |
| T1-9 | **BN ack fan-out and notification path.** Per-handler coalescing mailbox with a write deadline instead of `parallelStream` on the notification thread; separate bounded channel for verification -> persistence -> ack; publisher-socket TCP keepalive and a per-stream inactivity timeout. | bn-publisher-handler-3 (M/pc), bn-messaging-verify-persist-ack-5 (M/pc), bn-messaging-verify-persist-ack-8 (M/pc), bn-server-runtime-6 (M/pc), bn-server-runtime-9 (L/pc), gap-bn-optional-plugins-ack-path-5 (L/c), gap-x-concurrency-2-5 (L/pc) | One publisher that stops reading can delay acks for all; one slow gating handler stalls the 32-slot ring while verification notifications queue without bound. | M | BN |
| T1-10 | **In-process admission and memory bounds.** Plumb the peer address to the handler; cap handlers per peer and in total; decide the real maximum item size and set the publish listener limit, the CN hard limit and the timeout cap from it; bound bucket object and decompressed size; clamp and rate-limit `TOO_FAR_BEHIND` hints. | x-security-1 (H/pc), bn-server-runtime-3 (M/pc), cn-transport-8 (M/pc), bn-backfill-recovery-9 (M/pc), x-security-13 (L/pc), gap-cn-wrb-precutover-stream-11 (L/pc) | 131,072,000 bytes can be reserved per stream from 6 bytes on the wire. The limit cannot simply drop to the CN soft limit: a single item may legitimately exceed 2 MiB up to the CN hard limit, and a WRB is one unsplittable item, so the size decision comes first. | M | both |
| T1-11 | **CN file-leg isolation and snapshot integrity.** Catch per leg in `FileAndGrpcBlockItemWriter` (degrade and alarm, or halt cleanly with an explicit status); atomic buffer snapshot with manifest; rotate the snapshot when nothing is unacked; discard snapshot blocks that do not link to the starting state; bound the pending-proof queue and export its depth and oldest age. | cn-block-production-2 (M/pc), cn-block-buffer-7 (M/c), cn-block-buffer-6 (M/pc), gap-cn-iss-fatal-path-2 (M/pc), cn-block-buffer-5 (M/pc), cn-block-production-3 (M/pc), gap-x-tss-proof-liveness-4 (M/pc), cn-block-production-6 (L/pc), cn-block-production-11 (L/pc), cn-block-production-12 (L/u) | A stale or partial snapshot can be reloaded as live blocks and override freshly produced blocks with the same number on the gRPC leg. | M | CN |
| T1-12 | **Secondary stores and backfill hygiene.** Cloud plugins retry internally with a durable upload cursor and bounded queues, and report through health instead of the publish path; backfill throughput floor and per-peer penalties; explicit unfillable-gap state with a metric; fix the pending gauge. | gap-bn-optional-plugins-ack-path-6 (M/pc), gap-bn-optional-plugins-ack-path-7 (M/c), bn-backfill-recovery-6 (M/c), bn-backfill-recovery-3 (M/pc), bn-backfill-recovery-14 (L/u), gap-x-ops-readiness-signals-5 (L/pc) | Removes the reason for the T0-3 ops rule. | M | BN |

### Tier 2: structural protocol improvements (design work)

| # | Change | Findings | Rationale | Effort | Owner |
|---|---|---|---|---|---|
| T2-1 | **Durable CN spool with a retain watermark.** Append-only, checksummed per-block segments; RAM holds the hot tail; prune at `min(verified ack quorum, per-BN cursors within a lag bound)` with a floor in hours; back pressure only at spool exhaustion, never driven by the in-progress facet, with privileged transactions (freeze, files 121/122) exempt; the buffer answers "do you hold block n" and the contiguous-from-head range. | cn-block-buffer-1 (H/pc), cn-block-buffer-2 (M/pc), cn-block-buffer-3 (M/pc), cn-block-buffer-5 (M/pc), cn-block-buffer-10 (L/pc), gap-cn-wrb-precutover-stream-1 (M/pc), gap-x-tss-proof-liveness-2 (M/pc), gap-cn-iss-fatal-path-4 (L/pc) | Both writer modes fail at the same 150-block horizon today. Hard precondition for `writerMode=GRPC`. Depends on T0-4 and T1-3 for a sound prune point. | L | CN |
| T2-2 | **Hello/resume handshake** as the first message in both directions: versions and proof kinds, limits, node id and session epoch, held range, (number, hash) of the last common block, BN sync state and reason, explicit "none" via optional fields. | spec-conformance-3 (M/pc), x-safety-6 (M/pc), cn-streaming-connection-8 (L/pc), spec-conformance-10 (L/pc), spec-conformance-13 (L/u), gap-cn-iss-fatal-path-1 (M/pc), x-performance-7 (L/u) | Version skew is discovered per block as a verification failure; the resume point is a status reading up to `wantedBlockExpirationMillis=2000` old. Interim (S): the CN calls `serverStatusDetail` during selection and excludes BNs with an older `stream_proto_version`. Needs a transition release where Hello is optional. | M | both |
| T2-3 | **Typed `EndOfStream`** with scope (stream, block, node), cause class (retry-now, retry-after, retry-elsewhere, block-rejected, incompatible) and optional retry-after; CN policy keyed on the class. | bn-publisher-handler-9 (M/c), cn-streaming-connection-6 (L/pc), x-liveness-10 (M/pc), gap-x-multi-ack-observer-mode-4 (L/pc), spec-conformance-12 (L/u) | Each side infers policy per code today, and several codes mean different things to each. Rides on the T2-2 version field. | M | both |
| T2-4 | **Explicit liveness and flow control.** Bidirectional idle message (publisher: latest closed block, quiesced flag; BN: latest ack) from which both sides derive receive deadlines; credit or throttle-with-retry-after measured in bytes and unpersisted backlog instead of parking the stream thread; passive handlers outside the budget. | bn-publisher-handler-6 (L/pc), cn-tests-5 (L/pc), gap-x-quiescence-idle-windows-2/-3 (L/pc), gap-x-quiescence-idle-windows-7 (L/u), gap-x-quiescence-idle-windows-8 (L/u), cn-transport-5 (L/pc), gap-x-multi-ack-observer-mode-6 (M/pc) | The two sides' timers contradict each other (BN penalty 30 s x n, CN send timeout 2 s x 3). Precondition for `quiescence.enabled=true`. | M | both |
| T2-5 | **Self-sufficient redundancy.** Two or more real publish streams in distinct failure domains with eager/standby roles assigned by the BN; completion-wins between two suppliers of one block; acks counted only from BNs the CN holds a session with, hash-verified; quorum as "k of the configured and reachable set" with a degraded mode after a deadline. | cn-connection-manager-7 (M/c), gap-x-multi-ack-observer-mode-1/-2/-3/-5 (M/pc), gap-x-multi-ack-observer-mode-7 (L/pc), gap-x-multi-ack-observer-mode-9 (L/u), gap-x-quiescence-idle-windows-4 (L/pc), x-safety-12 (M/pc) | Precondition for raising `minAcksRequiredPerBlock` above 1. Safe only after T0-4, T1-2 and T2-4. | M-L | both |
| T2-6 | **Publisher identity.** Hello signed with the roster signing key, or mTLS bound to the roster certificate; budgets, penalties and metric labels keyed on node id; a list of SPKI pins per endpoint on the CN; ALPN `h2`. | x-security-1 (H/pc), cn-transport-6 (L/pc), cn-transport-7 (L/pc), gap-x-ops-readiness-signals-3 (M/pc), bn-publisher-handler-13 (L/u) | Makes leases, quotas and operator diagnosis attributable and replaces the address-based stopgap. | M | both |
| T2-7 | **Explicit block abandonment and rollback.** "Abandon block n" in the buffer and on the wire so an unprovable or failed block is released; a defined BN behaviour for a reused block number with different content (fork signal, operator-driven truncate). | cn-block-production-4 (M/pc), gap-cn-wrb-precutover-stream-4 (M/pc), gap-x-concurrency-2-2 (M/pc), cn-block-production-14 (L/u), gap-cn-iss-fatal-path-1 (M/pc) | A `BlockState` that never closes stalls that CN's stream with no wall-clock bound on either side. | M | both |
| T2-8 | **Repair paths.** CN-served range repair from the spool; BN-to-BN announce and pull for the live tail; parallel multi-source verified backfill with a shared claims registry. | bn-backfill-recovery-10 (M/pc), bn-backfill-recovery-11 (L/u), bn-backfill-recovery-12 (L/u), bn-backfill-recovery-13 (L/u) | Stop-and-wait on one peer per lane gives under 10 blocks/s by default. Depends on T2-1 and T1-5. | L | both |

Evaluated and not recommended now: signed BN receipts aggregated into an availability certificate (needs T2-6 and T1-3 first); a per-block item index for mid-block resume (follow-on to T1-2); erasure coding across BNs (few storers, consumers expect whole blocks). Documentation drift (cn-connection-manager-10, cn-block-buffer-12, bn-messaging-verify-persist-ack-14, x-lifecycle-upgrade-15; all L/u) should be fixed in the same change as the behaviour each item documents.

## Stress and chaos tests most likely to shake fundamental issues loose

### Shared oracles

- **I1 Custody:** every block number the network produced is readable from at least one BN with a recomputed root hash equal to the CN's, and no CN pruned it before that was true.
- **I2 Ack truth:** a BN never acks N unless every block from its first block through N is verified and persisted there; acks are monotone; `block_root_hash` is non-empty and correct.
- **I3 Contiguity:** each BN's stored range is gap-free from its earliest managed block to its tip, checked by reading, not by the maximum stored block.
- **I4 Bounded ack lag:** with one healthy CN-BN path, proof-sent to ack-received stays under a stated bound (10 s at a 2 s block period).
- **I5 Bounded failover:** loss of the active stream to first item on a new stream is under a stated bound at default timers.
- **I6 No unexplained stall:** no CN leaves ACTIVE and no handle thread parks unless every configured BN is down for longer than the buffer horizon.
- **I7 Bounded resources:** heap, threads, file descriptors, BN tracking-set sizes and CN buffer bytes plateau.
- **I8 Detectability:** each injected fault produces a distinct metric or WARN-or-higher log on the responsible side within 2 minutes.

### What exists today (verified) and what does not

- Exists: Solo runner events `inject-latency` (Chaos Mesh `NetworkChaos` delay with optional loss), `restart` (rollout restart), `node-down`, `node-up`; CN `BlockNodeAction` start/stop and canned-response verbs; the CN's `SimulatedBlockNodeServer`; the Quint model and eight ITF traces under `./quint/traces`.
- Missing: any black hole, one-way drop, bandwidth cap, pod kill at a chosen point, or disk fault in either repo; a real-CN run with `streamMode=BLOCKS` in the BN repo (bn-tests-1); a storage oracle (pass/fail in CN real-BN suites is node-0 log text, cn-tests-8); a CN-faithful load client (bn-tests-6); a faithful BN simulator (cn-tests-3).
- Not checked: whether toxiproxy and Chaos Mesh partition/IOChaos run in the existing CI runners and kind clusters. E6a needs a block-device fault layer that is in neither repo.

### Ranked experiments

Ranked by (confirmed high-severity findings covered) x (chance of exposing something not already known) / effort. "Red today" means the experiment fails on HEAD by construction and serves as the acceptance test for the named fix.

| # | Experiment | Runs on existing infrastructure | Effort |
|---|---|---|---|
| E1 | Seeded multi-publisher arbitration fuzz on the real BN publisher plugin, with model-trace replay | Yes (JUnit, no cluster) | M |
| E2 | Enabling harness: fault proxy, custody checker, `BLOCKS` profiles, metric assertions | Is the new harness | M |
| E3 | Lying and forgetful BN: ack-truth suite on the CN's BN simulator | Yes, with new simulator modes | S |
| E4 | Silent and asymmetric BN failure: time to failover at default timers | No (needs E2 proxy) | M |
| E5 | All-BN outage past the buffer horizon, both writer modes, restart while saturated | Partly (`node-down` today; partition and checker need E2) | M |
| E6 | Storage-fault and crash-consistency matrix | Partly (6b-6d with containers; 6a needs a block-device fault layer) | L |
| E7 | Mainnet-scale fan-in and synchronised reconnect | No (needs a CN-faithful client) | L |
| E8 | Freeze-upgrade and version-skew rehearsal under fault | Partly (cutover script exists; signer hook and second image needed) | L |
| E9 | WAN-impaired catch-up with large blocks and mid-message stalls | No (needs E2 proxy) | M |
| E10 | Hostile-publisher suite against a BN serving honest CNs | Partly (attacker client on existing gRPC stubs) | M |
| E11 | Proof starvation and signer faults | No (needs CN signer and gossip hooks) | M |
| E12 | 72-hour randomised nemesis soak with continuous invariant checking | No (needs E2 and E7) | L |

#### E1. Seeded multi-publisher arbitration fuzz with model-trace replay

- **Targets:** bn-publisher-handler-2 (H/c), bn-publisher-handler-1 (H/pc), bn-publisher-manager-4 (M/pc), x-security-4 (H/pc), bn-publisher-handler-7 (M/pc), bn-publisher-handler-11 (L/c), bn-publisher-manager-8 (L/pc), x-liveness-10 (M/pc), x-lifecycle-upgrade-9 (M/pc), gap-cn-iss-fatal-path-3 (M/pc), gap-x-quiescence-idle-windows-1 (M/pc), gap-x-concurrency-2-6 (L/c), gap-x-concurrency-2-7 (L/pc), bn-tests-5 (M/pc), bn-tests-12 (L/pc); Quint M1-M4.
- **Why first:** largest cluster of confirmed BN liveness defects, no cluster or network tooling, minutes in CI, and the only cheap way to confirm or dismiss the model counterexamples. Arbitration is tested today single-threaded with manually pumped executors and at most three handlers.
- **Topology:** in-process `LiveStreamPublisherManager` and `PublisherHandler` with the real messaging facility and real executors; fake verification and persistence driven by the test; 8-32 publisher threads streaming one canonical chain.
- **Tooling:** JUnit property-style driver with a printed, replayable seed. A second mode replays the ITF traces as scripted schedules through a thin adapter from model actions to driver steps.
- **Fault schedule:** each publisher is a random walk over {header, items, proof plus `EndOfBlock`, `EndOfBlock` without proof, `EndOfBlock` with wrong number, repeated header mid-block, go silent, drop, reconnect at tip, honour or ignore Skip/Resend/Behind, `AcknowledgeOnly`}. A nemesis thread injects {verification failure by class, `PersistedNotification(false)`, backfill-sourced persisted notification, ack-write failure}.
- **Load:** default `PublisherConfig` (100 per handler, 1000 aggregate, 10 ms refresh, `MaxFutureBlocksBeforeStalled=3`, `staleResendPruneBuffer=100`); 200 iterations per PR, 10,000 nightly.
- **Oracle:** I2; messaging receives every block exactly once, whole, in order; while one well-behaved publisher holds every block the ack advances within K simulated block periods; exactly one `removeHandler` and one `onComplete` per handler; no thread left parked in `onNext`; I7 on tracking sets.
- **Red today:** `EndOfBlock` without proof wedges the block; a re-sender gets `EndOfStream(TIMEOUT)`; the aggregate pause latches with 10 or more handlers; ack passes a block lost to a persistence failure (M1). The re-sender and M1 cases are red at the audit baseline and are addressed by the proposed fix in https://github.com/subfallen/hiero-block-node/pull/1 (not merged). Gates T0-2 and T1-2.

#### E2. Enabling harness

- **Targets:** cn-tests-1 (M/pc), cn-tests-8 (M/pc), cn-tests-3 (M/pc), bn-tests-1 (M/pc), bn-tests-2 (M/pc), bn-tests-6 (M/pc), x-safety-13 (M/pc), gap-x-ops-readiness-signals-1 (M/pc).
- **Why second:** not an experiment, but E4-E9 and E12 have no trustworthy verdict without it.
- **Build:**
  - Fault proxy. For CN HAPI suites: a TCP proxy container between CN subprocesses and the BN container or simulator, with new `BlockNodeAction` verbs `blackhole`, `dropUpstream`, `dropDownstream`, `latency`, `bandwidth`, `resetPeer`, `heal`. For Solo: runner events `partition` (Chaos Mesh partition, one direction supported), `bandwidth`, `pod-kill`, `io-fault`, `disk-fill` beside `inject-latency`.
  - Custody checker: a standalone tool that subscribes from the earliest block to head on every BN, recomputes root hashes and compares with CN block files (`FILE_AND_GRPC`) or a reference BN; reports gaps, duplicates and mismatches (I1, I3). Use it in place of node-0 log scraping and re-enable stream validation for `hapiTestBlockNodeCommunication`.
  - Solo profiles `BLOCKS` + `FILE_AND_GRPC` and `BLOCKS` + `GRPC` with CN connection defaults untouched.
  - Metric assertions on CN buffer saturation, back-pressure state and active streaming connections, and on BN `publisher_latest_block_number_acknowledged`, `publisher_flow_control_aggregate_pauses`, `messaging_notification_queue_percent_used`.
- **Then:** put the six existing `latency-*` definitions on the schedule and tighten `latency-severe`, which currently passes with a dead BN1 stream.

#### E3. Lying and forgetful BN

- **Targets:** cn-streaming-connection-1 (M/pc), bn-publisher-handler-4 (M/pc), x-safety-11 (M/c), x-safety-12 (M/pc), x-safety-13 (M/pc), gap-cn-iss-fatal-path-6 (L/c), gap-x-multi-ack-observer-mode-7 (L/pc).
- **Topology:** 1-4 subprocess CNs against `SimulatedBlockNodeServer`. New simulator modes: `ackAhead(delta)`, `ackWrongHash`, `ackEmptyHash`, `endOfStreamWithBlockNumber(code, n)`, `ackThenForget` (ack N, later answer `BehindPublisher` for N-20), `ackOnObserverOnly`. Per the verifier of x-safety-13 some adversarial modes already exist; wrong-hash and ack-ahead do not.
- **Fault schedule:** one `ack(lastSent + 1,000,000)` then normal behaviour; wrong hash on every ack; `EndOfStream(TIMEOUT, n = freezeBlock)` during a freeze wait; ack-then-forget with an honest BN at lower priority; all with `minAcksRequiredPerBlock` 1 and 2.
- **Oracle:** the watermark never exceeds the last block the CN closed; unacked blocks stay buffered; the connection closes with a non-transient reason and a mismatch metric (I8); the freeze wait is not released by an unverified number; the honest BN ends with every block (I1).
- **Red today** until T0-4 lands; it is that item's acceptance test, which is why it ranks above experiments that need infrastructure despite finding nothing new.

#### E4. Silent and asymmetric BN failure

- **Targets:** cn-streaming-connection-2 (M/pc), cn-connection-manager-7 (M/c), cn-transport-13 (L/c), cn-streaming-connection-5 (L/pc), cn-streaming-connection-7 (M/pc), bn-server-runtime-6 (M/pc), bn-publisher-handler-3 (M/pc), gap-x-quiescence-idle-windows-7 (L/u), cn-tests-1 (M/pc), cn-tests-12 (L/pc), cn-transport-10 (L/u).
- **Why here:** a BN that accepts bytes and never acks is the most likely real WAN failure, and nothing can produce it today.
- **Topology:** 4 subprocess CNs, 3 real BN containers in three priority groups, one proxy per CN-BN pair, pure defaults (`blockNodeStatusTimeout=1s`, `connectionManagementTimeout=3s`, cool-downs 15 s / 30 s, `highLatencyThreshold=30s`, `maxBlocks=150`), in `FILE_AND_GRPC` and in `GRPC`.
- **Fault schedule** (10 min each, heal, 2 min apart): (a) black hole of the active BN, DROP without RST; (b) drop BN -> CN only; (c) drop CN -> BN only; (d) black-hole groups 1 and 2 with group 3 healthy; (e) SIGSTOP the BN process; (f) single-BN configuration with (b). Variant: 200 ms RTT and 1 % loss on the service port only, counting spurious status-probe cool-downs.
- **Load:** steady transfers at 2 s blocks.
- **Oracle:** I5 with a 15 s target for (a)-(e); peak unacked blocks; I6 in `GRPC`; no `IllegalConnectionStateTransition` in logs; on the BN the dead handler and its slot are freed within a bound and other CNs' acks are unaffected (I4); I1 at the end; for (f) an alertable signal within 2 minutes (I8).
- **Red today:** (b) and (e) are detected only near 75 unacked blocks; (d) adds up to about 4.5 s plus 3 s per dead group on the single monitor thread; (f) is never detected. Gates T1-1 and T1-6.

#### E5. All-BN outage past the buffer horizon

- **Targets:** cn-block-buffer-1 (H/pc), cn-block-buffer-2 (M/pc), cn-block-buffer-4 (M/pc), cn-block-buffer-5 (M/pc), cn-block-buffer-9 (L/pc), cn-tests-2 (M/pc), cn-tests-4 (M/pc), bn-tests-1 (M/pc), bn-tests-3 (M/pc), cn-streaming-connection-4 (L/pc), spec-conformance-10 (L/pc), bn-backfill-recovery-3 (M/pc), bn-publisher-manager-8 (L/pc), x-liveness-12 (L/c), gap-cn-wrb-precutover-stream-1 (M/pc); Quint M2.
- **Why here:** this is the cutover decision itself. The default-mode leg is a Tier 0 exit criterion; the `GRPC` leg decides whether that mode can ever be enabled.
- **Topology:** Solo 7 CN / 3 BN, BNs configured as backfill sources for each other, one run per writer mode, other settings default (`maxBlocks=150`, recovery threshold 85 %, `ackedBlocksToRetain=10`, then repeated at the T0-1 value).
- **Fault schedule:**
  1. Partition all CN -> BN traffic for 15 minutes (3x the horizon). At minute 4 submit a freeze-abort or file 0.0.121 update and record whether it executes.
  2. While saturated (`GRPC`), restart 2 CNs with BNs still unreachable.
  3. Heal BN1; 60 s later BN2; BN3 stays down 10 more minutes.
  4. Variant: BNs accept and never ack (E4's one-way drop).
  5. Variant: one BN returns with its last 10 stored blocks deleted.
  6. Variant: switch a parked node from `GRPC` to `FILE_AND_GRPC`, by live property change if supported and by restart.
- **Oracle:** time to first parked handle thread; I6 violated only while all BNs are down, and every CN back to ACTIVE within 2 minutes of the first heal; the BN accepts the CN's `EndStream(TOO_FAR_BEHIND)` and backfill starts; I1 and I3 on every BN at the end with no manual step; the exported back-pressure state matches the real gate; in `FILE_AND_GRPC` an "unacked block dropped" signal fired (I8).
- **Expected today:** privileged transactions are blocked in `GRPC`; the M2 shape may keep all CNs parked after heal (unconfirmed, this is the experiment that settles it); `FILE_AND_GRPC` leaves holes that only backfill can close and no alert fires. Step 1 in default mode can run today with `node-down` on all BNs in place of a partition, but without the checker the verdict is log-based.

#### E6. Storage-fault and crash-consistency matrix

- **Targets:** bn-messaging-verify-persist-ack-1 (H/pc), bn-messaging-verify-persist-ack-10 (M/c), bn-messaging-verify-persist-ack-11 (M/pc), bn-messaging-verify-persist-ack-5 (M/pc), bn-publisher-manager-3 (M/pc), gap-bn-optional-plugins-ack-path-1/-2/-3/-6 (M/pc), gap-bn-optional-plugins-ack-path-7 (M/c), gap-x-concurrency-2-1 (L/pc), bn-server-runtime-2 (M/pc), bn-server-runtime-4 (M/c), bn-server-runtime-5 (M/pc), bn-tests-8 (M/pc), cn-block-buffer-7 (M/c), cn-block-buffer-6 (M/pc), gap-cn-iss-fatal-path-2 (M/pc), cn-block-production-2 (M/pc), cn-block-production-6 (L/pc).
- **Legs (same checker):**
  - **6a BN crash loop.** 1 BN and a CN-faithful publisher at 2 blocks/s. First pass, on existing containers: SIGKILL at a random instant, 500 iterations, which is enough to catch truncated files at the final path (T0-6). Second pass, for `fsync` (T1-3): data volume on a block-device fault layer or a hard-stopped VM that drops unsynced writes. Also SIGTERM on the default image (bash as PID 1). After each restart every block the BN advertises or acked before the crash must parse and hash correctly (I2, I3); record whether the publisher got `EndOfStream` or a reset.
  - **6b BN disk faults under 3 publishers.** Small tmpfs or quota volume to hit `ENOSPC` mid-block; remount read-only; throttle the historic staging device 100x with 5-10 MB blocks. Oracle: readiness goes false and CNs stop selecting the BN; reconnect rate bounded; no partial files; ring and heap bounded (I7); other CNs' acks continue when only a secondary provider is slow (I4); recovery after freeing space needs no manual cleanup.
  - **6c Secondary store outage.** BN profile "all" with an S3-compatible store behind the proxy: pause 5 minutes; fail one `UploadPart` with 503; timeout fault for 2 hours at 0.5 blocks/s of 1 MB. Oracle: zero `EndOfStream(PERSISTENCE_FAILED)`, `nextExpectedBlock` never decreases, heap and virtual-thread count plateau, no bucket gaps after recovery.
  - **6d CN storage.** kill -9 and `ENOSPC` at random points in `persistBuffer` with a full buffer, restart; "persist with unacked, ack them, persist again, restart far ahead"; fill or remount read-only `blockFileDir` on one node, then on more than 1/3 of nodes. Oracle: the restored set equals the pre-crash unacked set minus what replay regenerates; no stale block overrides a fresh one on the gRPC leg; with a failed file leg the node degrades or halts cleanly and the gRPC stream state is explicit.
- **Effort:** 6a M, 6b-6d S each. Gates T0-3, T0-6, T1-3, T1-11, T1-12.

#### E7. Mainnet-scale fan-in and synchronised reconnect

- **Targets:** bn-publisher-handler-1 (H/pc), cn-connection-manager-2 (M/pc), cn-connection-manager-3 (M/c), cn-connection-manager-4 (M/c), bn-publisher-handler-6 (L/pc), cn-tests-5 (L/pc), cn-tests-7 (L/pc), bn-server-runtime-8 (M/c), bn-server-runtime-9 (L/pc), gap-x-multi-ack-observer-mode-6 (M/pc), cn-streaming-connection-8 (L/pc), x-concurrency-11 (L/c).
- **Why here:** the aggregate latch is high severity and its natural trigger is a BN restart with about 30 CNs replaying a backlog; the largest topology tested anywhere is 7 CN / 3 BN lock-stepped on one host. E1 covers the latch at plugin level, so this experiment's distinct value is the end-to-end reconnect behaviour, which is why it ranks below E4-E6 despite the severity.
- **Topology:** 1-3 real BNs and 30-40 publishers: 4-7 real CNs via Solo, the rest from a CN-faithful client built by wrapping the CN streaming classes (`BlockNodeConnectionManager`, `BlockBufferService`, `BlockNodeStreamingConnection`) around a canned block source. The existing BN simulator is unsuitable (plaintext grpc-java, no ZSTD, no cool-downs, ignores `BehindPublisher`). Per-publisher RTT uniform in 0-400 ms; one publisher held 20 blocks behind.
- **Fault schedule:** (a) steady state 30 min; (b) kill the shared priority-1 BN for 5 s, 20 s, 60 s, then crash-loop every 20 s for 5 min; (c) pause the BN 4 min so each publisher holds about 120 blocks, then resume; (d) append an unrelated entry to `block-nodes.json` on all CNs at once; (e) put the BN behind an HTTP/2 proxy and flood `serverStatus` at 200/s from one extra client.
- **Oracle:** `publisher_flow_control_aggregate_pauses` rate returns to about 0 within seconds of each burst and acks resume (I4); stream opens per 200 ms bucket at the BN stay under a stated cap; no healthy publisher enters extended cool-down; zero connection closes for (d); bytes uploaded over bytes accepted per publisher reported; no CN reaches the 50 % action stage in (a).
- **Expected today:** (c) can latch the aggregate pause; (b) shows reconnects aligned on the 15 s boundary and fail-back on the first tick after cool-down; (d) moves every CN to another BN and back; (e) puts the BN into a 15 s cool-down on every CN behind the proxy. Per the verifier of cn-tests-5 the 30 s penalty is not reachable at defaults by one CN; the aggregate budget is the path to watch.

#### E8. Freeze-upgrade and version-skew rehearsal under fault

- **Targets:** x-lifecycle-upgrade-1 (H/pc), x-safety-11 (M/c), cn-block-production-4 (M/pc), gap-x-concurrency-2-3 (L/pc), spec-conformance-3 (M/pc), x-safety-6 (M/pc), x-lifecycle-upgrade-9/-10/-11 (M/pc), gap-x-tss-proof-liveness-5 (M/pc), gap-cn-wrb-precutover-stream-5 (H/pc), gap-cn-wrb-precutover-stream-6 (M/pc), gap-cn-wrb-precutover-stream-2 (M/pc), bn-tests-11 (M/pc), cn-tests-9 (L/pc), cn-connection-manager-9 (L/u).
- **Topology:** Solo 3 CN / 2 BN fan-out and the existing three-stage cutover script, in `FILE_AND_GRPC` and in `GRPC`.
- **Fault schedule:**
  1. Freeze-upgrade with block signing delayed past `hedera.nowFrozenWriteTimeout` (60 s) on all nodes, via a test hook in the signer.
  2. Freeze with both BNs restarted at freeze time; freeze with no active streaming connection on one CN.
  3. Rolling `helm upgrade` of each BN under load.
  4. Skew: a CN build emitting an item or proof type the BN build does not know; BN N with CN N-1 and N+1.
  5. BN started with no TSS ledger id against a network whose first TSS block is not block 0.
  6. Cutover rehearsal with a deliberately unready BN, and with a gossip-certificate rotation while WRB streaming is on.
- **Oracle:** after restart every block through the freeze block is on a BN with a valid proof and linked to the first post-upgrade block (I1); any freeze ending on the timeout branch raises an alert (I8); in the skew cases the BN reports not-ready or a specific code within a bounded number of attempts, with no unbounded `ResendBlock` or `END_ALL` loop and no CN parked while a compatible BN exists (I6); bounded ack stall during the rolling upgrade (I4).
- **Red today:** (1) loses unproven blocks with no recovery writer; (4) and (5) end all streams per block with `ERROR`, and in `GRPC` mode park the network near 150 blocks. Steps 1, 2 and 6 are Tier 0 exit criteria (T0-5, T0-10), which outweighs the L effort; the rest gates T0-3 and T2-2.

#### E9. WAN-impaired catch-up with large blocks and mid-message stalls

- **Targets:** x-performance-1 (M/pc), cn-streaming-connection-3 (M/c), cn-tests-6 (M/pc), cn-transport-8 (M/pc), cn-tests-10 (M/pc), bn-tests-10 (L/pc), bn-publisher-handler-9 (M/c), bn-publisher-handler-11 (L/c), x-concurrency-3 (L/c), x-performance-3 (L/pc), bn-server-runtime-13 (L/u), cn-streaming-connection-6 (L/pc), bn-messaging-verify-persist-ack-7 (L/pc), gap-cn-wrb-precutover-stream-11 (L/pc).
- **Topology:** 2 real CNs and 1-2 real BNs at default limits (CN soft 2 MiB, hard 131,072,000; BN `server.maxMessageSizeBytes` 131,072,000; send timeout 2 s + 250 us/KB capped at 30 s), one proxy per link, a live subscriber on the BN. All existing perf runs use a non-default 300 MB BN limit.
- **Load:** file and contract workload producing 2-5 MB blocks, then 15-20 MiB blocks every 2 s; single items of 3, 8 and 32 MiB.
- **Fault schedule:** (a) 4 Mbit, 150 ms, 0.1 % loss; pause the BN 60 s, resume, watch the drain; (b) 50 Mbit / 150 ms for 30 min of large blocks; (c) zero CN -> BN bandwidth for 3-5 s in the middle of a message larger than 64 KB, repeated for an hour; (d) 150 ms and 2 % loss while forcing `DUPLICATE_BLOCK`, `TIMEOUT` and `PERSISTENCE_FAILED` from the BN; (e) BN with a 1 MiB ceiling against 3 MB blocks; (f) with and without `TCP_NODELAY` on the CN client.
- **Oracle:** the backlog drains (unacked count monotonically decreasing after resume) instead of cycling timeout -> reconnect; no BN parse or decompress error; messaging and the subscriber see exactly one well-formed copy of each block; fraction of BN `EndOfStream` codes the CN received versus saw as a connection error; heap peak and GC pause on both sides (I7); proof-to-`BlockEnd` gap at the BN; reconnect rate decays for (e); I1 at the end. Gates T1-7 and the size decision in T1-10.

#### E10. Hostile-publisher suite against a BN serving honest CNs

- **Targets:** x-security-1 (H/pc), x-security-2 (H/pc), x-security-4 (H/pc), x-security-10 (M/pc), x-security-13 (L/pc), bn-server-runtime-3 (M/pc), bn-messaging-verify-persist-ack-3 (H/c), bn-backfill-recovery-1 (H/pc), bn-backfill-recovery-9 (M/pc), bn-publisher-handler-3 (M/pc).
- **Why here:** several high-severity findings, but with the port restricted to CN source addresses the realistic actor is a buggy or compromised CN, and E1 already covers the arbitration variants in-process. The scripts double as buggy-CN tests.
- **Topology:** 1 real BN at defaults, 4 honest publishers (real CNs, or the E7 client), one attacker client built on the BN simulator's gRPC stubs.
- **Scripts (5 min each):** (a) header-only claims for the next 50 blocks on 50 streams; (b) win the next block, send one empty or unknown `BlockItem` every 3 s; (c) N streams each sending a length prefix of `maxMessageSizeBytes` and one payload byte, and a small compressed message that inflates to gigabytes; (d) open a stream, never read, spam `AcknowledgeOnly`; (e) a live block with a one-signature `SignedRecordFileProof`, and a TSS-valid N+1 whose `previousBlockRootHash` does not match stored N; (f) 100 `EndStream(TOO_FAR_BEHIND, latest = 2^62)` per second; (g) a stub peer BN returning `TssData` with a random ledger id and a huge `validFromBlock` (only with `blockNodeSourcesPath` set); (h) inflate `nextExpectedBlock` with header claims, then force CN reconnects.
- **Oracle:** honest publishers keep receiving acks within 10 s (I4); `publisher_block_endofstream_sent` to honest handlers is zero; BN heap bounded and no pod restart (I7); (e) rejected with `BAD_BLOCK_PROOF`; (g) the BN keeps verifying genuine blocks; in (h) CN selection still reaches an in-range BN.
- **Red today:** (a), (b), (c), (e), (g). Gates T0-3, T0-7, T1-2, T1-5, T1-10.

#### E11. Proof starvation and signer faults

- **Targets:** gap-x-tss-proof-liveness-2 (M/pc), cn-block-buffer-3 (M/pc), gap-x-tss-proof-liveness-3 (M/c), gap-x-tss-proof-liveness-1 (M/pc), gap-x-tss-proof-liveness-4 (M/pc), cn-block-production-3 (M/pc), cn-block-production-4 (M/pc), gap-cn-iss-fatal-path-4 (L/pc), gap-cn-wrb-precutover-stream-4 (M/pc), gap-x-concurrency-2-2 (M/pc), cn-block-production-9 (L/pc).
- **Why low:** the halt variants need the non-default `writerMode=GRPC` and CN test hooks, and part of the surface is outside the CN-BN protocol. Sub-case (c) is the exception: it is default-mode and gates the T0-9 lost-key fix; run it early as a standalone HAPI test.
- **Topology:** 4-7 subprocess CNs, BN simulator or real BN, `BLOCKS` + `GRPC` with `maxInProgressBlocks=5`; repeat in `FILE_AND_GRPC` for resource growth.
- **Fault schedule:** (a) drop partial signatures from nodes holding half the weight for 12 s, then restart those nodes; (b) the same with `tss.useDeterministicHintsSignatures=true` and a 15 s delay; (c) delete `data/keys/tss/hints` on one node and restart, then on a second; (d) suppress aggregation for 30 min in `FILE_AND_GRPC`; (e) inject a state divergence on one node with state-signature gossip delayed more than 5 block periods; (f) WRB mode: suppress RSA signatures for one block on a majority.
- **Oracle:** block production resumes without intervention within a bound (I6); a lost-key node raises an alert and peers export rejected-partial-signature counts (I8); the diverged node reaches CATASTROPHIC_FAILURE and its publish stream closes; file descriptors, heap and pending-proof depth plateau (I7); the BN verifies the resulting indirect proofs.

#### E12. 72-hour randomised nemesis soak, including quiet windows

- **Targets:** bn-tests-9 (L/pc), cn-tests-11 (L/pc), x-safety-13 (M/pc), gap-x-quiescence-idle-windows-1 (M/pc), gap-x-quiescence-idle-windows-2/-3/-4/-10 (L/pc), cn-block-production-14 (L/u), gap-x-tss-proof-liveness-4 (M/pc), gap-cn-wrb-precutover-stream-8 (M/pc), gap-x-multi-ack-observer-mode-1/-2/-3/-5 (M/pc), gap-x-multi-ack-observer-mode-8 (L/pc), gap-x-ops-readiness-signals-1/-2/-3 (M/pc), cn-connection-manager-1 (M/pc), cn-connection-manager-8 (L/pc), cn-block-buffer-10 (L/pc).
- **Why last:** it finds what targeted tests do not (slow leaks, timer interplay over hours, fault combinations), but each failure is costly to diagnose and it pays only once E2-E6 give a clean baseline. Per the verifier of bn-tests-9, the CN repo already has a longevity pipeline; it never fails a BN and mutates BN storage from outside (cn-tests-11), so extend that run instead of building a second one.
- **Topology:** Solo 7 CN / 3 BN. Lane 1: the cutover configuration. Lane 2: `BLOCKS` + `GRPC`. Lane 3: `minAcksRequiredPerBlock=2` with a shared-primary priority layout (the rotated layout used by the existing multi-ack tests hides the observers' dependence on other CNs). Baseline 150 ms +/- 50 ms RTT and 1 % loss.
- **Nemesis:** every 10 min one fault drawn from {BN pod kill, BN graceful restart, CN restart, 30 s and 6 min CN-BN partition, one-way drop, latency spike, BN disk slow-down, `block-nodes.json` delete-recreate / symlink swap / one invalid entry, CN reconnect forced by partitioning it from peers}; 5 min heal. `streamResetPeriod=5m` on half the CNs.
- **Quiet-window phase (6 h):** `quiescence.enabled=true`, one transaction every 10 min, BN `idleConnectionTimeoutMinutes=1`; during a pause kill or black-hole the CN holding ACCEPT for the open block, then submit exactly one transaction.
- **Oracle:** I1-I4 checked every minute; I6; I7 (heap, threads, file descriptors, signing-attempt counts, BN tracking sets exported as gauges); I8 as a time-to-page log per injected fault for the CN and BN operator views separately. Zero custody or contiguity violations; zero exits from ACTIVE not explained by a 3-of-3 outage; the single wake-up block acked and served within 10 s with no further transaction; no connection closed for idleness.

### Order of work

1. Now, no infrastructure: E1 and E3, and E11(c) as a standalone test.
2. In parallel: E2.
3. Tier 0 exit criteria: E5 (default-mode leg), E6a first pass and E6b, E8 steps 1, 2 and 6.
4. Before any `writerMode=GRPC` decision: E4, E5 (`GRPC` leg), E7, E9, E11.
5. Standing: E10 as a regression suite, E12 continuously.

Not given a slot: micro-benchmarks (backfill throughput, TSS lock contention, double compression, worker poll latency), TLS proxy/ALPN and certificate-rotation tests, and dashboard or metric-name lint. They are measurements or conformance checks; the lint for gap-x-ops-readiness-signals-4 and -6 (both L/c) is a CI check worth adding with T0-8.
