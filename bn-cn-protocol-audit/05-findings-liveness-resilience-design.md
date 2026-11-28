## Liveness, resilience and design flaws

This section catalogues 89 findings (plus the duplicate reports merged into them) about what happens when something goes wrong on the CN->BN publish path: stalls, missing timeouts, recovery gaps, and design decisions that couple unrelated failure domains. Every finding carries its final severity and its verification status. Where a verifier corrected a finding, the corrected version is what is written here.

**Citation shorthand.** To keep citations readable, these prefixes are used throughout:

| Shorthand | Expands to |
|---|---|
| `BN:pub/` | `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/` |
| `BN:verif/` | `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/` |
| `CN:streaming/` | `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/` |
| `CN:app/` | `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/` |
| `CN:config/` | `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/` |

`LSPM` means `LiveStreamPublisherManager.java`. Third-party behaviour (Helidon, PBJ) was read from the sources in the local Gradle cache (Helidon 4.3.4, PBJ 0.14.0) unless stated; the BN pins Helidon 4.5.6 / PBJ 0.16.4 and the CN pins Helidon 4.5.4 / PBJ 0.16.2.

**Shared preconditions.** Many findings depend on the same few defaults, so they are stated once:

- **Back pressure exists only in "GRPC-only mode"**: `streamMode == BLOCKS && writerMode == GRPC` (CN:streaming/BlockStreamingBase.java:79-82). Defaults are `streamMode=BLOCKS`, `writerMode=FILE_AND_GRPC` (CN:config/BlockStreamConfig.java:42-46; `writerMode` is a node-local property). In the default mode a saturated buffer prunes unacked blocks instead of parking the handle thread. BN#4029 states back pressure will not be enabled at cutover, with bucket recovery as the safety net.
- **CN buffer** (CN:config/BlockBufferConfig.java:50-63): `maxBlocks=150` (about 5 minutes at `blockPeriod=2s`), `maxBytes=15g`, `workerInterval=1s`, `actionStageThreshold=50`, `recoveryThreshold=85`, `ackedBlocksToRetain=10`, `maxInProgressBlocks=5`, `minAcksRequiredPerBlock=1`, `isBufferPersistenceEnabled=true`. Open PR CN#28398 proposes `minAcksRequiredPerBlock=3`.
- **CN connection** (CN:config/BlockNodeConnectionConfig.java): monitor tick 200 ms, `globalCoolDownSeconds=10`, `basicNodeCoolDownSeconds=15`, `extendedNodeCoolDownSeconds=30`, `maxEndOfStreamsAllowed=5` per `endOfStreamTimeFrame=30s`, `highLatencyThreshold=30s` x 5 events, `blockNodeStatusTimeout=1s`, `connectionManagementTimeout=3s`, `grpcOverallTimeout=30s`, `streamResetPeriod=24h` (+30 min jitter), send timeout `2000 ms + 250 us/KB` capped at 30 s, 3 timeouts per 60 s.
- **BN publisher** (BN:pub/PublisherConfig.java:50-60): `publisherUnavailabilityTimeout=300`, `MaxFutureBlocksBeforeStalled=3` (min 3), `staleResendPruneBuffer=100`, `perHandlerMessageBudget=100`, `totalMessageBudgetPerInterval=1000`, `flowControlRefreshIntervalNanos=10 ms`, penalty after 15 full intervals for `30 s x penaltyCount`, `duplicateBlockSkipWindow=5`.

### Summary

| ID (also reported as) | Title | Repo | Severity | Status |
|---|---|---|---|---|
| bn-publisher-handler-1 (x-security-3, bn-publisher-manager-1, bn-server-runtime-1, x-concurrency-1) | Aggregate flow-control pause latches with >= 10 handlers | BN | high | partially-confirmed |
| cn-block-buffer-1 (x-liveness-1) | GRPC-only back pressure parks handling with no in-band escape | CN | high | partially-confirmed |
| x-security-4 (x-safety-4, spec-conformance-4, bn-publisher-handler-5, bn-publisher-manager-5, bn-tests-13, x-performance-4) | Block slots are released by block count, never by time | BN | high | partially-confirmed |
| bn-messaging-verify-persist-ack-1 (bn-messaging-verify-persist-ack-2, x-safety-2, bn-backfill-recovery-8) | Blocks written in place without fsync; restart trusts file names | BN | high | partially-confirmed |
| gap-cn-wrb-precutover-stream-5 | RSA address book is static once persisted; one stale key rejects the WRB | BN | high | partially-confirmed |
| bn-publisher-handler-3 (x-liveness-8, x-concurrency-7, bn-publisher-manager-10, x-performance-10) | Ack fan-out does blocking writes on the notification thread | BN | medium | partially-confirmed |
| cn-streaming-connection-1 (x-safety-1, x-security-6, cn-block-buffer-8, spec-conformance-5, x-performance-13) | CN accepts any ack number, ignores the root hash | CN | medium | partially-confirmed |
| x-safety-12 | minAcks=1: one BN's word decides custody | both | medium | partially-confirmed |
| bn-publisher-handler-4 (bn-publisher-manager-6, spec-conformance-1, x-safety-7, x-lifecycle-upgrade-7, bn-messaging-verify-persist-ack-6) | BN ack watermark is not gap-free but CN treats it as cumulative | both | medium | partially-confirmed |
| cn-streaming-connection-2 (cn-transport-1, x-liveness-3, x-performance-9) | No ack or receive deadline on the streaming connection | CN | medium | partially-confirmed |
| cn-streaming-connection-7 (cn-connection-manager-5, x-concurrency-5) | Worker catches only Exception; stall check only logs | CN | medium | partially-confirmed |
| cn-block-buffer-2 (x-liveness-2, x-safety-3, x-lifecycle-upgrade-3, x-security-7, cn-block-production-5) | Default mode prunes unacked blocks after 150; no disk fallback | CN | medium | partially-confirmed |
| cn-block-buffer-3 (x-liveness-4, cn-block-production-7) | In-progress-block back pressure can deadlock with handle-time signatures | CN | medium | partially-confirmed |
| gap-x-tss-proof-liveness-2 | Five unproven blocks park every node; signers never re-sign | CN | medium | partially-confirmed |
| cn-block-buffer-5 (x-lifecycle-upgrade-8, x-safety-9) | A hole in the buffer makes the worker idle indefinitely | CN | medium | partially-confirmed |
| cn-block-production-4 | Any path that leaves a BlockState unclosed stalls the stream | both | medium | partially-confirmed |
| cn-block-buffer-7 (x-safety-8, x-lifecycle-upgrade-12) | Buffer snapshot is non-atomic, unsynced, unchecksummed | CN | medium | confirmed |
| x-safety-11 (x-lifecycle-upgrade-14) | Freeze block can cross an upgrade unacknowledged | CN | medium | confirmed |
| cn-connection-manager-1 (x-lifecycle-upgrade-6) | Config watcher exit wipes the BN configuration | CN | medium | partially-confirmed |
| cn-connection-manager-2 (x-liveness-9) | Fixed, un-jittered cool-downs synchronise reconnects | CN | medium | partially-confirmed |
| x-performance-1 (cn-transport-3) | Send timeout assumes ~6.4 Mbit/s; slow links flap | CN | medium | partially-confirmed |
| bn-publisher-handler-9 (bn-tests-4) | EndOfStream relies on a 10 ms delay before a hard close; code semantics differ | both | medium | confirmed |
| bn-publisher-manager-3 (bn-messaging-verify-persist-ack-4, x-safety-5) | Any provider's failure ends every publisher with PERSISTENCE_FAILED | BN | medium | partially-confirmed |
| gap-bn-optional-plugins-ack-path-1 | cloud-storage-expanded: S3 outage > 60 s ejects all CNs | BN | medium | partially-confirmed |
| gap-bn-optional-plugins-ack-path-2 | cloud-storage-archive: one failed part upload ejects all CNs | BN | medium | partially-confirmed |
| spec-conformance-3 (x-lifecycle-upgrade-2) | No version or capability negotiation | both | medium | partially-confirmed |
| x-safety-6 | A block that BNs refuse has no escape path | both | medium | partially-confirmed |
| bn-messaging-verify-persist-ack-5 (bn-publisher-manager-7, x-liveness-7, x-performance-5) | No back pressure from persistence to ingest; unbounded forwarder queue | BN | medium | partially-confirmed |
| bn-server-runtime-4 (x-lifecycle-upgrade-13) | Internal shutdown closes sockets before EndOfStream; no drain | BN | medium | confirmed |
| bn-server-runtime-2 | No graceful shutdown on SIGTERM | BN | medium | partially-confirmed |
| x-liveness-10 (x-security-9) | ResendBlock has no rate limit | CN | medium | partially-confirmed |
| cn-block-buffer-4 (bn-backfill-recovery-4) | Acked blocks retained for only 10 blocks | CN | medium | partially-confirmed |
| cn-connection-manager-3 | Config change / reset / saturation moves the stream to another BN, then flaps back | CN | medium | confirmed |
| cn-connection-manager-7 | One active stream, cold failover, sequential probing | CN | medium | confirmed |
| cn-block-production-2 | A local file I/O error poisons the block pipeline | CN | medium | partially-confirmed |
| cn-block-production-3 | Pending-proof queue is unbounded | CN | medium | partially-confirmed |
| cn-tests-4 | Untested restart with a saturated persisted buffer in GRPC mode | CN | medium | partially-confirmed |
| bn-messaging-verify-persist-ack-8 | Verification overload becomes evictions and resends | BN | medium | partially-confirmed |
| bn-backfill-recovery-2 | Fresh BN: historical backfill block sets the ordering baseline | BN | medium | partially-confirmed |
| bn-backfill-recovery-3 | Live tail wedges when the next contiguous block is unobtainable | BN | medium | partially-confirmed |
| bn-backfill-recovery-6 | Slow-but-progressing peer is never penalised | BN | medium | confirmed |
| bn-server-runtime-6 | Dead CN connections are not detected; shared connection budget | BN | medium | partially-confirmed |
| bn-server-runtime-8 | serverStatus throttle is keyed by remote IP | both | medium | confirmed |
| x-lifecycle-upgrade-10 | Cutover overwrite is not bound to an upgrade boundary | CN | medium | partially-confirmed |
| gap-cn-wrb-precutover-stream-1 | WRBs have no durable sink on the CN | CN | medium | partially-confirmed |
| gap-cn-wrb-precutover-stream-2 | WRB chain values rest on jumpstart config and a 10-block vote | both | medium | partially-confirmed |
| gap-cn-wrb-precutover-stream-3 | Post-cutover BOTH mode keeps streaming WRBs | both | medium | partially-confirmed |
| gap-cn-wrb-precutover-stream-4 | A WRB whose signature list does not complete has no exit | CN | medium | partially-confirmed |
| gap-x-concurrency-2-2 | WRB blocks have no ordering and no rescue | CN | medium | partially-confirmed |
| gap-x-multi-ack-observer-mode-1 | minAcks > 1 is a hard liveness cliff | CN | medium | partially-confirmed |
| gap-x-multi-ack-observer-mode-2 | Quorum depends on someone else feeding the observed BNs | both | medium | partially-confirmed |
| gap-x-multi-ack-observer-mode-3 | Streamed-to BN is not part of the quorum | CN | medium | partially-confirmed |
| gap-x-multi-ack-observer-mode-6 | Observer mode multiplies BN handler fan-in | BN | medium | partially-confirmed |
| gap-x-quiescence-idle-windows-1 | Abandoned block is recovered only by later block completions | both | medium | partially-confirmed |
| gap-x-tss-proof-liveness-1 | Signing margin can be far smaller than the consensus margin | CN | medium | partially-confirmed |
| gap-x-tss-proof-liveness-3 | Lost hinTS key is silently replaced | CN | medium | confirmed |
| gap-x-tss-proof-liveness-4 | Signing attempts have no lifecycle | CN | medium | partially-confirmed |
| gap-x-tss-proof-liveness-5 | BN accepts blocks while holding no ledger id | BN | medium | partially-confirmed |
| gap-cn-iss-fatal-path-1 | After a network rollback the BN keeps the abandoned fork | both | medium | partially-confirmed |
| gap-cn-iss-fatal-path-3 | An unprovable publisher is never fenced | both | medium | partially-confirmed |
| gap-bn-optional-plugins-ack-path-3 | storedBlocks is grow-only and seeds the ack watermark | BN | medium | partially-confirmed |
| gap-bn-optional-plugins-ack-path-6 | Cloud uploads have no repair path | BN | medium | partially-confirmed |
| gap-bn-optional-plugins-ack-path-7 | Unbounded block retention in the cloud plugins | BN | medium | confirmed |
| cn-streaming-connection-6 (bn-publisher-handler-10, spec-conformance-11) | Deterministic rejections are classed as transient | both | low | partially-confirmed |
| bn-publisher-handler-6 (x-liveness-6, spec-conformance-9, bn-server-runtime-7, x-security-11, bn-publisher-manager-11) | Flow control by thread parking; penalty vs send timeout mismatch | both | low | partially-confirmed |
| bn-messaging-verify-persist-ack-7 (x-security-8) | Unverified blocks reach live subscribers; corrected resend is skipped | BN | low | partially-confirmed |
| bn-publisher-manager-8 (spec-conformance-7) | Unsuppliable resend entry ejects publishers | both | low | partially-confirmed |
| cn-streaming-connection-5 | Manager learns of a close only after blocking teardown | CN | low | partially-confirmed |
| cn-block-production-6 | Block files are not crash-safe; marker reused after replay | CN | low | partially-confirmed |
| cn-block-production-10 | A block cannot close while the signer is not ready | CN | low | partially-confirmed |
| cn-transport-6 | TLS client offers no ALPN and sends `:scheme http` | CN | low | partially-confirmed |
| gap-cn-wrb-precutover-stream-9 | CN never checks WRB bytes against the signed hash | CN | low | partially-confirmed |
| gap-cn-wrb-precutover-stream-11 | A WRB is one unsplittable item | both | low | partially-confirmed |
| gap-x-multi-ack-observer-mode-4 | Observer failure handling: no EndOfStream limit, shared cool-down | CN | low | partially-confirmed |
| gap-x-multi-ack-observer-mode-7 | Ack-source identity is a literal string; watermark never lowered | CN | low | partially-confirmed |
| gap-x-quiescence-idle-windows-2 | BN idle reaper closes publish streams after 120 min | both | low | partially-confirmed |
| gap-x-quiescence-idle-windows-3 | No idle or quiescence signal in the publish protocol | both | low | partially-confirmed |
| gap-cn-iss-fatal-path-4 | Back pressure can park a diverged node before ISS detection | CN | low | partially-confirmed |
| gap-cn-iss-fatal-path-5 | BN shutdown at CATASTROPHIC_FAILURE sits behind unbounded steps | CN | low | partially-confirmed |
| gap-bn-optional-plugins-ack-path-4 | A cloud upload success triggers a full acknowledgement | BN | low | partially-confirmed |
| gap-x-concurrency-2-4 | streamWrappedRecordBlocks read live by one producer, cached by the other | CN | low | partially-confirmed |
| cn-block-production-14 | BEHIND and reconnect abandon open and pending writers | CN | low | unverified |
| cn-transport-10 | Status probe is a fresh connection with a 1 s budget | CN | low | unverified |
| cn-transport-11 | Only the first DNS address is tried | CN | low | unverified |
| bn-publisher-manager-12 | Publisher ended with TIMEOUT when its block persists from another source | BN | low | unverified |
| bn-backfill-recovery-11 | No coordination between live stream, backfill and bucket download | BN | low | unverified |
| x-concurrency-10 | Monitor and worker loops re-assert the interrupt flag | CN | low | unverified |
| gap-x-quiescence-idle-windows-7 | Keep-alive is a side effect of the PBJ read timeout | CN | low | unverified |
| gap-x-tss-proof-liveness-7 | Construction handoff window abandons or delays proofs | CN | low | unverified |

### High severity

#### bn-publisher-handler-1 — Aggregate flow-control pause latches with >= 10 connected handlers

**High · partially-confirmed · BN** · also reported as x-security-3, bn-publisher-manager-1, bn-server-runtime-1, x-concurrency-1

**What the code does.** `refreshFlowControl` runs every 10 ms (`scheduleAtFixedRate`, BN:pub/LiveStreamPublisherManager.java:1343). It derives consumption from the *residual* budget, not from a per-interval counter: `totalConsumed = sum(min(perHandlerBudget, max(0, perHandlerBudget - budget)))` (BN:pub/LiveStreamPublisherManager.java:1410-1441). If that reaches `totalMessageBudgetPerInterval` it zeroes every positive budget and returns before the only refill code (BN:pub/LiveStreamPublisherManager.java:1444-1483). On the next tick every handler is at <= 0 and so counts as a full 100, giving `100 x N`. With defaults (100 per handler, 1000 total; BN:pub/PublisherConfig.java:53-55):

- with fewer than 10 handlers the limit can never trip (maximum 900);
- with 10 or more it trips again on every later tick, so no budget is ever refilled.

Penalised handlers (budget -1) and handlers in the shutdown delay (`Long.MIN_VALUE`, BN:pub/PublisherHandler.java:402) also count as 100. `PublisherHandler.onNext` loops on `parkNanos` while the budget is <= 0 with no deadline (BN:pub/PublisherHandler.java:232-241). The only other budget writers are the constructor (:186), `clearMessageBudget` (:287) and `shutdown()` setting 1 (:963). There is no cross-validation between the two config values. `refreshFlowControlSafely` (PR #3919) only keeps the task alive. The ops doc describes the intent as withholding "until the next interval" (BN:docs/block-node/configuration.md:380), so the permanent hold is a bug, not design. The only test uses 2 handlers and asserts clearing and the metric, not recovery (BN:block-node/stream-publisher/src/test/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManagerFlowControlTest.java:180-209).

**Verifier corrections.**

- The latch is not unconditionally permanent. It holds while at least 10 handlers remain in the map. A client `RST_STREAM` is handled on the Helidon connection thread and reaches `onComplete -> shutdown -> removeHandler`, unless that thread is itself blocked in `put()` on the stream's full 32-frame inbound queue. Idle handlers are removed normally. If honest CNs time out and leave, the count can fall below 10 and the next tick refills everyone. (Helidon/PBJ threading was read at 4.3.4 / 0.14.0, not the pinned versions.)
- The first trip is hard to reach with honest traffic: it needs about 10 handlers each processing 100 `onNext` calls inside one 10 ms tick, against a steady-state CN rate of tens of requests per second. A correlated catch-up burst or a stalled refresh task could do it; that was not demonstrated.
- The hostile trigger is deterministic: 10 streams each sending 100 small messages, then held open. The publisher service is `ThrottleExempt` (BN:pub/StreamPublisherPlugin.java:47-51) and unauthenticated.

**Failure scenario.** A client opens 10 publish streams, sends 100 tiny `PublishStreamRequest`s on each and keeps them open. Every later tick sees `10 x 100 >= 1000`. No publisher message is processed again on that BN: no acks, HTTP/2 windows close, CN sends time out. New connections get an initial 100 and are zeroed at the next tick.

**Impact.** A per-BN ingest outage that lasts while the handler count stays >= 10; remotely triggerable by anyone who can reach the publish port. It becomes network-relevant only if every BN a CN can reach is hit at once. Observer mode (gap-x-multi-ack-observer-mode-6) would make >= 10 handlers the normal state on every BN.

**Recommendation.** Make the aggregate hold last exactly one interval: track consumption with a counter reset each tick, or always refill on the tick after a pause. Exclude parked, penalised and shutting-down handlers from `totalConsumed`. Bound the time a handler may park in `onNext`, after which it ends the stream and releases its block. Validate `totalMessageBudgetPerInterval` against `perHandlerMessageBudget`. Interim operator workaround: set `PRODUCER_TOTAL_MESSAGE_BUDGET_PER_INTERVAL` above 100 x the maximum expected connection count (`@Min(10)`, no max). Alert on `publisher_flow_control_aggregate_pauses` (it climbs about 100 per second while latched).

**How to test.** Default config, 12 publisher streams, 100 tiny requests on each within 10 ms, then one valid block from a 13th stream. Assert the aggregate-pause counter stops increasing and the block is acknowledged. Add a unit test with `handlers x perHandlerBudget >= totalBudget` asserting budgets recover on the following refresh.

#### cn-block-buffer-1 — GRPC-only back pressure parks round handling with a 5-minute budget and no in-band escape

**High · partially-confirmed · CN** · also reported as x-liveness-1

**What the code does.** In GRPC-only mode (see shared preconditions; not the default), unacked blocks are never pruned (CN:streaming/BlockBufferService.java:958). The buffer is saturated when unacked blocks reach `maxBlocks` (150), unacked bytes reach 15g, or in-progress blocks reach 5 (CN:streaming/BlockBufferSaturationInfo.java:37-40, 60-62). The 1 s worker then installs an uncompleted future, and `HandleWorkflow.handleRound` blocks in `cf.get()` with no timeout as its first statement (CN:app/workflows/handle/HandleWorkflow.java:319; CN:streaming/BlockBufferService.java:722-746). Release requires saturation at or below 85% (CN:streaming/BlockBufferService.java:1297-1319). A parked handler makes the platform unhealthy and `PlatformHealthRule` stops event creation after `maximumPermissibleUnhealthyDuration=1s` (CN:platform-sdk/consensus-event-creator-impl/src/main/java/org/hiero/consensus/event/creator/impl/rules/PlatformHealthRule.java:36-42). No transaction is exempt, so freeze and network-property updates cannot be handled either. Closed unacked blocks are persisted on every state save and at shutdown and reloaded as unacked (CN:streaming/BlockBufferService.java:751-810, 857-886), so a restart with the same config re-enters back pressure on the first worker tick, about 1 s after start.

**Verifier corrections.**

- `writerMode` is a `@NodeProperty`, so a file-121 update could never have changed it. `streamMode`, `maxBlocks` and `minAcksRequiredPerBlock` are network properties and are blocked as claimed.
- The early return in `disableBackPressureIfRecovered` when back pressure is no longer configured (:1298-1301) is not independently reachable at runtime; it is hygiene.
- The budget can be much shorter than 5 minutes: five unproven blocks also saturate (see cn-block-buffer-3).
- Exits that need no state deletion exist: any BN acking enough blocks, including after repointing the hot-reloaded `block-nodes.json` at a working BN; or a restart with node-local `writerMode=FILE_AND_GRPC`, after which the reloaded unacked blocks are prunable. Deleting the buffer directory also works.

**Failure scenario.** Mainnet runs GRPC-only mode. A correlated BN-side problem (bad BN release rejecting proofs, expired TLS certificates, a shared-region outage) stops acks to more than 1/3 of stake. About 5 minutes later those CNs stop handling rounds. Governance cannot ship a fix through the network, because freeze and property-update transactions need rounds to be handled; each operator must act out of band. With `minAcksRequiredPerBlock` above 1, losing a single BN per CN is enough (gap-x-multi-ack-observer-mode-1).

**Impact.** Network-halt risk with per-operator manual recovery, conditional on enabling GRPC-only mode across more than 1/3 of stake. The halt is documented as intended (CN:hedera-node/docs/design/app/blocks/BlockBufferService.md:44-53), but nothing bounds it. Treat it as a blocker for enabling GRPC-only mode, not for the `streamMode=BLOCKS` cutover itself. Related tracked issues: CN#27620 / BN#3772 (ack deadlock after a full outage, which makes the stall permanent even after BNs return), CN#26611, CN#27644, BN#4081. None covers the untimed wait, the missing privileged-transaction exemption or a disk-spill budget.

**Recommendation.** Decide explicitly whether halt-on-no-BN is the mainnet posture. If it is, give it a budget in hours by spilling unacked blocks to a disk-backed segment log the streamer can read. Independently: exempt privileged transactions (freeze, file 121/122) or add an operator release signal; replace the unbounded `cf.get()` with a bounded wait plus loud alerting; make release honour a config that no longer enables back pressure.

**How to test.** Soak a >= 7-node network in GRPC-only mode. Black-hole acks on all BNs for 10 minutes. Measure time to the first blocked handle thread, whether a freeze submitted at minute 4 executes, behaviour after restarting one CN while saturated, and recovery time once acks resume.

#### x-security-4 — Block slots are released only by block-count events, never by time

**High · partially-confirmed · BN** · also reported as x-safety-4, spec-conformance-4, bn-publisher-handler-5, bn-publisher-manager-5, bn-tests-13, x-performance-4

**What the code does.** A header whose number equals `nextUnstreamedBlockNumber` wins ACCEPT by a single CAS (`n -> n+1`), with no content check, no publisher identity and no bound on `nextUnstreamed - lastPersisted` (BN:pub/LiveStreamPublisherManager.java:1099-1130, 1220-1228). Every other publisher offering `n` gets SKIP. Nothing ties the number to a block that exists, so future numbers can be claimed. `checkForStalledHandlers` has exactly two call sites, `endOfBlock` (:342) and a successful `handlePersisted` (:592), and its rule is `completedBlockNumber > candidate + MaxFutureBlocksBeforeStalled` (:836-864; default and minimum 3). The scheduled executor is used only for the zero-handler unavailability timeout (:940-946), the flow-control refresh and the handler shutdown delay; `currentStreamingBlockHeaderReceivedTime` feeds a metric only. The forwarder stays on the lowest in-flight block while its queue exists (:1609-1630), and acks are clamped below any in-flight or to-resend block (:715-728). Limits: 1000 connections x 100 concurrent streams (BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:45-47); idle reaper 120 minutes. The operator FAQ states there is no built-in authentication and none is planned (BN:docs/block-node/faq/operator-faq.md:116-130).

A slot is released by exactly three things: another handler's `endOfBlock` more than 3 ahead, a successful persisted notification for that or a sufficiently later block (e.g. backfill), or the holder's own stream ending or erroring (`blockIsEnding` schedules a resend).

**Verifier corrections.**

- One stream holds at most one slot; a second header on the same stream ends the first block (BN:pub/PublisherHandler.java:558-566). The attack needs K streams.
- The benign half-open case is bounded, not a freeze: another or reconnecting publisher gets SKIP for `n`, wins `n+1..n+4`, and `endOfBlock(n+4)` evicts the dead holder and returns RESEND `n`. Cost: at least 4 block periods of withheld acks plus a full resend. It is indefinite only when a sole publisher stays connected and silent.
- Resend-slot squatting is evicted by the next `endOfBlock` from anyone (:855-861), though the squatter can re-race.

**Failure scenarios.**

- *Hostile (high):* a client holds K silent streams and pre-claims header-only slots ahead of the live tip. Every honest header is answered with SkipBlock, no block ever completes, stall detection never runs, and that BN sends no acks until backfill from a healthy peer persists the blocks or the streams drop.
- *Single-slot variant (medium):* claim only the next block and go silent; honest CNs must complete 4 later blocks (about 8 s) before the squatter gets TIMEOUT. Repeat on reconnect.
- *Benign (medium):* a CN wins a slot and loses its WAN path without FIN/RST. Same 4-block-period delay plus resend. In catch-up the block-count rule also misfires: a slower publisher holding N is declared stalled as soon as a faster one pushes four buffered blocks.

**Impact.** A sustained per-BN ingest and ack freeze for any party that can reach the publish port, or for a buggy or compromised allow-listed CN. The documented control is network allow-listing of port 40984 (BN:docs/block-node/operations/network-ports-and-protocols.md:243); neither the chart (`loadBalancerSourceRanges: []`, BN:charts/block-node-server/values.yaml:64) nor the code enforces it. Not tracked; nearest are BN#1840, BN#3436, BN#3995/#3996.

**Recommendation.** Add a wall-clock deadline per owned slot (no bytes for about 2 block periods, or header-to-BlockEnd above N block periods), enforced by the scheduled executor. Bound `nextUnstreamed - lastPersisted` and answer further claims with SKIP/Behind. Consider accepting a second concurrent copy of the same block (first complete verified copy wins) instead of exclusive ownership on header receipt. Require publisher identity so one node holds one slot.

**How to test.** One simulated publisher sends only headers for the next 50 blocks on 50 streams and stays connected while 4 honest publishers stream; assert time-to-first-ack is bounded. Separately, `iptables DROP` a CN right after its header is accepted and measure ack delay for the others. `testNoStallWithSingleHandler` (LiveStreamPublisherManagerTest.java:3575) currently asserts the opposite for the single-handler case.

#### bn-messaging-verify-persist-ack-1 — Blocks are written in place with no fsync or atomic rename, and restart trusts file names

**High · partially-confirmed · BN** · also reported as bn-messaging-verify-persist-ack-2, x-safety-2, bn-backfill-recovery-8

**What the code does.** `writeBlockOrFail` opens the final path with `Files.newOutputStream` (create/truncate), wraps it in zstd and a 16 KiB buffer, then writes, flushes and closes; on `IOException` it returns false and leaves the partial file (BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileRecentPlugin.java:434-454). Historic staging is identical (BN:block-node/blocks-file-historic/src/main/java/org/hiero/block/node/blocks/files/historic/BlockFileHistoricPlugin.java:447-462). A grep of non-test BN code for `force(`, `DSYNC`, `ATOMIC_MOVE`, `addShutdownHook` finds only the app-state JSON file. `PersistedNotification(succeeded=true)` is sent as soon as `close()` returns (BlockFileRecentPlugin.java:396-401) and `handlePersisted` turns it into the acknowledgement (BN:pub/LiveStreamPublisherManager.java:586-634). So an acked block may exist only in the page cache of one volume, although the proto and the handler javadoc say acked blocks are persisted.

At start the recent tier adds every file ending in the block extension to `availableBlocks`; only `Files.size` is read (BlockFileRecentPlugin.java:182-197, 567-572). That feeds `storedBlocks`, which is add-only (BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:471-491). The publisher manager seeds `lastPersistedBlockNumber` from its last range end (BN:pub/LiveStreamPublisherManager.java:905-915) and verification seeds `lastVerifiedBlock` the same way. A header at or below that watermark gets SKIP_AND_ACK within `duplicateBlockSkipWindow=5` (:1114-1122), acked with an empty root hash after a restart (:280-283). The CN prunes on one ack and never reads the hash (CN:config/BlockBufferConfig.java:60-62). Reads return raw bytes for `ZSTD_PROTOBUF` and null for parsed formats (BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileBlockAccessor.java:118-140). A second verified copy of the same block (resend, backfill, bucket) truncates the same file in place.

**Verifier corrections.**

- The realistic trigger is not a process kill mid-write (a millisecond window per block; a kill does not lose completed unsynced writes). It is a host, kernel or power failure or loss of the volume, where many seconds of acknowledged blocks can be empty or truncated while their names survive. A disk-full partial write is also adopted by name on the next restart.
- "The block exists nowhere else" is not supported. Every CN produces the same block and streams it to its own BNs, and in the default `FILE_AND_GRPC` mode the CN keeps a local file. Network-wide loss needs correlated BN failures or a single-BN topology combined with GRPC-only mode.
- Unverified sub-claims: that `messaging.stop()` interrupts an in-progress write, and that a corrupt staging copy is baked into a zip.

**Failure scenario.** A BN host loses power. On restart several `<N>.blk.zstd` files are zero-length or truncated. The BN lists them as available, sets `lastPersisted` to the highest name, acks or skips reconnecting CNs past them, and never backfills them because gap detection treats them as present.

**Impact.** A silent, permanent corrupt block or hole on that BN that needs manual repair, and an ack that overstates durability. Bucket recovery (BN#4029) does not help because the block is not seen as missing. Adjacent tracked issues: BN#3249, BN#3240; the missing fsync/rename and startup content validation are untracked.

**Recommendation.** Write to a temp name, `FileChannel.force(true)`, `ATOMIC_MOVE`, fsync the directory, and only then publish `PersistedNotification`. Delete partial files on failure. At startup validate at least the newest K blocks per provider (decompress, parse, recompute root hash) before reporting ranges. Persist a small durable high-watermark record (number + root hash) instead of deriving `lastPersisted` from names. One fsync per block is cheap at a 2 s cadence.

**How to test.** With a simulator streaming, SIGKILL the BN at random offsets, fill the data volume to ENOSPC mid-block, and run a power-cut test (dm-flakey / dm-log-writes). After each restart read back every block reported in `serverStatus` and recompute its root hash; assert nothing the BN acknowledged or advertises is unreadable.

#### gap-cn-wrb-precutover-stream-5 — BN RSA address book is static once persisted, and one stale key rejects the whole WRB

**High · partially-confirmed · BN**

**What the code does.** The CN signs wrapped record blocks (WRBs) with RSA keys taken from the active roster's gossip CA certificates, initialised once per restart (CN:app/hints/impl/RsaContext.java:74-88; CN:app/Hedera.java:1598-1601). The BN resolves keys from a `RangedAddressBookHistory`. `RsaRosterBootstrapPlugin.start()` returns immediately when a history is already loaded, creating no executor, so there is no refresh for the life of the process (BN:block-node/roster-bootstrap-rsa/src/main/java/org/hiero/block/node/roster/bootstrap/rsa/RsaRosterBootstrapPlugin.java:183-194). The verifier skips signatures from unknown node ids but returns `BAD_BLOCK_PROOF` on the first known-node signature that fails, and otherwise accepts on `validCount > 0` with no weight evaluation (BN:verif/verifier/RSAProofVerifier.java:146-200, 211). Keys come only from `getAddressBookForBlock` with no refresh on failure (BN:verif/VerificationDataProvider.java:91-106). Each CN builds its own signature list (all signatures present when accumulated weight exceeds `totalWeight / tss.signingThresholdDivisor`, sorted by node id).

**Verifier corrections.**

- Exposure is wider than reported. Every accepted history, including one fetched from the mirror node or a peer, is persisted to `app.state.rsaBootstrapFilePath`, the same file the startup loader reads (ApplicationStateFacilityPlugin.java:460-465, 621-628, 711-725). So any BN stops refreshing after its first restart. Only a BN that has never restarted since its first fetch keeps the 60 s poll. (Assumes the application-state directory is persistent.)
- This is drift from the design, not an operator-concern decision: `bootstrap-roster-plugin.md` states (and ticks as an acceptance criterion at :757) that periodic refresh runs even when a bootstrap file exists, and specifies a supermajority threshold (BN:docs/design/wrb-streaming/bootstrap-roster-plugin.md:63, 428-429, 498-511).
- The CN threshold divisor may be 2 or 3, so "over half the weight" is not guaranteed.
- The trigger is narrower: only a gossip certificate rotation for an existing node id. Additions and removals are harmless (unknown ids are skipped) and node ids are not reused.
- Recovery is easier than stated: delete the persisted file and restart with a mirror URL or peer source; no hand-computed era boundary is needed.

**Failure scenario.** During the WRB phase an upgrade activates a rotated gossip certificate for node 7. Every restarted BN still maps node 7 to the old key in its open-ended last era. Every WRB whose list includes node 7's signature, from every CN, fails with `BAD_BLOCK_PROOF` from the first block after the upgrade until an operator intervenes. All such BNs are hit at the same block.

**Impact.** Most BNs stop accepting live WRBs simultaneously. No block is lost (the record stream is still authoritative in the WRB phase and BNs can backfill afterwards). Rotation is infrequent and scheduled. The CN-side reaction to `BAD_BLOCK_PROOF` was not traced under this finding (see cn-streaming-connection-6). Untracked; `@todo(2808)` and #2562 are adjacent only.

**Recommendation.** Evaluate the proof by weight: ignore signatures that do not verify and accept when valid weight for the era exceeds the threshold. Keep refreshing the history when it was loaded from a file, and re-check for a newer history when a known-node signature fails before rejecting. Longer term, derive roster changes from the stream.

**How to test.** A real BN with a file-loaded history; the CN network performs a gossip-certificate rotation at an upgrade with WRB streaming on. Assert the BN keeps verifying across the upgrade with no operator action.

### Medium severity

#### bn-publisher-handler-3 — Acks and EndOfStream are blocking socket writes on the notification thread

**Medium · partially-confirmed · BN** · also reported as x-liveness-8, x-concurrency-7, bn-publisher-manager-10, x-performance-10. The two verification passes disagreed (medium vs high); medium is the final rating, high applies if the publish port is reachable by untrusted clients.

**What the code does.** `handlePersisted` sends the ack with `handlers.values().parallelStream().unordered().forEach(sendAcknowledgement)` and joins before returning, on the manager's notification thread plus the JVM-wide common ForkJoinPool (BN:pub/LiveStreamPublisherManager.java:628-632); `endAllHandlersAndClearTracking` does the same for EndOfStream (:679-683). `sendResponse` calls `replies.onNext` synchronously, with no outbound queue, deadline or slow-consumer eviction (BN:pub/PublisherHandler.java:778-805). In PBJ/Helidon that is a direct HTTP/2 DATA write: `server.writeQueueLength` applies to HTTP/1.1 only (stated in the `ServerConfig` javadoc). Every `AcknowledgeOnly(n <= latestAcked)` produces an immediate ack on the handler's own thread with no rate limit beyond the message budget (BN:pub/PublisherHandler.java:484-523). The publisher manager is a gating consumer of the 32-slot notification ring (BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/MessagingConfig.java:44).

**Verifier corrections.**

- An exhausted HTTP/2 window is the bounded case. `blockTillUpdate` throws after `server.http2.flowControlTimeout` (10 s; BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/WebServerHttp2Config.java:26), `sendResponse` returns false, and the handler is shut down and removed. Cost: one stall of about 10 s for all publishers, then eviction. Not "10 s per ack".
- The unbounded case is a full TCP send buffer with an open HTTP/2 window: the write blocks under the per-connection writer lock with no timeout, and the peer kernel keeps answering zero-window probes.
- The benign variant is improbable. Acks are tens of bytes every ~2 s; a frozen or black-holed CN would normally hit TCP retransmission timeout or the 10 s flow-control path long before buffers fill.

**Failure scenario.** A client advertises a large HTTP/2 window, keeps a tiny TCP receive buffer, never reads, and loops `AcknowledgeOnly(0)`. Its handler thread blocks in `socket.write` holding the writer lock. The next `handlePersisted` fan-out blocks on that handler, the join never returns, no CN on this BN receives further acks, and once 32 notifications queue the verification-to-persistence path stalls for the whole node.

**Impact.** Single-connection DoS of one BN's ack path; ack latency for every CN is the maximum over all publishers even in the benign case. CNs can fail over. Untracked; adjacent BN#3615/#3612, BN#1840, BN#3996.

**Recommendation.** Give each handler a small bounded outbound mailbox drained by its own virtual thread, coalescing acks to the latest. Enforce a write deadline and close consumers that miss it. Do not use the common pool for blocking I/O. Answer `AcknowledgeOnly` at most once per new ack value.

**How to test.** One publisher connection with `SO_RCVBUF=4k` that never reads and spams `AcknowledgeOnly`, or `tc`/iptables DROP on one CN's return path, while others stream. Measure ack latency for healthy publishers and `messaging_notification_queue_percent_used`.

#### cn-streaming-connection-1, x-safety-12 — The CN accepts any acknowledged block number, ignores the root hash, and one BN's ack decides custody

**Medium · partially-confirmed · CN (x-safety-12: both)** · cn-streaming-connection-1 also reported as x-safety-1, x-security-6, cn-block-buffer-8, spec-conformance-5, x-performance-13. One pass confirmed cn-streaming-connection-1 at high; the reachability pass lowered it to medium, which stands.

**What the code does.** `handleAcknowledgement` passes `acknowledgement.blockNumber()` straight to `BlockBufferService.acknowledgeBlock` (CN:streaming/BlockNodeStreamingConnection.java:204-207, 278-320). That sets the per-endpoint watermark to `max(current, n)` and, with `minAcksRequiredPerBlock=1`, takes the fast path to `highestAckedBlockNumber = max(current, n)` (CN:streaming/BlockBufferService.java:531-549, 614-642). There is no upper bound and no hash comparison: `block_root_hash` (proto field 2, which the BN populates at BN:pub/PublisherHandler.java:312-315) is not referenced anywhere in the CN streaming package. `EndOfStream.block_number` is fed through the same path for every status code before any code-specific handling (:341), and observer connections do the same for acks and EndOfStream (CN:streaming/BlockNodeObservingConnection.java:100-115, 139-142). An ack above the streaming block also moves that connection's cursor to `n+1`. The watermark is reset only by `shutdown()` (:240). It gates pruning (`isAcked = n <= highestAcked`, kept for 10 blocks; :900-957), saturation accounting, the persistence snapshot (:871) and the freeze-round wait (`acknowledgedThroughFuture`, :470-472; used at CN:app/Hedera.java:1894).

With `k > 1` (x-safety-12) the CN still streams to one BN; the other acks come from observing connections to BNs that got the block elsewhere, counted by number only (CN:streaming/BlockNodeConnectionManager.java:678-688, 918-1000). An observer's EndOfStream also counts as an ack.

**Verifier corrections.**

- Accepting acks above the locally produced block is intentional (jump-ahead for a lagging CN), so a bound must allow for peers being ahead.
- At defaults (`FILE_AND_GRPC`) blocks stay on the CN's disk; the outcome is silent loss of streaming delivery and buffer protection, not block loss. Back pressure is disabled only in GRPC-only mode.
- The cursor jump is per connection and only from a `BlockAcknowledgement`; an observer BN can poison the watermark but cannot stop streaming to an honest active BN.
- "Saturation never rises" holds for the unacked-count and unacked-bytes facets; the in-progress facet is computed independently.
- The trigger needs a faulty, misconfigured or malicious BN that the operator put in `block-nodes.json`. A non-malicious trigger is plausible: a BN with a stale persisted range (BN#3240, #3249, #3814) or one pointed at another network answers the first header with EndOfStream(DUPLICATE_BLOCK) carrying its own latest block number.
- The hash is specified as best-effort ("Publisher MAY use it to verify"; empty on clamped acks), so the missing check is a hardening gap, not a spec violation. A mismatch needs an ISS, a fork or a faulty BN, since blocks are deterministic and BNs ack after verification.
- For x-safety-12, the "unsynced copy" claim was only weakly verified (see bn-messaging-verify-persist-ack-1), and the failure scenario assumes GRPC-only mode.

**Failure scenario.** A configured BN sends `BlockAcknowledgement{block_number = current + 10^9}`. On that CN: every current and future block counts as acked and is pruned after 10 blocks and excluded from the snapshot; saturation-based BN switching never triggers; the freeze-time ack wait completes immediately; and if the ack arrived on the active stream, its cursor jumps to a block that will not exist for years. The worker idles with fresh heartbeats (:683-694), so the connection stays ACTIVE until the 24 h reset, a config change or a BN-initiated close. The watermark persists until process restart.

**Impact.** Per-CN, per-process. A BN configured in many CNs' files can poison all of them at once. Mitigated today by the default writer mode, by other CNs delivering the same blocks, and by BN#4029 bucket recovery. CN#28398 (minAcks 3) would stop a single BN moving the global watermark but would not stop the cursor jump or add a hash check. CN#27337 lists root-hash-checked acks as design intent; none exist at HEAD.

**Recommendation.** Treat acks as claims to verify. (1) Reject an ack above `max(last produced locally, highest block known from peers)` plus a small margin, and never let `EndOfStream.block_number` raise the watermark above what this connection has sent. (2) When `block_root_hash` is non-empty and the CN still holds block `n`, compare; on mismatch raise a loud metric, do not count the ack, and cool the node down. (3) Count acks toward pruning only for blocks this CN has fully produced; keep "BN is ahead of me" as a separate cursor hint. (4) For mainnet set `minAcksRequiredPerBlock >= 2` with BNs in distinct failure domains and document the durability target. Longer term consider signed BN receipts (number, root hash, BN identity).

**How to test.** A simulator BN that acks `lastSent + 1_000_000` once and then behaves; assert the CN closes the connection, keeps unacked blocks and keeps streaming. A BN that acks every block with a wrong 32-byte hash; assert a mismatch metric and node rotation. Chaos for x-safety-12: with k=1 and k=2, destroy the acking BN's volume 30 s after the ack while other BNs are partitioned; audit which blocks are unrecoverable.

#### bn-publisher-handler-4 — The BN ack watermark is not gap-free, but the CN treats it and EndOfStream.block_number as cumulative

**Medium · partially-confirmed · both** · also reported as bn-publisher-manager-6, spec-conformance-1, x-safety-7, x-lifecycle-upgrade-7, bn-messaging-verify-persist-ack-6

**What the code does.** The BN's ack number is `lastPersistedBlockNumber`. At start it is `storedBlocks.getLast().rangeEnd()` regardless of holes below (BN:pub/LiveStreamPublisherManager.java:905-915). At runtime it advances for any successful `PersistedNotification` above it from any source, lowered only by gaps the manager currently tracks in memory (`queueByBlockMap`, `activeResendBlocks`, `blocksToResend`; :586-650, 715-728). The comment at :724-726 says it "cannot account for pre-existing gaps". Routes to an acknowledged hole:

- `endAllHandlersAndClearTracking(N)` on a persistence failure clears all gap bookkeeping without recording N (:673-700). An already-forwarded N+1 then verifies and persists, and the BN acks N+1. A later header for N gets SKIP_AND_ACK or END_DUPLICATE (:1113-1122), so no publisher can supply it. *Update after the audit (2026-11-28):* this route is Quint result M1 in section 11; it was reproduced at 232ca055 by the unit test `PublishProtocolRegressionTest.MissingBlockTests.storageFailureMustNotAcknowledgePastTheMissingBlock`, and a fix is proposed in https://github.com/subfallen/hiero-block-node/pull/1 (not merged). The fix addresses this route only; the routes below are unchanged.
- `pruneStaleResendEntries` drops a known-missing block once a block 100 higher persists ("the gap is owned by backfill"; :1062-1086).
- Backfill or another publisher persists ahead while the tracking maps are empty.
- A `VerificationNotification` dropped in files-recent by an `Error` (the ring's exception handler logs and skips; files-recent catches only `RuntimeException`) leaves no `PersistedNotification(false)`, and the next block's ack covers it (BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/BlockMessagingFacilityImpl.java:1107-1123).

The same number goes into every `EndOfStream.block_number` (BN:pub/PublisherHandler.java:761-766). The root hash is empty whenever the ack is clamped and always after a restart. The CN records both ack and EndOfStream numbers as a cumulative per-BN watermark and with `minAcks=1` prunes on it (see previous finding).

**Verifier corrections.** The reported headline scenario (restart with ranges [0..1000] and [1010..1020], CN offers 1001) is weak: if the BN lost blocks it had acked, the CN pruned them long ago; if it never held them, the CN would not normally offer 1001. The same cumulative jump happens on the first ordinary ack above 1020 regardless. The realistic path is at runtime: N fails to persist, tracking is cleared, N+1 persists. "Blocks exist nowhere" needs a correlated hole across every BN, since every CN streams each block independently.

**Impact.** A silent BN-local gap that the publish protocol cannot fill and that the CN no longer helps fill. Repair depends on peer backfill (off by default: `backfill.blockNodeSourcesPath=""`) or bucket recovery. Rises to high where a CN relies on a single BN with `minAcks=1` and no backfill source. Related: BN#3945, #1478, #3996/#4056, #3249/#3240; none defines the ack as a contiguous-prefix watermark.

**Recommendation.** Define the ack as the highest contiguous verified-and-persisted block and compute it from the stored-range set. Never put a non-contiguous number in `EndOfStream.block_number` or `BehindPublisher`. Record a failed block as missing before clearing tracking. On the CN, do not treat `EndOfStream.block_number` as an ack.

**How to test.** Delete a 10-block range from a BN's recent storage, restart it, reconnect a CN that still buffers those blocks; assert the CN does not mark them acknowledged. Inject a persistence failure for N followed by success for N+1; assert no ack above N-1.

#### cn-streaming-connection-2 — No ack or receive deadline on the streaming connection

**Medium · partially-confirmed · CN** · also reported as cn-transport-1, x-liveness-3, x-performance-9. One pass rated it high; the reachability pass lowered it to medium.

**What the code does.** The only latency check, `recordAcknowledgementAndEvaluate`, runs inside `handleAcknowledgement`, i.e. only when an ack arrives (5 consecutive acks slower than 30 s; CN:streaming/BlockNodeStreamingConnection.java:209-233; CN:streaming/BlockNodeStats.java:218-255). There is no "proof sent N seconds ago and still unacked" timer and no receive-idle watchdog; the observing connection has one (`IDLE_RECEIVE`, CN:streaming/BlockNodeObservingConnection.java:225-263), the streaming one does not. `checkActiveStreamingConnectionStalled` compares the worker heartbeat with 500 ms and only logs, although its javadoc says the connection will be closed (CN:streaming/BlockNodeConnectionManager.java:864-885). The PBJ reader sends an HTTP/2 PING on each 30 s read timeout without checking for the reply (PBJ 0.14.0 `PbjGrpcCall.receiveRepliesLoop`, "FUTURE WORK: implement an uber timeout"; not verified at 0.16.2). The remaining trigger is the buffer action stage: 75 unacked blocks, about 150 s. `selectNewStreamingBlockNode` only considers nodes where `isStreamingCandidate()` is true, which excludes the node being streamed to (CN:streaming/BlockNode.java:238-240; BlockNodeConnectionManager.java:1571-1589).

**Verifier corrections.**

- There is no additional 20 s grace period: `blockStream.buffer.actionGracePeriod` is declared but never read in production code.
- With a single BN, the periodic reset does work (it closes the connection directly), so the bound is 24 h plus jitter, not "never".
- The consequence depends on writer mode. GRPC-only: the buffer fills and the CN stalls. Default: unacked blocks are pruned at trace level, leaving that BN a gap.
- "Middlebox drops the BN->CN direction" is weaker than stated: TCP ACKs are lost too, so a send timeout would surface. The clean case is a BN that reads but never acks.
- With other BNs feeding observers, the buffer may never saturate, so the non-acking primary is never replaced (see gap-x-multi-ack-observer-mode-3).

**Failure scenario.** A BN's verification or persistence pipeline wedges while it keeps reading. The CN sends successfully and sees no error for about 150 s, then tries another BN, which must catch up on a 75-block backlog with half the buffer consumed. With one configured BN the wedged stream is kept.

**Recommendation.** Add a per-connection ack deadline: if the oldest block whose BlockEnd was sent is unacked beyond a few block periods (10-15 s), close with a deviant reason. Add a receive-idle watchdog. Verify the PING ack with a timeout (the `ping`/`pingTimeout` fields in `BlockNodeHelidonHttpConfiguration` exist but have no default). When saturation rises and no other candidate exists, still recycle the connection. Note that any deadline needs an idle signal if quiescence is ever enabled (gap-x-quiescence-idle-windows-3).

**How to test.** A BN simulator that reads and discards everything and never responds, with one BN and with two. Measure time to reconnect or switch and peak buffer depth.

#### cn-streaming-connection-7 — All streaming depends on a live worker thread that catches only Exception

**Medium · partially-confirmed · CN** · also reported as cn-connection-manager-5, x-concurrency-5

**What the code does.** The worker loop is `while(true){ try{...} catch(InterruptedException){interrupt(); warn} catch(Exception){warn} }` with no `Throwable` catch and no `finally` (CN:streaming/BlockNodeStreamingConnection.java:640-669). An `Error` (realistically `OutOfMemoryError`) ends the thread without closing the connection; the default uncaught handler only logs. The connection stays ACTIVE and registered. `closeAtBlockBoundary` only sets two atomics that the worker reads (:577-587), so every manager-initiated close (periodic reset, switch, config update, saturation) is then a no-op. Manager liveness is a null check on the active ref (CN:streaming/BlockNodeConnectionManager.java:696-698) and the stall check only logs. An exception thrown on every iteration is retried with no sleep.

**Verifier corrections.**

- "Never streams again until restart" ignores closes on other threads. EndOfStream, `onError` and `onComplete` are handled on the response thread and still close and unregister. On a BN with other publishers, the stall rule sends EndOfStream(TIMEOUT) within about 4 blocks if the worker died mid-block. The permanent case needs this CN to be the BN's sole publisher or the worker to die between blocks.
- `StackOverflowError` from `trySendPendingRequest` is not realistic; the recursion is a few levels.
- The interrupt spin is latent: nothing in production interrupts the worker (see x-concurrency-10).
- The related race (connection closed before registration) is already guarded at BlockNode.java:385-396.

**Impact.** A rare trigger with no self-healing on the CN side: a leaked dead connection and socket, the node excluded from streaming candidacy, and with a single BN no streaming until restart with only "slow/stalled" warnings. PR #28531 (for #28495) would bound `closeAtBlockBoundary` at 30 s but adds neither catch-Throwable nor an acting stall check.

**Recommendation.** Catch `Throwable` and close the connection in a `finally` if the loop exits while not terminal. Make the monitor act on a stalled heartbeat (hard close after 5-10 s) and give `closeAtBlockBoundary` a deadline. Sleep after a caught exception.

**How to test.** Throw an `Error` from `BlockState.bufferedItem` once the connection is active; assert it is closed and replaced within seconds. Throw a `RuntimeException` on every `doWork`; assert no busy spin.

#### cn-block-buffer-2 — Default mode drops unacked blocks after 150 blocks and the CN can never re-serve them

**Medium · partially-confirmed · CN** · also reported as x-liveness-2, x-safety-3, x-lifecycle-upgrade-3, x-security-7, cn-block-production-5. One pass rated it high.

**What the code does.** With shipped defaults back pressure is off, and `pruneBuffer` removes the oldest unacked blocks, closed or open, once the buffer exceeds `maxBlocks` or `maxBytes` (CN:streaming/BlockBufferService.java:958-982). The streaming path reads only the in-memory map (`getBlockState`, :442-450). A needed block below the earliest buffered one closes the stream with TOO_FAR_BEHIND (CN:streaming/BlockNodeStreamingConnection.java:1197-1206), and a BN whose wanted block is below it is cooled down as out of range (CN:streaming/BlockNodeConnectionManager.java:1386-1396). The block still exists as a `.blk.gz` because `FileAndGrpcBlockItemWriter` writes every item to file, but nothing reads closed block files back into the stream. The BN verifies live blocks strictly in order and answers any header past a gap with BehindPublisher.

**Verifier corrections.**

- This is deliberate and documented (BlockStreamingBase.java:73-77 javadoc; BlockBufferService.md:52): availability over delivery.
- It is not silent. A WARN "Block buffer has become unhealthy" fires at 50% saturation (:1120-1155), saturation and pending-ack gauges are published, a blocks-missing counter increments, and TOO_FAR_BEHIND / out-of-range lines appear at WARN/INFO. What is missing: each closed unacked drop is logged at TRACE, and the pruned-block counter does not separate acked from unacked, so the lost range cannot be read off.
- Nothing is lost; the cost is that in-protocol recovery is impossible.

**Failure scenario.** All BNs are unreachable for more than about 5 minutes for every CN (shared BN tier, WAN partition). Every CN drops the same range. When the BNs return, each side refuses the other; live streaming cannot resume from CNs. Recovery depends on BN-to-BN backfill (useless if no BN has the range) or the cloud-storage-download plugin, which is idle by default (all settings empty) and depends on an uploader that is in neither repo.

**Impact.** The authoritative stream's gap-free delivery rests on a default-off out-of-band path. Related: BN#3839, BN#4080/#4081, CN#25389, CN#25013. No tracked issue for a disk fallback or an unacked-drop signal.

**Recommendation.** Let the streamer fall back to closed block files in `blockFileDir` when a requested block is below the in-memory window; the data is already there. Log unacked drops at WARN with the range, add a dedicated counter and a "lowest unacked block dropped" gauge.

**How to test.** `FILE_AND_GRPC` network; block all BN traffic for 8 minutes, restore. Assert every block reaches the BN and record by which path; assert an alertable signal fired at the first unacked drop.

#### cn-block-buffer-3, gap-x-tss-proof-liveness-2 — Proof-pending blocks park the handle thread, and nothing that could prove them needs to run

**Medium · partially-confirmed · CN** · cn-block-buffer-3 also reported as x-liveness-4, cn-block-production-7. One pass kept gap-x-tss-proof-liveness-2 at high for GRPC-only mode.

**What the code does.** A buffer block is closed only after its proof item is written (CN:app/blocks/impl/BlockStreamManagerImpl.java:1522-1524). The worker counts every unclosed block except the newest against `maxInProgressBlocks=5` (CN:streaming/BlockBufferService.java:1004-1026), and `checkBuffer` enables back pressure on any saturated facet with no facet discrimination. In GRPC-only mode the handle thread then parks untimed. Release needs at most 4 unproven blocks. `BlockNodeConnectionManager.isBufferUnhealthy` ignores this facet, correctly, because switching BNs cannot help (:788-826). A stuck block can only be proven by more partial signatures on its own hash or by a signature on a later block (indirect proof); the second is impossible while parked.

Two ways the first also fails:

- **Deterministic signatures (cn-block-buffer-3).** With `tss.useDeterministicHintsSignatures=true` (default false) partial signatures are incorporated only in `handle()` (CN:app/hints/handlers/HintsPartialSignatureHandler.java:92-153), which is the parked thread. The cycle is closed and only a restart recovers.
- **Signers never re-sign (gap-x-tss-proof-liveness-2).** With the default, incorporation happens at pre-handle, but each node submits its partial signature exactly once at block close, and `submitIfActive` silently returns a completed future when gossip is unavailable (CN:app/tss/ConsensusSubmissions.java:62-66), i.e. in `REPLAYING_EVENTS`, `OBSERVING`, `BEHIND`, `RECONNECT_COMPLETE`, `STARTING_UP` (CN:app/Hedera.java:1169-1181). `BEHIND` cancels all attempts (CN:app/Hedera.java:807-811). There is no resubmission; the attempt timeout is one day.

Also: when an indirect proof cannot be built, the pending block is dropped via `flushIncompleteBlock`, which deliberately does not close the buffer block, so it counts toward this facet indefinitely (CN:streaming/GrpcBlockItemWriter.java:162-167).

**Verifier corrections.**

- Both need GRPC-only mode; neither is reachable at defaults. cn-block-buffer-3 additionally needs a non-default TSS flag that no shipped properties file sets.
- For gap-x-tss-proof-liveness-2, reaching five unproven blocks while consensus advances needs signer weight at or below `totalWeight / signingThresholdDivisor` for about 10 s. A plain crash of signers cannot do that with full scheme coverage; it needs coverage below 100% (gap-x-tss-proof-liveness-1) or lost keys (gap-x-tss-proof-liveness-3).
- The permanent halt is timing-dependent: a returning signer that closes one of the stuck blocks after reaching CHECKING would submit, and pre-handle incorporation could unstick the network.
- The node parks after N+5 has been opened, not before. How often five proof-pending blocks occur was not measured. That parked nodes stop creating events was not traced into platform code.

**Failure scenario.** GRPC-only mode, scheme coverage 70%. Members with 21% of weight crash; consensus continues on 79% but blocks N..N+4 close with 49% signer weight. Ten seconds later every node parks. The crashed nodes restart, close N..N+4 during replay or OBSERVING, and skip submission each time. Signer weight on those hashes stays at 49%.

**Impact.** In GRPC-only mode a self-healing signature shortfall (healed by indirect proofs under `FILE_AND_GRPC`) becomes a network halt needing a per-node config change and restart. Escape: node-local `writerMode=FILE_AND_GRPC` or a larger `maxInProgressBlocks`, then restart.

**Recommendation.** Do not gate round handling on the in-progress facet; it is a CN-internal condition that blocking handle cannot improve. At minimum exclude it when signatures are incorporated at handle, or reject that config combination. Resubmit the local partial signature for each pending block on becoming ACTIVE and periodically while any is unproven. Add a pending-proof-depth gauge.

**How to test.** GRPC-only mode: (a) `useDeterministicHintsSignatures=true`, inject 15 s of delay into partial-signature submission on enough nodes to stall aggregation; (b) drop partial signatures from half the weight for 12 s, then restart those nodes. Assert block production resumes unaided.

#### cn-block-buffer-5, cn-block-production-4 — A missing or never-closed block in the buffer leaves the streaming worker waiting with no timeout

**Medium · partially-confirmed · CN (cn-block-production-4: both)** · cn-block-buffer-5 also reported as x-lifecycle-upgrade-8, x-safety-9

**What the code does.** The worker advances from N only when N is closed and fully sent (`maybeAdvanceBlock`, CN:streaming/BlockNodeStreamingConnection.java:907-956). `switchBlockIfNeeded` sends TOO_FAR_BEHIND only when the wanted block is missing *and* below the earliest buffered block; any other missing block is treated as not yet produced (:1197-1224), and it returns early while the held block's number equals the cursor (:1191-1194). `doWork` then sleeps, recording a heartbeat each loop, so even the log-only stall check does not fire. BN eligibility uses the same `[earliest, lastProduced]` pair (CN:streaming/BlockNodeConnectionManager.java:1357-1409), so a BN wanting a hole block counts as in range and can be reselected.

How the buffer gets a hole or a permanently open block:

- **State-sync reconnect.** The old component persists its closed unacked blocks, the new one reloads them, and production resumes at a later number; nothing checks contiguity (CN:app/Hedera.java:1567-1576; CN:streaming/BlockBufferService.java:751-810).
- **Stale snapshot directory.** `persistBufferImpl` returns before writing or cleanup when nothing is unacked (:879-882), so an older directory survives and is reloaded (not traced end to end).
- **Exception after poll in `finishProofWithSignature`.** The pending block is polled, then the file leg's write or close throws `UncheckedIOException`; the gRPC leg never gets the proof or `closeBlock`, `markPendingBlockProofComplete` is skipped, and `.exceptionally` only logs (CN:app/blocks/impl/BlockStreamManagerImpl.java:1146-1182, 1473-1533; CN:streaming/FileAndGrpcBlockItemWriter.java:69-74). `pendingBlockProofCount` then never reaches zero, so the next freeze waits the full 60 s.
- **"Cannot construct indirect proof" drop path.** `flushIncompleteBlock` touches only the file and never closes the buffer block (CN:streaming/FileAndGrpcBlockItemWriter.java:84-89; CN:streaming/GrpcBlockItemWriter.java:161-196).

**Verifier corrections.**

- The stall is not generally permanent. Any ack above the block being streamed moves the cursor to `ack+1` (:302-319), and an acked open block is pruned. So when the BN gets the block from another publisher or backfill, or the CN switches BN at 50% saturation, the worker moves on. For a hole below reloaded blocks, pruning acked blocks at `maxBlocks` eventually moves `earliest` past the hole and triggers TOO_FAR_BEHIND. A lasting stall needs every reachable BN to depend solely on this CN for that block.
- In the default mode, pruning an open N does not make the live connection send TOO_FAR_BEHIND: the worker keeps its stale reference. It is replaced only by a new connection. The monitor's switch at 75 unacked blocks uses `closeAtBlockBoundary`, which never fires on an open block (CN#28495 / PR #28531).
- The permanent stall with a handle-thread halt needs GRPC-only mode.
- BEHIND cancellation, freeze timeout and self-ISS do not leave a lasting open block on a running node (a later indirect proof closes it, or the node is halting).
- Triggers are rare: a disk I/O failure at block close, a gap in the pending queue, a reconnect with unacked blocks. On mainnet a BN fed by other CNs is normally at the tip, so the hole only matters when the BN missed exactly the range this CN skipped.
- Blocks awaiting proof at snapshot time being neither persisted nor regenerated was not verified.

**Impact.** A silent wait with no bounded timeout, on a path exercised by every state-sync reconnect; plus a leaked proof counter and a block lost from both legs on that node. The BN side has no wall-clock timeout for a publisher holding a block open (x-security-4), so a sole-publisher BN waits indefinitely.

**Recommendation.** Make the buffer answer "do you have block n" and "lowest block contiguous to head", and use that for eligibility and the TOO_FAR_BEHIND decision. Treat "requested block absent and a later block present" as too far behind. Add an explicit abandon-block operation and have the connection tell the BN. Wrap the per-block body of the proof loop in try/finally. Drop pre-reconnect blocks that cannot be made contiguous.

**How to test.** Force a CN reconnect while its only BN is throttled so a few blocks are unacked; verify streaming resumes without another publisher. Fault-inject an exception in `closeCompleteBlock` for one block (`FILE_AND_GRPC`) and in the indirect-proof generator (GRPC); measure time until the BN receives a later block.

#### cn-block-buffer-7 — Buffer snapshot write is non-atomic, unsynced and unchecksummed

**Medium · confirmed · CN** · also reported as x-safety-8, x-lifecycle-upgrade-12

**What the code does.** `Writer.write` creates `<root>/<epochMillis>/`, writes one file per closed unacked block with plain `Files.write`, and deletes older directories only after the loop succeeds (CN:streaming/BlockBufferIO.java:206-224, 274-285, 302-332). There is no fsync, temp-and-rename, completion marker or checksum beyond a length prefix. The reader always picks the numerically largest directory, with no completeness check or fallback, and skips files that fail to parse (:97-158). Persistence runs only at state saves (CN:app/state/listeners/WriteStateToDiskListener.java:59-65; `state.saveStatePeriod=900s`) and at shutdown, synchronously in the listener, materialising each block about three more times in memory. The worker never persists, despite the `workerInterval` javadoc. Directory naming by wall clock means a backwards clock step can make an older directory win. When nothing is unacked the method returns before cleanup, so a stale directory survives and is later reloaded as unacked blocks. The acked watermark is not persisted.

**Failure scenario.** BN outage with 140 unacked blocks. A state save fires and the node is OOM-killed, or the disk fills, after 60 files. On restart only 60 are restored; the other 80 predate the saved state, so replay does not regenerate them. On ENOSPC each retry leaves another partial directory.

**Impact.** In GRPC-only mode the snapshot is the sole copy of blocks no BN has. In the default mode block files also exist. The write window is seconds per save interval, and the previous directory only holds the earlier save's set, so the incremental loss is narrower than the scenario implies. Not verified: the dispatch thread, the "150 x 40 MiB" figure, and that replay does not regenerate older blocks. PR #28531 may overlap.

**Recommendation.** Write to a temp directory, fsync files and directory, then rename; include a manifest with count, range and per-file CRC; fall back to the previous directory when the newest lacks a valid manifest; delete older directories only after the rename. Move the write off the notification thread and make it incremental.

**How to test.** Inject `kill -9` and ENOSPC at random points during `persistBuffer` with a full buffer; restart and assert the restored set equals the pre-crash unacked set minus what replay regenerates.

#### x-safety-11 — The freeze block can cross an upgrade unacknowledged, and the wait is satisfied by any ack number

**Medium · confirmed · CN** · also reported as x-lifecycle-upgrade-14

**What the code does.** After sealing the freeze round the CN waits for `acknowledgedThroughFuture(freezeBlockNumber)` only if `hasActiveStreamingConnection()` is true at that instant, and for at most `hedera.nowFrozenWriteTimeout=60s` (CN:app/Hedera.java:1799-1894; CN:config/HederaConfig.java:95). With no connection it returns a completed future with an INFO log; nothing tries to establish one. Timeout, interrupt, exception and buffer shutdown all end with the same WARN and the freeze state is returned anyway; no metric or persisted marker records which blocks were unacked. The future completes on the unvalidated watermark (cn-streaming-connection-1), so one BN's unverified number, including an EndOfStream on an observer, satisfies it. The fallback protection is the buffer snapshot (cn-block-buffer-7) and, in the default mode, local block files. If another persist is in progress, the shutdown snapshot is skipped with a debug log.

**Failure scenario.** During a network upgrade a CN's BN is mid-restart (operators often upgrade both in the same window). The CN skips the wait and shuts down with the last blocks unacked. If many CNs share the pattern, the final pre-upgrade blocks reach BNs only through whichever CN still had a live stream, and after the upgrade depend on each CN's buffer directory surviving and the next release reading the same format.

**Impact.** A redundancy reduction, not block loss: the freeze block is identical on every CN. The "ephemeral storage" part of the original scenario is speculation; the default directory is `/opt/hgcapp/blockStreams/buffer`. Related: CN#26498, #25389, #28531, #28398.

**Recommendation.** For the freeze round wait for a hash-checked ack from the required number of BNs with a longer, separate bound, and try to connect when no connection is active. Record the outcome. After restart, log and alarm if restored unacked blocks exist. In the upgrade runbook stagger BN and CN restarts and verify "freeze block acked" on every CN.

**How to test.** Upgrade rehearsal with BNs restarted at freeze time and one BN replying with a bogus high ack; afterwards check that every BN holds every block up to the freeze block without backfill.

#### cn-connection-manager-1 — Config watcher exit wipes the block node configuration

**Medium · partially-confirmed · CN** · also reported as x-lifecycle-upgrade-6

**What the code does.** The watcher thread calls `BlockNodeConfigService.shutdown()` when `key.reset()` returns false, on interrupt, and on `ClosedWatchServiceException` (CN:streaming/BlockNodeConfigService.java:348-361). `shutdown()` sets `latestConfigRef` to null (:149-169). On its next tick the manager reads null-with-an-active-config as "All block node configurations removed" and calls `onTerminate(CONFIG_UPDATE)` on every node (CN:streaming/BlockNodeConnectionManager.java:718-730). Nothing restarts the watcher. If the initial directory registration fails, no watcher is started and it is never retried (:135-139); the config loaded at boot is kept. `ENTRY_DELETE` and an empty `nodes` list are honoured immediately as "no block nodes" (:194-202, 334-345).

**Verifier corrections.**

- Only `key.reset() == false` is reachable from outside; nothing holds a reference to interrupt the thread, and the service is closed only by `shutdown()` itself.
- On Linux the key goes invalid when the watched directory is deleted or its filesystem unmounted. A plain rename does not invalidate an inotify watch (JDK behaviour, not verified in the repo).
- In an `rm -rf` scenario the `ENTRY_DELETE` normally arrives first and already tears down connections by design. The defect is that after the directory is recreated the watcher is dead.
- The watched directory is `data/config`, the node's main config directory; removing it under a live node is unusual. "Network-wide" is speculative.
- The event filter matches only a path named exactly `block-nodes.json`, so a Kubernetes ConfigMap symlink swap probably never triggers a reload (inferred, not tested; fails safe).

**Impact.** One node loses all BN connections until restart, with only INFO/WARN lines and no metric. In the default mode it silently stops feeding BNs; in GRPC-only mode back pressure follows. The more reachable variant is a non-atomic delete-and-recreate of the file causing a transient full disconnect.

**Recommendation.** Never clear the last good configuration because the watcher died: leave `latestConfigRef` untouched, raise a metric and ERROR log, re-register with backoff, and retry a failed initial registration. Add a slow mtime/hash poll as a fallback. Reserve teardown for an explicit, successfully parsed empty configuration.

**How to test.** While streaming, move the config directory aside and recreate it with the same file. Assert the active connection survives and a later edit is still picked up.

#### cn-connection-manager-2 — Fixed, un-jittered cool-downs synchronise every CN's reconnect and fail-back

**Medium · partially-confirmed · CN** · also reported as x-liveness-9

**What the code does.** `applyCoolDown` adds a fixed 15 s (basic) or 30 s (extended) to now, with no growth, randomisation or failure counter (CN:streaming/BlockNode.java:608-665; CN:streaming/CloseReason.java:12-80). The only jitter in the package is on the 24 h periodic reset. `isHigherPriorityNodeAvailable` fires on the first 200 ms tick after a higher-priority node leaves cool-down, with no dwell (CN:streaming/BlockNodeConnectionManager.java:835-855). A failed status probe re-arms the same 15 s. The class javadoc and `BlockNodeConnectionManager.md` (:39, 162, 181-182) still describe exponential backoff with jitter. Because ordinary EndOfStream already cools the node for 15 s, the "more than 5 EndOfStreams in 30 s" extended penalty is reachable only through the four transient codes. `BLOCK_NODE_HIGH_LATENCY` closes without checking that an alternative exists (:227-232), so a single slow-but-working BN goes from slow acks to no stream for 15 s.

**Verifier corrections.**

- Fail-back is make-before-break: the secondary is closed at a block boundary only after the new connection initialises, and the candidate must pass a status probe and range check. A BN that is still down does not pull any CN off its secondary.
- The flap loop needs a BN that answers status, accepts the stream and then fails. Then every CN drops its secondary and re-establishes it every 15-30 s: churn, replay and buffer pressure, not block loss.
- Synchronisation is approximate (a few hundred milliseconds for a clean restart).

**Failure scenario.** A priority-1 BN shared by about 30 CNs restarts. All fail over within a second. 15 s later all 30 probe it; it has just come up, so all 30 open publish streams together, each offering the same backlog while the BN warms up. If it buckles, all are cooled for another identical 15 s.

**Recommendation.** Per-node exponential backoff (base 1-2 s, cap a few minutes) with full jitter, reset only after a minimum period of successful streaming. A randomised dwell before failing back, requiring a few consecutive good probes. Fix the docs. The values are network properties, so they can be tuned meanwhile.

**How to test.** 20+ CNs sharing one priority-1 BN with a priority-2 each. Kill and restart the shared BN with 5 s, 20 s, 60 s downtime and a 20 s crash loop. Count concurrent stream opens per 200 ms bucket and switches per CN.

#### x-performance-1 — The CN send timeout assumes about 6.4 Mbit/s on one TCP flow

**Medium · partially-confirmed · CN** · also reported as cn-transport-3

**What the code does.** Each request is sent synchronously, one in flight, bounded by `min(2000 ms + (bytes/1024 + 1) x 250 us, 30000 ms)` computed on the uncompressed size (CN:streaming/BlockNodePublisherConnection.java:232-243, 561-573). A request packed to the 2 MiB soft limit gets 2512 ms. The measured time covers ZSTD compression, HTTP/2 flow-control waits and the blocking socket write on a single connection (one `WebClient` per connection; CN:streaming/BlockNodeClientFactory.java:97-105). While behind, the worker sends with no pacing. Each timeout calls `resetForBlockStart(true)`, so the whole block is re-sent from item 0 on the same stream (CN:streaming/BlockNodeStreamingConnection.java:1071-1077); the third within 60 s closes with TIMEOUT and a 15 s cool-down (BlockNodePublisherConnection.java:743-776). Nothing adapts the deadline or request size to observed throughput. Above the soft limit the allowance is about 4 MiB/s, and the 30 s cap means an item near the 125 MiB hard limit needs about 4.2 MiB/s or can never be sent.

**Verifier corrections.**

- Compression is on by default (`grpcCompressionType=ZSTD`), so the wire rate needed is 6.4 Mbit/s divided by the compression ratio.
- A request reaches 2 MiB only when a block exceeds 2 MiB; smaller closed blocks go out as one request with at least 2000 ms. The loop needs sustained multi-MB blocks or a severely constrained path, and all usable BN paths degraded at once.
- The BN advertises an 8 MiB HTTP/2 window, so TCP throughput is the limiter.
- The handle-thread stall applies only in GRPC-only mode; by default the result is pruned blocks and a BN gap.
- Not verified: the Mathis-bound estimate, and what `future.cancel(true)` does to a half-written message.

**Failure scenario.** A transoceanic path degrades to 3-5 Mbit/s while a CN has 30 unacked blocks of several MB. Each 2 MiB request exceeds 2.5 s once the socket buffer fills; after three timeouts the connection closes; the CN reconnects and restarts the backlog. A slow-but-progressing link is treated like a dead one.

**Recommendation.** Make the deadline progress-based (bytes written per interval, or an EWMA of throughput and RTT). Shrink the request size when behind on a slow link. Do not restart the block on the same stream after a timeout (see bn-publisher-handler-6). Expose effective upload throughput per connection. Related: CN#27604, CN#25008, BN#3600.

**How to test.** `tc/netem` between a CN and its BNs: rate 4 Mbit, delay 150 ms, loss 0.1%. Pause the BN for 60 s under load producing 2-5 MB blocks, then resume. Observe whether the CN drains the backlog or cycles through timeouts.

#### bn-publisher-handler-9 — EndOfStream delivery relies on a fixed 10 ms delay before a hard socket close, and codes mean different things to each side

**Medium · confirmed · both** · also reported as bn-tests-4

**What the code does.** After writing EndOfStream the handler schedules `shutdown()` after `SHUTDOWN_DELAY_TIME = 10 ms` (commented as "not related to network latency"), which runs `replies.onComplete` and `replies.closeConnection()`, a hard `serverSocket().close()` with no half-close, drain or GOAWAY (BN:pub/PublisherHandler.java:90-96, 366-412, 959-969). With a CN still streaming there is unread inbound data at close, which is the RST condition on Linux. The project's own e2e test for this is `@Disabled` with a note that the server RSTs before END_STREAM is flushed (BN:tools-and-tests/suites/src/main/java/org/hiero/block/suites/e2e/BlockNodeAPITests.java:764-766). On the non-immediate path (END_SUPPLIER, SUCCESS) the timer starts at the next inbound request. A lost EndOfStream means the CN takes the CONNECTION_ERROR path (15 s cool-down) and skips the ack-watermark update.

CN code semantics (CN:streaming/BlockNodeStreamingConnection.java:343-377): TIMEOUT, DUPLICATE_BLOCK, BAD_BLOCK_PROOF and INVALID_REQUEST are transient (no cool-down, bounded by 5 per 30 s); everything else is a 15 s cool-down. Consequences:

- a CN that itself produces a bad proof or an oversize block re-sends the same block in a slow loop (cn-streaming-connection-6);
- one PERSISTENCE_FAILED or one BN-fault verification failure ends every publisher at once with a cool-down code (BN:pub/LiveStreamPublisherManager.java:547-553, 648-651), so all CNs leave together;
- for malformed-but-retryable verification failures the publisher gets no signal and learns only via a later ResendBlock (:544-546).

Loss of EndOfStream on the wire is inferred from the code and the disabled test, not reproduced.

**Failure scenario.** A BN has a brief storage hiccup on one block. All its CNs receive EndOfStream(PERSISTENCE_FAILED) at once, cool down for 15 s and fail over together; the BN is healthy again milliseconds later but unused. On lossy long-haul paths some CNs record a connection error instead.

**Recommendation.** Close gracefully: send EndOfStream, half-close, keep draining inbound data until the client closes or a WAN-scale timeout elapses. Give EndOfStream an explicit retry policy (retry-after, "do not resend this block", "your block is bad"). Stagger or limit END_ALL, e.g. keep streams open and pause ACCEPT while the BN retries persistence.

**How to test.** netem 150 ms delay with 2% loss; trigger DUPLICATE_BLOCK, TIMEOUT and PERSISTENCE_FAILED repeatedly; count how often the CN logs the code versus a connection error. Re-enable `e2eDuplicateBlockPublisherObserversOnComplete`.

#### bn-publisher-manager-3, gap-bn-optional-plugins-ack-path-1, gap-bn-optional-plugins-ack-path-2 — A failure from any persistence provider ends every publisher stream

**Medium · partially-confirmed · BN** · bn-publisher-manager-3 also reported as bn-messaging-verify-persist-ack-4, x-safety-5. One pass confirmed bn-publisher-manager-3 at high; the reachability pass lowered all three to medium because shipped profiles keep the cloud plugins away from the publisher.

**What the code does.** The failure branch of `handlePersisted` is only `if (blockSource == PUBLISHER) endAllHandlersAndClearTracking(blockNumber, PERSISTENCE_FAILED)` (BN:pub/LiveStreamPublisherManager.java:647-654). It never reads `blockProviderPriority`, the sending plugin, or whether the block is already at or below `lastPersistedBlockNumber`. The reset sends EndOfStream to every handler, clears all in-flight maps, and sets `nextUnstreamedBlockNumber` and the published expected block to the failed number with no floor (:673-700); the next header repairs it via `ensureNextGreaterThanPersisted`. The CN treats PERSISTENCE_FAILED as non-transient (15 s cool-down). Conversely the first `succeeded=true` from any provider produces the ack (gap-bn-optional-plugins-ack-path-4). The emitters:

- **blocks-file-historic** (in the default and LFH profiles): every staging-write failure path (BN:block-node/blocks-file-historic/src/main/java/org/hiero/block/node/blocks/files/historic/BlockFileHistoricPlugin.java:369-423). A full or failing historic volume ejects all CNs even though files-recent stored and acked the block. This is the path reachable at defaults.
- **cloud-storage-expanded** (path-1): the verification source is passed through, so a live block's failure is `(N, false, priority 0, PUBLISHER)` (BN:block-node/cloud-storage-expanded/src/main/java/org/hiero/block/node/cloud/storage/expanded/ExpandedCloudStoragePlugin.java:453-515). Terminal failure is a failed retry once the entry is `retryMaxAgeSeconds` (60) old, checked on a 10 s tick; eviction of the oldest entry at `retryMaxPendingBlocks` (30); the first failure if `retryEnabled=false` or compression fails; or the shutdown flush. There is no attempt cap, and `uploadTimeoutSeconds` only bounds `awaitTermination` in `stop()`.
- **cloud-storage-archive** (path-2): one non-200 response to one `UploadPart` goes straight to a failed notification for the first block still in the 10 MiB part buffer, with no retry or back-off; only `completeMultipartUpload` retries once (BN:block-node/cloud-storage-archive/src/main/java/org/hiero/block/node/cloud/storage/archive/BlockUploadTask.java:262-354; TempArchiveUploadTask.java:165-214). That block can be far below the ack watermark. Recovery is resubmitted with no delay, at most once per verified block (CloudStorageArchivePlugin.java:262-276, 474-487, 1057-1070).

**Verifier corrections.**

- Reachability. The default chart plugin list and `plugin-profile-lfh` contain no cloud plugin; `plugin-profile-rfh` has both cloud plugins but no `stream-publisher`. Only `plugin-profile-all` (documented as development/testing) or a custom list combines them. Both cloud plugins are inert unless S3 settings are populated. The ops doc describes the expanded-plugin coupling as intended and tells operators to size the retry window (BN:docs/block-node/operations/cloud-storage-expanded-plugin.md:9-14).
- path-1 cadence. Not "every 2-10 s for as long as it lasts". The first terminal failure ejects everyone; buffered entries then fire resets in bursts of about 5 per 10 s tick for about 60 s; after that each reconnecting CN streams for 60-70 s before being ejected again. The BN flaps for the duration of the outage. Behaviour against a black-holed endpoint depends on S3 client timeouts and was not verified.
- path-2. Transport failures (connection reset) do not take this path: `S3Client.request` wraps them in `UncheckedIOException`, which the task's catch misses, so the task fails and recovery runs without a failed notification. During a sustained outage blocks are stashed while recovery is pending, so PERSISTENCE_FAILED recurs once per recover-then-fail cycle, not per block.
- BACKFILL-sourced failures are ignored by the manager.

**Failure scenario.** A CN-facing BN runs the all-plugins profile. S3 returns 503 SlowDown for several minutes. About 60-70 s in, all CNs get EndOfStream(PERSISTENCE_FAILED), in-flight tracking is wiped, and `nextExpectedBlock` drops by up to 30 blocks (expanded) or a part's worth (archive). If several such BNs share the object store or region, all eject their CNs at once although all persist locally.

**Recommendation.** Do not let a secondary store fail the publish path. Have the manager act only on notifications from the provider(s) designated as the ack authority (use `blockProviderPriority` or an explicit required-provider set), or have secondary plugins emit a distinct notification that feeds metrics and health only. Ignore failures for blocks at or below `lastPersistedBlockNumber`; never lower `nextUnstreamedBlockNumber` below `lastPersisted + 1`. Retry part uploads with capped, jittered back-off and back off recovery resubmission. Keep a durable upload backlog (gap-bn-optional-plugins-ack-path-6). The `@todo(2240, 2236)` at LSPM:651 only covers marking the plugin unhealthy.

**How to test.** Real BN (profile all) + MinIO, 2+ publishers: pause MinIO for 5 minutes, and separately fail exactly one `UploadPart` with 503 via toxiproxy. Assert zero EndOfStream, continuing acks and that `nextExpectedBlock` never decreases. Repeat with a historic-volume write failure and with the failure injected for an already-acknowledged block.

#### spec-conformance-3, x-safety-6 — No version or capability negotiation, and a block that BNs refuse has no escape path

**Medium · partially-confirmed · both** · spec-conformance-3 also reported as x-lifecycle-upgrade-2. One pass kept x-safety-6 at high.

**What the code does.** The publish stream carries no protocol, HAPI or feature information in either direction. `EndOfStream.Code` has no "unsupported version" value (BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto:440-508). `serverStatusDetail` exposes `stream_proto_version`, but the CN only calls `serverStatus` and reads `next_expected_block` (CN:streaming/BlockNodeServiceConnection.java:326-331). The BN null-checks the header's `hapiProtoVersion` and compares it with nothing. Compatibility rests on documented flag days (BN:docs/block-node/operations/version-compatibility.md), a CI pin (`block-node-version=v0.47.0`, CN:.github/workflows/support/citr/.citr-env:8) and a comment-enforced mirror of `PublishStreamRequest` field numbers. Neither side counts failures per block, quarantines a block, or carries a "cannot ever accept" reason; block contents are identical on every CN, so every CN hits the same wall on every BN with the same build.

What actually happens on a skew (corrected by verification; `UNSUPPORTED_HAPI_VERSION` and `UNRECOGNIZED_PROOF_TYPE` are dead enum values that nothing produces):

| Change | BN outcome | CN reaction |
|---|---|---|
| New item, field >= 20, `field % 20` in 0, 19 or 3-15 | Tolerated by `BlockHasher.processFutureItem` (BN:verif/hasher/BlockHasher.java:331-383) | none |
| New item with field < 20 or category 1, 2, 16-18; REDACTED_ITEM; FILTERED_SINGLE_ITEM | `UNSUPPORTED_ITEM_TYPE` -> EndOfStream(ERROR) to all publishers, tracking cleared, no resend (BN:pub/LiveStreamPublisherManager.java:547-553) | 15 s cool-down, then the same block again |
| No TSS data (`currentTssData()` null), `UNKNOWN_ERROR` | `MISSING_VERIFICATION_DATA` -> same END_ALL/ERROR path (BN:verif/verifier/TSSVerifier.java:70-77) | same |
| Unknown proof type only | No verifier is created -> `MISSING_MANDATORY_ITEM`; streams stay open, ResendBlock issued indefinitely | resend loop, no EndOfStream, no cool-down |
| Hash-tree or TSS-library change; stale ledger id | `BAD_BLOCK_PROOF`: supplier ended, resend scheduled | transient, no cool-down; bounded only by 5 EndOfStreams per 30 s |
| Block above cumulative ceiling `server.maxMessageSizeBytes` (131,072,000) | `INVALID_REQUEST` (BN:pub/PublisherHandler.java:808-825) | transient; not reachable at the CN's 20 MB block limit |

**Consequences by mode.** Default: CNs keep running and prune unacked blocks; all affected BNs stop ingesting at the first refused block and need backfill or bucket recovery. GRPC-only: after 150 unacked blocks every CN parks (cn-block-buffer-1) until BNs are fixed. With `minAcksRequiredPerBlock=1` a single compatible BN per CN suffices; CN#28398 would raise that bar.

**Verifier corrections.** "No signal beyond logs" is overstated: the CN exports saturation and back-pressure metrics and the BN logs END_ALL at WARNING and counts `futureItemsRefused`. What is missing is a typed reason on the wire and a per-block "refused N times" signal. Reaching the failure needs a non-forward-compatible change activated on CNs before enough BNs upgrade.

**Recommendation.** Add an explicit handshake as the first stream message (publisher: node id, stream version, feature set; BN: supported range, limits such as max message and max block bytes, next expected block) and an EndOfStream code for "unsupported", carrying the failure type. Until then have the CN call `serverStatusDetail` during selection and exclude BNs with an older `stream_proto_version`. Count consecutive failures per block on the CN and alert well before saturation. Add a build-time check that `PublishStreamRequestBytes` matches `PublishStreamRequest`. Gate CN upgrades on BN readiness in the runbook.

**How to test.** Mixed-version soak: CNs at N+1 emitting an item in a refused category against half the BNs at N; measure time to steady state and whether any CN saturates. Repeat with a BN whose TSS data is absent, and a rolling BN upgrade under load in both orders.

#### bn-messaging-verify-persist-ack-5 — No back pressure from persistence to ingest

**Medium · partially-confirmed · BN** · also reported as bn-publisher-manager-7, x-liveness-7, x-performance-5

**What the code does.** Every notification send (verification results carrying the whole block, persisted results, stored/available-block updates, TSS updates, publisher status) is submitted to a single-thread executor with an unbounded `LinkedBlockingQueue` and then published into one 32-slot notification ring (BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/BlockMessagingFacilityImpl.java:290, 537-665; BN:block-node/app/src/main/java/org/hiero/block/node/app/DefaultThreadPoolManager.java:97). The slowest gating handler bounds the ring. Gating handlers do synchronous work on the ring thread: the files-recent write plus up to 1000 retention deletes, the historic staging write plus zipping, inline state apply, and the publisher manager's ack fan-out. When the ring is full the forwarder thread blocks, but senders do not: `SessionResultHandler` advances `lastVerifiedBlock` right after `outbox.send` (BN:verif/session/SessionResultHandler.java:277-291). The `VerificationOutbox` javadoc claiming "the send waits" is stale (BN:verif/VerificationOutbox.java:12-17). Upstream, each accepted block gets an unbounded `ConcurrentLinkedDeque`, there is no limit on in-flight blocks, and the handler carries a todo for the missing backlog pause (BN:pub/PublisherHandler.java:257-259). The message budget limits rate, not bytes or backlog.

**Verifier corrections.**

- Not every handler is gating. `ApplicationStateNotificationHandler.isGating()` returns false, so `BackfillPlugin` and `CloudStorageDownloadPlugin` are non-gating. The gating set is files-recent, files-historic, the publisher manager, verification, the app-state facility, state-management, cloud archive, cloud expanded and the backfill persistence awaiter.
- OOM is not the expected outcome. Only one copy of each block is forwarded, so the queue grows at the network block rate at most and only while a CN keeps streaming; CNs leave long before a 10 GB heap fills at realistic block sizes.
- The "4-6 ring events per block" and "about 15 s" figures are unverified estimates.
- That any gating handler can stall the ring is the Disruptor design. The defect is the unbounded queue in front of it removing back pressure and hiding the stall; there is no metric on its depth.

**Failure scenario.** The historic volume stalls for tens of seconds. The ring fills; `PersistedNotification`s stop reaching the publisher manager; acks stop for every CN on this BN although the recent tier is healthy. The BN keeps accepting blocks at full rate, so the only signal a CN gets is silence, which it detects slowly (cn-streaming-connection-2).

**Recommendation.** Separate the durability path (verification -> persistence -> ack) from informational notifications with its own bounded channel. Replace the unbounded executor with a bounded hand-off so a full ring blocks the verification success path, as documented. Move retention deletes and zipping off the handler thread. Implement the backlog pause. Add metrics for forwarder queue depth and verify-to-ack latency. Overlaps BN#3615/#3612, #3173.

**How to test.** Hang one notification handler (historic staging on a throttled device via dm-delay or cgroup `io.max`) while streaming 5-10 MB blocks; observe ack latency for all publishers and heap growth.

#### bn-server-runtime-4, bn-server-runtime-2 — No graceful shutdown: sockets close before EndOfStream, and SIGTERM does not reach an orderly stop

**Medium · bn-server-runtime-4 confirmed, bn-server-runtime-2 partially-confirmed · BN** · bn-server-runtime-4 also reported as x-lifecycle-upgrade-13

**What the code does.**

- **Shutdown ordering.** `BlockNodeApp.shutdown()` parks 500 ms, calls `serviceBuilder.stopAll()`, and only then stops plugins (BN:block-node/app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java:338-369). `LiveStreamPublisherManager.shutdown()` is written to send EndOfStream(SUCCESS) to every handler (BN:pub/LiveStreamPublisherManager.java:397-408), but by then the web servers are stopped and the sockets closed. There is no drain phase: nothing stops intake at a block boundary and waits for in-flight blocks to be verified, persisted and acked.
- **No shutdown hook.** No production BN code registers a JVM shutdown hook or signal handler (`main()` at :396-399 only constructs and starts). `shutdown()` is reachable only from plugin-initiated fatal paths. On SIGTERM only Helidon's own default hook runs, so no plugin `stop()` runs at all.
- **PID 1.** The default published image (target `base-image`, the chart's `image.repository`) uses `ENTRYPOINT /bin/bash -c "…/bin/app || sleep 30d"` (BN:block-node/app/docker/Dockerfile:95). Because of the `||` bash stays PID 1 and, by standard PID-1 semantics, does not forward SIGTERM (inferred, not run). The chart sets no `terminationGracePeriodSeconds`, preStop hook or command override, so a pod delete or helm upgrade most likely leaves the BN serving for 30 s and then SIGKILLs it. A crashed JVM is masked as "Running" by `sleep 30d` until liveness fails three times. The `full` image drops the `||`.
- **Stale doc.** BN:docs/block-node/troubleshooting.md:56 describes a SIGTERM shutdown log sequence that does not exist in the code.

**Verifier corrections.**

- "Application state is written only on orderly stop" is wrong: block ranges are also persisted on a 500 ms scan when the count crosses a 1000-block interval. Only the final flush is skipped.
- "Unpersisted blocks are lost and must be backfilled" is overstated: they were never acked, so the CN re-streams them.
- "On stop the BN sends EndOfStream(SUCCESS) immediately" (x-lifecycle-upgrade-13) is wrong in practice: the code intends it but cannot deliver it.
- The no-GOAWAY and 500 ms grace claims about Helidon were checked against 4.3.4 only.

**Failure scenario.** Routine BN upgrade: the pod is deleted, the BN keeps accepting blocks for 30 s while Kubernetes considers it terminating, then is SIGKILLed mid-block. Every CN sees a connection reset, classifies it as an error and applies a 15 s cool-down. The documented "zero-downtime" procedure (BN:docs/block-node/operations/zero-downtime-upgrade.md) is in fact CN-side failover to a second BN; the chart deploys one replica, and the restarted BN's gap is closed only by backfill, which is off unless sources are configured.

**Impact.** Every BN restart looks like a crash to its CNs, and every routine upgrade exercises the hard-kill restart-state bugs (BN#3249, #3240, #3814, #4114). No block loss while a second BN is configured.

**Recommendation.** Make the JVM PID 1 (`exec`, or tini) and drop `|| sleep 30d`. Register a shutdown hook that runs the orderly stop and disable Helidon's (`shutdownHook(false)`). Introduce a DRAINING state: readiness false; stop accepting new headers; send EndOfStream(SUCCESS) or a "going away" code at each handler's block boundary with a bounded timeout; wait for persistence of in-flight blocks; then stop the web server. Set `terminationGracePeriodSeconds` to cover the drain.

**How to test.** `kubectl delete pod` during steady streaming: measure time to process exit, whether the publisher received EndOfStream or a reset, and whether the last acked block equals the last persisted block after restart. Repeat with `docker stop` on the base image (exit code 137 expected today).

#### x-liveness-10 — ResendBlock for a still-buffered block has no rate limit

**Medium · partially-confirmed · CN** · also reported as x-security-9

**What the code does.** `handleResendBlock` sets `streamingBlockNumber` back to the requested block whenever it is still buffered, with no counter, stats call or close (CN:streaming/BlockNodeStreamingConnection.java:410-433). `handleSkipBlock` has no counter either. BehindPublisher (3 per 30 s) and EndOfStream (5 per 30 s) are bounded. On the BN, `endOfBlock` returns RESEND for the lowest entry in `blocksToResend` to whichever handler just completed a block (BN:pub/LiveStreamPublisherManager.java:327-351), `scheduleResend` has no per-block cap, and acks are clamped below the entry. The retryable failure types are `UNABLE_TO_PARSE`, `MISSING_MANDATORY_FIELD`, `MISSING_MANDATORY_ITEM`, `UNSUPPORTED_STREAM_FORMAT` and `CANCELLED` (:535-561). The comment at :506-511 acknowledges the missing penalty (`@todo(3436)`).

**Verifier corrections.**

- Loop shape: RESEND(N) -> CN rewinds -> one publisher's header N is accepted -> N fails again -> the next `endOfBlock` returns RESEND(N). Already-streamed blocks above N are answered with SKIP and about one new block is accepted per cycle, so the CN re-traverses a growing range.
- A BN-side backstop exists: `pruneStaleResendEntries` drops the entry once a persisted block is more than 100 ahead, but only if later blocks keep persisting while N is missing (not verified).
- Most version-skew failures map to END_ALL/ERROR, which the CN does rate-limit. Only the five types above take the unbounded path.
- Resend metrics already exist on both sides; what is missing is a limit and a close reason.

**Failure scenario.** Block N deterministically fails parsing on a BN build. Each CN finishes N+1, receives ResendBlock(N), rewinds and resends. No ack passes N-1. CNs spend about 150 s in the loop before the buffer action stage moves them to another BN with the same build.

**Recommendation.** Count ResendBlock per block and per BN; after a few resends of the same block in a window, close with a dedicated reason and cool down. On the BN, cap resend attempts per block and escalate to a code that says the block cannot be accepted here.

**How to test.** A BN test build that fails verification of one chosen block with `UNABLE_TO_PARSE` every time. Observe the CN for 10 minutes: resend count, time to switch, whether it abandons the BN.

#### cn-block-buffer-4 — Acked blocks are retained for only 10 blocks, so a lagging failover BN cannot be served

**Medium · partially-confirmed · CN** · also reported as bn-backfill-recovery-4. One pass confirmed it at high.

**What the code does.** With `minAcksRequiredPerBlock=1` the ack watermark is a single global maximum across BNs (CN:streaming/BlockBufferService.java:547-550). On the next 1 s tick every acked block below `min(highestAcked, highestBuffered) - 10 + 1` is pruned, with no check of buffer pressure and no per-BN cursor (:910-957). The buffer is budgeted for 150 blocks / 15 GB of unacked data, but acked data gets about 20 s. A BN whose `nextExpectedBlock` is below the earliest buffered block is rejected before connecting and cooled down (CN:streaming/BlockNodeConnectionManager.java:1357-1409). It therefore never receives EndStream(TOO_FAR_BEHIND), which is the BN's only on-demand backfill trigger (BN:pub/PublisherHandler.java:936-942). The BN's periodic scan runs every 60 s, so a backfill-fed BN can sit 30 blocks behind against a 10-block window; the bucket poller acts only when the bucket is at least 10 ahead. With defaults neither source is configured.

**Verifier corrections.**

- After the active BN dies, the window does not shrink further: the floor stays at its last ack minus 9. The secondary is rejected only if it was already more than 10 blocks behind at that moment. This is a double fault.
- A BN is lagging only if no CN streams to it; one CN having it as active target keeps it at the tip. The restart case is realistic; "all CNs prefer A" is a deployment assumption. With `minAcks=1` the manager keeps one stream and prunes all observers, so a shared lower-priority BN gets no live stream.
- The CN halt needs GRPC-only mode. By default blocks are pruned and the BN has a gap recoverable from files or bucket.
- An empty BN (`nextExpectedBlock == -1`) is always accepted.

**Impact.** A cheap missed opportunity: memory is already budgeted. Tracked in substance as BN#3839; CN#28398 would largely mitigate by keeping secondaries live-streamed.

**Recommendation.** Retain acked blocks by budget (until `maxBlocks`/`maxBytes` pressure requires eviction) or to the minimum cursor of BNs within a configurable lag. Raising `ackedBlocksToRetain` (a network property) is a zero-code interim step.

**How to test.** Two BNs per CN; hold the secondary 30-120 s behind (pause its backfill), kill the primary. Assert the secondary is accepted and caught up from CN buffers.

#### cn-connection-manager-3 — Config change, periodic reset and saturation move the stream to a different BN, including a lower-priority one, then flap back

**Medium · confirmed · CN**

**What the code does.** For `UPDATED_CONFIG`, `BUFFER_ACTION_STAGE` and `AUTO_RESET` the manager calls `selectNewStreamingBlockNode` with `AnyCriteria` (CN:streaming/BlockNodeConnectionManager.java:564-624). Candidates are nodes where `isStreamingCandidate()` is true, which excludes the active node (CN:streaming/BlockNode.java:238-240); the active connection's priority is not compared (:1570-1582). `isConfigUpdated()` returns true for any change, including adding an unrelated backup node (:718-778). `CONFIG_UPDATE`, `HIGHER_PRIORITY_FOUND` and `PERIODIC_RESET` carry no cool-down, so the old node is a candidate again as soon as it closes, `HIGHER_PRIORITY_FOUND` fires, and the CN switches back after the 10 s global cool-down. `isActiveConnectionAutoReset` tells the active connection to close at the block boundary before a replacement is found (:895-911). The TODO at :614-619 acknowledges the churn.

**Refinements.** The flap-back happens only when the interim node has strictly lower priority. For `BUFFER_SATURATION` the old node gets a 15 s cool-down. `UPDATED_CONFIG` is one-shot, so if the global cool-down is active on that tick the switch is skipped. "Network-wide wave" is overstated: `block-nodes.json` is per-node and the reset has 30 min jitter. With one configured node, auto-reset is break-before-make. Under `BUFFER_ACTION_STAGE` the trigger re-fires while saturation is steady or growing, so the CN can bounce every 10-15 s when it can least afford it.

**Failure scenario.** An operator adds a priority-3 backup to every CN. Each CN closes its healthy priority-1 stream at the next block boundary, streams to another node, then 10 s later returns. Two reconnects for a no-op change; the same double switch once per 24 h. No blocks are lost, but each switch runs the lifecycle paths with known races (CN#28495) and the 1 s status gate (CN#27604).

**Recommendation.** Switch only when the trigger concerns the active node: for config updates, only if its entry changed or a strictly better node was added; for periodic reset, re-open to the same node (make-before-break) unless a better one exists; never pick a worse-priority node over a healthy active connection except for saturation.

**How to test.** Two BNs at priorities 1 and 2 with a healthy stream to 1: append an unrelated third entry and assert zero closes. Set `streamResetPeriod` to 1 minute and assert the CN never streams to priority 2.

#### cn-connection-manager-7 — One active stream, cold failover, sequential probing on the monitor thread, latency unused for selection

**Medium · confirmed · CN**

**What the code does.** A CN holds one streaming connection (CN:streaming/BlockNodeConnectionManager.java:82). After it closes, the single `bn-conn-monitor` thread (200 ms tick) probes one priority group at a time; each batch blocks in `invokeAll` for up to `connectionManagementTimeout 3s + blockNodeStatusTimeout 1s + 500 ms` (:310-338, 1410-1435). It then builds a separate client for the publish stream (up to another 3 s); no HTTP/2 connection is reused between status and publish. Even if the chosen node has an observer connection, that is closed and a fresh stream built (:1232-1241). Within a group the choice is `Collections.shuffle` (:445-453); measured probe latency ranks observers only (:1318-1345), and the status response carries no load information.

**Refinements.** The monitor does not detect loss; connections close themselves and null the ref. It is the only thing that re-selects, so re-selection is delayed by up to 4.5 s while it sits in `invokeAll`. The 4.5 s per dead group is paid about once per 19.5 s, because an unreachable node gets a 15 s cool-down; it applies to black-holed nodes (refusals fail fast). `isHigherPriorityNodeAvailable` triggers such a probe while the active stream is healthy. With `minAcks > 1` observers exist, but failover is still cold. "No transport heartbeat by default" was not fully verified against Helidon protocol defaults.

**Impact.** Failover latency and ack tail latency, absorbed by the buffer; no block loss. A CN is as likely to pick a distant BN as a near one. Partly covered by CN#27449, #27604, #28398, #27337.

**Recommendation.** Keep a pre-opened READY (or ack-observing) connection to the next-best BN so failover is a promotion. Move probing off the monitor thread, probe all groups concurrently and take the best by priority then latency. Reuse one HTTP/2 connection per BN where ports match.

**How to test.** Three priority groups with the first two black-holed (DROP, no RST): measure time from loss of the active stream to the first item on the new one. Two same-priority BNs at 5 ms and 150 ms RTT: record which each CN selects over 100 failovers.

#### cn-block-production-2 — A local file I/O error poisons the block pipeline on the handle thread and starves the gRPC leg

**Medium · partially-confirmed · CN** · one pass rated it high

**What the code does.** Any exception inside `SequentialTask` (hashing, `FileBlockItemWriter.openBlock`/`writeItem`, or the gRPC leg) is latched in the per-block `pipelineFailure` and never cleared; later tasks skip hashing and writing (CN:app/blocks/impl/BlockStreamManagerImpl.java:1724-1764). Every `worker.sync()` then throws `IllegalStateException("Block stream hashing pipeline failed")` (:1639-1670). In `endRoundInternal` that happens after `lifecycle.onCloseBlock` and `state.commitSingletons` but before `BlockStreamInfo` is stored and before `writer = null` (:958-1021). A new writer and worker are created only when `writer == null`, and `shouldCloseBlock` stays true, so every later round re-runs `onCloseBlock`, commits and throws again. The exception escapes `Hedera.sealConsensusRound` and `DefaultTransactionHandler.createSignedState` uncaught (CN:platform-sdk/consensus-transaction-handling/src/main/java/org/hiero/consensus/transaction/handling/internal/DefaultTransactionHandler.java:383-390). `FileAndGrpcBlockItemWriter` calls the file leg first with no isolation (CN:streaming/FileAndGrpcBlockItemWriter.java:51-74). The CN never deletes completed `.blk.gz`/`.mf` files.

**Verifier corrections.**

- This is deliberate fail-fast, replacing an earlier deadlock (commit 2ba95b113d, #26239). The gap is the missing recovery or clean halt.
- The `prngSeed()` throw is swallowed by `doHandleConsensusRound`'s `catch (Throwable)`; only the `endRound` throw escapes.
- A plain disk-full often surfaces first in `closeCompleteBlock` on the proof path (about 5 MB of nested buffering). The poisoning is certain when `openBlock` fails (unwritable directory, read-only remount, EIO, fd or inode exhaustion) or a block exceeds the 4 MB outer buffer on a failing disk.
- The fleet-wide disk-fill scenario needs a prolonged, unattended uploader outage. A node on a full stream volume fails under the record stream too.
- Not traced: what the wiring framework does with the escaped exception.

**Impact.** One node closes no blocks, creates no signed states and streams nothing until restarted with the disk fixed. It is left half-alive, with a repeating exception and repeated `onCloseBlock` side effects, instead of cleanly halted. A transient I/O error that the intact gRPC leg could have survived still kills block production. Logged with `ALERT_MESSAGE` and at fatal level.

**Recommendation.** Isolate the legs in `FileAndGrpcBlockItemWriter` (catch per leg, mark it degraded, keep the other going, alarm), or fail fast and cleanly with an explicit status. Make block close exception-safe. Add free-space monitoring on `blockFileDir`.

**How to test.** Fill or remount read-only the `blockFileDir` volume on one node in `FILE_AND_GRPC`; assert the gRPC stream continues and the node either degrades or halts cleanly.

#### cn-block-production-3 — The pending-proof queue is unbounded and each pending file writer pins resources

**Medium · partially-confirmed · CN**

**What the code does.** `pendingBlocks` is an uncapped `ConcurrentLinkedQueue` with no per-block timeout (CN:app/blocks/impl/BlockStreamManagerImpl.java:230-234, 1059-1076). Each `PendingBlock` holds its writer until a signature on its hash or a later block's hash arrives. A pending `FileBlockItemWriter` keeps an open file descriptor, a 256 KB gzip buffer plus native Deflater memory, and up to 4 MB of unflushed content (CN:streaming/FileBlockItemWriter.java:372-377). The hinTS attempt timeout is one day and only removes a map entry. The only bound, `maxInProgressBlocks=5`, applies in GRPC-only mode. There is no direct gauge of depth or oldest age.

**Verifier corrections.**

- The self-ISS scenario does not occur. `SELF_ISS` moves the platform to `CATASTROPHIC_FAILURE` unconditionally, regardless of `haltOnAnyIss`; `Hedera` then calls `notifyFatalEvent()` and `awaitFatalShutdown()`, which drain every pending block to `.pnd` files and stop new blocks. The fence the original recommendation asked for exists.
- The PCES-replay scenario is largely mitigated: replayed rounds carry peers' partial signatures, so replayed blocks are proven during replay (medium confidence).
- The reachable case is a network-wide signing stall while consensus continues: one writer per 2 s block, about 1800 per hour, on every node in FILE or `FILE_AND_GRPC`. It aggravates an existing outage; it is not an independent trigger.
- In gRPC-enabled modes the in-progress saturation metric is an indirect signal; FILE mode has none.

**Recommendation.** Bound the queue: after K blocks or T seconds spill pending blocks to `.pnd.gz`/`.pnd.json` and release the writer. Export pending depth and oldest-pending age with alerts.

**How to test.** Drop partial-signature transactions for 30+ minutes under load in `FILE_AND_GRPC`; watch heap, fd count and the catch-up.

#### cn-tests-4 — Restart with a saturated persisted buffer in GRPC mode is untested, and a suite comment claims it stalls

**Medium · partially-confirmed · CN**

**What the code shows.** `testBlockBufferDurability` carries a note that the restart-plus-persistence flow is not tested because the node "enters back pressure before establishing a block node connection and stalls in CHECKING" (CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/suites/blocknode/BlockNodeSimSuite.java:237-246). The only coverage uses a mocked connection manager (CN:hedera-node/hedera-app/src/test/java/com/hedera/node/app/blocks/impl/streaming/BlockBufferRestartIntegrationTest.java:257-266).

**Verifier corrections.** The implied start-up ordering defect is not supported by production code:

- `ensureNewBlocksPermitted()` returns immediately until the buffer service is started, and the only production caller of its `start()` is `BlockNodeConnectionManager.start()`, which launches the monitor thread in the same call (CN:streaming/BlockNodeConnectionManager.java:269-279).
- Only the handle thread blocks. Ack processing and release of the future run on the buffer worker; connection selection runs on the monitor thread.
- Restored closed blocks can be streamed and acked without any new round.

So a restarted node sits in CHECKING until a reachable BN acks enough restored blocks to reach 85%, then resumes. It stalls permanently only via two conditions that are not restart-specific: every reachable BN already holds all buffered blocks, so nothing is sent or acked (CN#27620 / BN#3772; with `minAcks=1` there are no observers to send AcknowledgeOnly); or every reachable BN wants a block older than the earliest buffered one. Restart with a persisted saturated buffer is a natural trigger for the first. GRPC-only mode only.

**Recommendation.** Restore an end-to-end HAPI test (GRPC-only, persistence on, small `maxBlocks`): saturate, restart the CN with the BN down, bring the BN up, require ACTIVE within a bound. Cover both BN-behind and BN-ahead variants. Remove or correct the comment. Operator workaround today: delete the buffer directory or disable persistence before restart.

**How to test.** 4 CNs x 2 real BNs in GRPC-only mode: stop both BNs until all CNs are CHECKING, restart all CNs, start the BNs; assert all CNs reach ACTIVE and the BN chain is gap-free.

#### bn-messaging-verify-persist-ack-8 — Verification overload is converted into evictions and resend requests, not back pressure

**Medium · partially-confirmed · BN**

**What the code does.** The verification item handler only offers batches to an unbounded per-session deque (BN:verif/session/BlockSessionHandler.java:113-136), so it never slows the publisher. `ActiveSessionsBuffer.admit` never waits: at `activeSessionsBufferSize=101` (shared with backfill and cloud storage; BN:verif/VerificationConfig.java:38) it evicts the highest complete "stuck" session as CANCELLED (BN:verif/session/ActiveSessionsBuffer.java:101-121; OrderAwareEvictionPolicy.java:105-115). The publisher manager maps CANCELLED to a scheduled resend (BN:pub/LiveStreamPublisherManager.java:554-556). Each session holds the whole block in memory. When block N is missing at `lastVerified + 1`, every later block parks in the ordering stage (`parkNanos(500 us)` loop, no timeout).

**Verifier corrections.**

- This is deliberate, documented design (commit 9c346668, #3741): "An admission never waits for room"; evicting the highest stuck block is "the smallest rewind for a resend".
- The resend for an evicted block is not sent promptly: `nextBlockToResend()` returns the lowest entry, so every block end re-requests N and evicted blocks queue behind it.
- Stale pruning is weaker than stated: it runs only when a higher block persists, which cannot happen while N blocks verification unless backfill supplies higher blocks. `blocksToResend` grows without bound until N arrives.
- The overload is a head-of-line gap, not CPU saturation, on a single BN that is already stalled.

**Failure scenario.** Block N fails verification or its resend is slow. Blocks N+1..N+101 are received, hashed and parked (about 200 s). From then on each new block is fully received and hashed, then discarded at the next admission and added to the resend set. No acks are sent throughout. When N finally arrives, blocks above about N+100 must be re-obtained from CNs that may have pruned them; repeated RESEND(N) to CNs that no longer hold N also feeds CN#27644.

**Recommendation.** Bound verified-but-unreleased blocks with back pressure on the publisher (stop granting ACCEPT when more than K blocks wait behind a gap) instead of evicting complete work. Spool verified results to disk. Surface the gap in metrics. Related: BN#3615/#3612, #3173, #3996, #1478.

**How to test.** Drop or corrupt exactly one block N and keep streaming 5 MB blocks at 2x rate; measure evictions, ResendBlock count, heap and recovery time once N is supplied. Run with a large backfill in parallel.

#### bn-backfill-recovery-2 — Fresh BN: if a historical backfill block verifies first, the live path parks behind the full history

**Medium · partially-confirmed · BN** · originally rated high

**What the code does.** On an empty store `lastVerifiedBlock` is -1, and the first successful result from any source is adopted as the baseline, with no check against `earliestManagedBlock` or source (BN:verif/session/ResultOrderingManager.java:72-80). After that a block waits, with no timeout, whenever `blockNumber > lastVerified + 1`; publisher blocks always, backfill and bucket blocks too because `allSourcesRequireOrdering=true` (BN:verif/session/OrderingRules.java:97-106). `lastVerified` moves only by +1 per success or a stored-blocks roll-forward (BN:verif/session/SessionResultHandler.java:284-286). Backfill's gap scan uses `backfill.startBlock` (default 0), not `earliestManagedBlock`, as its lower bound (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:393, 407-409), and block 0 is fetched as a single-block chunk (BackfillRunner.java:423). `verification.firstOrderedBlock` does not help. A restart does not clear the state.

**Verifier corrections.**

- It needs non-default config: `earliestManagedBlock = M > 0`, `backfill.startBlock` below M, backfill sources configured, empty store. The default `earliestManagedBlock` is 0, the line in `lfh-values.yaml:10` is commented out, and the cutover guide tells Tier 1 operators to keep the default (BN:docs/block-node/operations/preparing-your-block-node-for-wrb-cutover.md:315).
- The publisher accepts a first CN block X on a fresh node only when X <= M; X > M gets BehindPublisher. So "accepted but never acked" needs M at or above the chain head, in which case the whole range is one HISTORICAL gap; there is no race between two workers.
- It is order-dependent. If a CN block verifies first, it becomes the baseline and historical blocks never wait. Backfill wins only if no CN streams within the 15 s initial delay, which is typical for a newly stood-up BN.
- Not determined: whether mainnet block 0 passes verification on a fresh node; the claimed 45 s live-tail timeout.

**Failure scenario.** New Tier 1 BN with `earliestManagedBlock=110,000,000` and peers holding history. At 15 s block 0 is fetched and verified; `lastVerified = 0`. A CN connects, its first block X is accepted, and its verification session parks because X > 1. Nothing above the historical cursor is persisted or acked until backfill has counted up to X-1, at under 10 blocks/s: months, or never if any historical block is unavailable.

**Recommendation.** Make the baseline explicit: initialise `lastVerifiedBlock` from `max(stored max, earliestManagedBlock - 1)` and never let a block below `earliestManagedBlock`, or a HISTORICAL backfill block, set it. Better, let historical backfill bypass ordering. Validate or document the pairing of `startBlock`, `earliestManagedBlock` and `firstOrderedBlock`. Workaround: `BACKFILL_START_BLOCK >= earliestManagedBlock`, or enable backfill only after the first live block persists.

**How to test.** Empty BN with `earliestManagedBlock=1000`, one peer holding 0..2000, a simulator publishing from 2001 whose first connection is delayed past `backfill.initialDelay`. Assert acks for 2001+ arrive within seconds.

#### bn-backfill-recovery-3 — The live tail wedges when the next contiguous block cannot be supplied or verified

**Medium · partially-confirmed · BN** · originally rated high

**What the code does.** A BN holding blocks up to N can advance only through N+1: the publisher answers any higher header with BehindPublisher (BN:pub/LiveStreamPublisherManager.java:1127), and verification parks any higher backfill or bucket block with no timeout. Backfill's selector deliberately picks the earliest block any peer has at or after the cursor (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/PriorityHealthBasedStrategy.java:57-74), so when no peer has N+1 it silently skips to N+k and fetches a 10-block chunk that can never be released. The runner waits about 45 s (10 blocks x 1 s x 3 retries plus 5 s and 10 s parks; BackfillRunner.java:287-312), abandons the gap, and lowers the high-water mark (BackfillPlugin.java:727-733); the next 60 s scan repeats the identical fetch. Backoff exists only for HISTORICAL gaps. Each round leaves up to 10 more parked sessions polling every 500 us until the 101-slot buffer evicts them. There is no "next block unobtainable" state or metric.

**Verifier corrections.**

- Not silent in logs: INFO lines ("did not persist", "Chunk ... did not fully persist", "Reset liveTailHighWaterMark") repeat each cycle, and `backfill_blocks_fetched` rises while `backfill_blocks_backfilled` stays flat.
- "Operator surgery" overstates it: `verification.allSourcesRequireOrdering=false` or a higher `verification.firstOrderedBlock` releases the parked blocks without touching the store.
- The CN upload bucket is already a source for exactly N+1 (cloud-storage-download, HEAD 232ca055, #4029/#4102), but it is opt-in and not in the default plugin list.
- The 53-hour retention scenario needs peers with no historic tier, which is not the default or LFH profile. More realistic triggers: peers started with a higher `earliestManagedBlock`, loss of the sole acknowledging BN with `minAcks=1`, or a deterministic verification failure of N+1.
- The stall is fail-safe and confined to one BN.

**Recommendation.** Add an explicit, observable "unfillable gap" state: after K failed rounds for the same next block raise a health/metric signal and, by operator policy, halt as unhealthy or accept a declared discontinuity (gap marker, baseline moved past it, hole kept as a HISTORICAL gap). Do not fetch blocks that cannot be released. Enable and harden the bucket source on Tier 1 nodes (BN#4080).

**How to test.** BN-A with blocks 0..100, peer BN-B started with `earliestManagedBlock=500` holding 500..1000, no publisher, 10 minutes. Assert a distinct signal and bounded peer traffic; today expect one identical 10-block fetch per minute.

#### bn-backfill-recovery-6 — A slow but progressing peer is never penalised and holds the single backfill worker

**Medium · confirmed · BN**

**What the code does.** A batch request may run for `grpcOverallTimeout` (900 s) as long as some response message arrives every `grpcInactivityTimeout` (60 s); there is no throughput floor (BN:block-node/base/src/main/java/org/hiero/block/node/base/client/BlockStreamSubscribeUnparsedClient.java:196-229). `fetchBlocksFromNode` retries the same peer `maxRetries` (3) times, each with a fresh 15-minute budget (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillFetcher.java:310-372). Any non-empty partial result is recorded without touching the failure count or backoff (:393-400, 463-472). Selection is strictly by priority; health and latency only break ties among equal priority (PriorityHealthBasedStrategy.java:111-146). Each scheduler has one worker thread. The HTTP/2 read timeout only triggers a ping.

**Refinements.** Worst case per chunk is 3 x 15 minutes plus 15 s. A peer delivering zero complete blocks is marked failed and backed off; the unpenalised case needs at least one block per chunk. A peer dribbling one message every 50 s delivers about 0.01 blocks/s, roughly 50x below production rate. The progress-based timeout came in with commit e261b3f8 (#4071); the missing floor is a gap in that design.

**Failure scenario.** The priority-1 peer is overloaded or far away. The BN never catches up while healthy priority-2 peers sit idle. No data loss; prolonged lag for a BN that depends on backfill. Peers are operator-chosen.

**Recommendation.** Add a throughput floor per request and fail over when it is missed; count repeated partial chunks as failures; scale the overall timeout with chunk size; let measured throughput outrank static priority once a peer is far below its siblings.

**How to test.** Toxiproxy between a BN and its priority-1 peer limiting it to 20 kB/s with a healthy priority-2 peer available; assert catch-up stays above the block production rate.

#### bn-server-runtime-6 — Dead CN connections are not detected by the server, and all services share one connection budget

**Medium · partially-confirmed · BN**

**What the code does.** The BN sets no keepalive tuning, read timeout or extended socket options (BN:block-node/app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java:277-286). Helidon never originates PING. The idle reaper (5-minute period, 120-minute timeout) calls `close(false)`, which only takes effect on the next inbound frame when a stream is open. Each listener admits at most `maxTcpConnections=1000` through a semaphore acquired before `accept()` (BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:45-49; ServiceBuilderImpl.java:394-416). With the base chart and code defaults the publisher port is null, so publish, subscribe and status share port 40840 and one budget, with no reservation or per-peer cap. Only `lfh-values.yaml:66` gives the publisher its own port (40984).

**Verifier corrections.**

- On Helidon 4.5.6 a detected connection close does notify open streams (`finish()` -> `closeFromConnection()`), so the stream thread exits and the slot is released at once. What still fails is that PBJ 0.16.4's `PbjProtocolHandler` has no close hook, so `PublisherHandler` gets neither `onError` nor `onComplete` and stays registered until its next write fails (BN:pub/PublisherHandler.java:778-802).
- The manager sends an ack to every handler on each persisted block, so after a FIN/RST a lingering handler is removed within about one block while the BN is ingesting. For a silent drop the bound is the TCP retransmission timeout (about 15 minutes on Linux defaults, inferred), not 2 h 11 min. The long window applies to connections the BN never writes to, or while it persists nothing.
- A dead handler holding the current block is bounded by the stall rule when other publishers exist (x-security-4).
- The link to BN#3571 (publisher port stops accepting handshakes after churn) is speculation.

**Failure scenario.** On a single-port deployment, subscriber or status clients that go quiet, or a deliberate 1000-connection hold, consume the listener's budget. CNs complete the TCP handshake (the kernel backlog is 8192) but never receive HTTP/2 SETTINGS, on every retry.

**Recommendation.** Aggressive TCP keepalive on publisher sockets (e.g. 30 s / 10 s / 3). An application-level inactivity timeout per publisher stream. Close PBJ pipelines from a connection-close hook. Default to a dedicated publisher port with its own budget and a per-address cap. Export active connections per listener.

**How to test.** Black-hole a publisher's packets mid-block and measure time until the handler is removed. Hold 1000 idle connections on the shared port and attempt a CN connect.

#### bn-server-runtime-8 — serverStatus throttle is keyed by remote IP, so CNs behind an ingress or load balancer share one bucket

**Medium · confirmed · both**

**What the code does.** The publish stream is `ThrottleExempt`, but CN selection depends on `serverStatus`, throttled per client at 50 requests/s, burst 20, 5 concurrent (BN:block-node/server-status/src/main/java/org/hiero/block/node/server/status/ServerStatusThrottleConfig.java:22-32). "Client" is the TCP peer address; the class comment records the proxy limitation as known (BN:block-node/spi-plugins/src/main/java/org/hiero/block/node/spi/throttle/RemoteAddressKeyExtractor.java:16-18, 43-54). The ops docs describe TLS terminating at an ingress or load balancer as the expected topology. `docs/block-node/configuration.md:367` also notes that a Kubernetes LoadBalancer Service with the default `externalTrafficPolicy: Cluster` SNATs source IPs; the chart has no knob for it. A rejection returns `RESOURCE_EXHAUSTED`. On the CN any exception from `serverStatus` returns `notReachable()`, with no status-code discrimination (CN:streaming/BlockNodeServiceConnection.java:293-366), and that applies a 15 s cool-down (CN:streaming/BlockNode.java:544-549).

**Failure scenario.** A mirror node, monitoring script or hostile client polls `serverStatus` at a little over 50/s through the same front door. CN probes get `RESOURCE_EXHAUSTED`; each removes the BN from selection for 15 s although its publish path is healthy. Established streams are unaffected; the harm appears when CNs need to (re)select, i.e. after a BN restart or a reconnect storm.

**Recommendation.** Exempt or separately budget CN callers (allow-list, or a distinct status port; `ServerStatusConfig.port` exists). Honour a trusted forwarded-address header or PROXY protocol when configured. Have the CN treat `RESOURCE_EXHAUSTED` as "reachable, retry later". Untracked.

**How to test.** Put the BN behind an HTTP/2 proxy, flood `serverStatus` at 200/s from one client, and observe CN connection-manager decisions for that BN.

#### x-lifecycle-upgrade-10 — The cutover overwrite is gated on config and a state flag, not on an upgrade boundary

**Medium · partially-confirmed · CN**

**What the code does.** `V0740BlockStreamSchema` is the latest BlockStream schema, so its `restart()` runs on every non-genesis start including RECONNECT. It overwrites `BlockStreamInfo` from `BlockInfo`, and archives block files out of the block directory, whenever `enableCutover` is true (the default) and `BlockInfo.previewStreamOverwritten` is false. It does not check `isUpgrade`, the trigger or `streamMode` (CN:app/blocks/schemas/V0740BlockStreamSchema.java:58-74, 166-221, 259). The marker that stops it re-running is persisted only if `isUpgrade && trigger != RECONNECT && trigger != GENESIS && streamMode != RECORDS` (CN:app/Hedera.java:1100-1107). The config seen at migration time is the bootstrap config (disk, env, system properties), not state-held overrides, so a node without an on-disk override sees `enableCutover=true`.

**Verifier corrections.** Not reachable on the intended path: an upgrade with `streamMode` BOTH or BLOCKS sets the marker with the overwrite, and genesis networks are pre-marked. It needs either `streamMode=RECORDS` with `enableCutover=true` on an upgraded network (marker never set, so every later single-node restart re-overwrites from a newer `BlockInfo`), or a per-node config mismatch before cutover. The consequence is a node-local state divergence (ISS on the restarting node) plus block files moved to the archive directory, not a network fork. The ISS itself was not reproduced. The rehearsal resources pin the flag explicitly per release.

**Recommendation.** Bind the overwrite to the same predicate as the marker and perform both in one place. Default `enableCutover` to false. Fail fast at startup when the overwrite would run on a non-upgrade start.

**How to test.** On a pre-cutover network with `enableCutover=true` in each stream mode, restart one node without upgrade and assert no ISS and an unchanged `BlockStreamInfo`; then run the real cutover with one node down and bring it back via reconnect.

#### gap-cn-wrb-precutover-stream-1 — WRBs have no durable sink on the CN

**Medium · partially-confirmed · CN** · originally rated high

**What the code does.** With `blockStream.streamWrappedRecordBlocks=true` (default false), the `@Named("wrb")` writer is always a bare `GrpcBlockItemWriter`, so a WRB lives only in the in-memory buffer (CN:app/blocks/BlockStreamModule.java:122-131). In `FILE_AND_GRPC` the file writer stores normal/preview blocks and stops forwarding them to gRPC (CN:streaming/FileAndGrpcBlockItemWriter.java:45-74). Back pressure is always off in this phase, so unacked WRBs are pruned at 150 blocks, closed ones at TRACE. The BN bucket-recovery plugin reads `.blk.zstd` objects from the normal block upload, which never contains WRBs.

**Verifier corrections.** The WRB is derived data: the record file and signatures it wraps stay durable, and the record stream is still authoritative before cutover. A gap needs every BN to miss the range; a single BN outage heals by peer backfill. Pruning is visible through the pruned-blocks and saturation metrics and a WARN when a wanted block is no longer obtainable. Offline wrap and push tooling exists (BN:tools-and-tests/tools/src/main/java/org/hiero/block/tools/blocks/PushWrappedBlocksCommand.java). The "5 minutes" figure assumes 2 s record blocks.

**Failure scenario.** Pre-cutover, all BNs are unreachable for 6 minutes. Every CN prunes WRBs older than 150 blocks. When the BNs return, every CN answers TOO_FAR_BEHIND and peer backfill has no source. The range must be re-wrapped offline before BNs can resume contiguously.

**Recommendation.** Give the WRB path a file sink (separate directory or suffix), or size WRB retention in hours by bytes. Log unacked prunes at WARN with a counter. Document and test the offline re-wrap procedure.

**How to test.** BOTH + `FILE_AND_GRPC` + WRB streaming against a real BN; stop the BN for 6 minutes under traffic; assert it reaches the CN tip with no manual step.

#### gap-cn-wrb-precutover-stream-2 — WRB chain values rest on jumpstart config and a 10-block vote, and the cutover seeds the native chain from whatever state holds

**Medium · partially-confirmed · both** · one pass kept it at high for irreversibility

**What the code does.** The RSA signatures in a WRB proof cover only the legacy record-file hash (BN:verif/verifier/RecordFileSignedPayload.java:37-40). The footer's `previousBlockRootHash` and all-previous-roots tree are signed by nobody, and the BN only length-checks them. Their source of truth is the jumpstart properties plus `MigrationRootHashVote`:

- `V0760BlockRecordSchema` sets the voting deadline to `lastBlockNumber + 10` record blocks and, while `jumpstart.blockNum > 0`, resets `votingComplete=false` on every upgrade (CN:app/records/schemas/V0760BlockRecordSchema.java:47-91). A value needs more than 1/3 of weight before the deadline; later votes are ignored (CN:app/records/handlers/MigrationRootHashVoteHandler.java:79-85, 154). There is no retry without another upgrade.
- After a missed deadline each node streams WRBs from in-memory values that are written to state only while `votingComplete` (CN:app/records/impl/BlockRecordManagerImpl.java:333-394, 876-894, 1052-1065).
- A null migration result means no vote. The migration returns null on any validation miss. V0760 deletes the hashes file when `writeWrappedRecordFileBlockHashesToDisk=false` (the default), and the file is truncated after a successful run.
- The match check is skipped when either `currentBlock*` hash is empty and covers only block N's content hashes.
- At cutover, V0740 copies the wrapped intermediate hashes and leaf count, and `BlockStreamManagerImpl` (:445-459) takes the first native parent hash from `BlockInfo`, with no check of `votingComplete` or leaf count (CN:app/blocks/schemas/V0740BlockStreamSchema.java:66-71).

**Verifier corrections.**

- The stale-cutover scenario needs an intermediate upgrade that still carries the jumpstart properties. The rehearsed three-stage procedure goes jumpstart to cutover directly, clears the properties, and sets `writeWrappedRecordFileBlockHashesToDisk=true` during the jumpstart stages.
- The outcome is deterministic across nodes (state-derived): no fork or halt, but a permanent hole in the hash chain committed under TSS signatures. In-memory chains diverge per node only after a restart re-seeds from frozen state.
- The "patchwork footers" scenario needs more than 2/3 of weight to lack a valid hashes file; it yields two chain classes, not one per node, and reaches BNs only with WRB streaming on.
- A reachable case that was understated: if the vote misses the 10-block deadline in the jumpstart release itself, state stays at defaults (leaf count 0) and a restarted node re-seeds from them.

**Recommendation.** Make vote failure loud and blocking for WRB streaming, and allow a re-vote. Refuse the cutover overwrite when `votingComplete` is false or the wrapped leaf count does not match the expected block count. Do not reset voting on upgrade unless the jumpstart block number changed. Make the match check mandatory. On the BN, check each WRB footer against its stored previous root; it is the only possible authentication of these fields.

**How to test.** Solo upgrade chain: jumpstart release, a second upgrade with jumpstart properties unchanged, then the cutover; compare native block N+1's footer with a `.rcd` replay. Separately a 4-node jumpstart where 3 nodes have a gap in the hashes file.

#### gap-cn-wrb-precutover-stream-3 — After cutover in BOTH mode the CN keeps streaming WRBs, and the BN accepts WRB or native proofs interchangeably

**Medium · partially-confirmed · both** · originally rated high

**What the code does.** WRB emission is gated on `streamWrbEnabled` (cached at construction), voting state and non-empty records; it never checks `BlockInfo.previewStreamOverwritten` (CN:app/records/impl/BlockRecordManagerImpl.java:880-888, 1051-1066). The cutover overwrite is driven by `enableCutover` (default true), not `streamMode`, so it can run while the network is in BOTH with WRB streaming on. From then on record blocks and native blocks advance in lockstep with the same numbers (CN:app/Hedera.java:1774-1779); the CN streams WRB N+1, N+2, ... while `FileAndGrpcBlockItemWriter` keeps the native, state-committed blocks off gRPC. The BN picks the verifier per proof oneof with no rule tying proof type to block number (BN:verif/verifier/BlockVerifier.java:99-135) and never compares `previousBlockRootHash` with the stored predecessor.

**Verifier corrections.** This needs three settings together on a post-cutover network: `streamMode=BOTH`, `enableCutover=true`, `streamWrappedRecordBlocks=true`. The rehearsed rollout pins `enableCutover=false` during the BOTH stages and flips all three in one upgrade. The residual risk is omitting one explicit `enableCutover=false` line. Native blocks remain on CN disk, so the range is recoverable manually. After cutover the wrapped fields in state are frozen while the in-memory hasher advances, so a restart in this mode would appear to break even the WRB chain's own continuity (re-seed path not fully traced). The mixed-population case needs node-local overrides of a network property; unverified. End-to-end acceptance by the BN's RSA verifier was not traced.

**Recommendation.** Stop WRB emission once `previewStreamOverwritten` is true and refuse to start with the inconsistent combination. Tie the cutover to `streamMode=BLOCKS` or default `enableCutover` to false. On the BN, record the cutover height, reject `signedRecordFileProof` above it and native proofs at or below it, and enforce previous-hash linkage.

**How to test.** Solo upgrade with the three settings against a real BN. Inspect the proof type and footer linkage of blocks stored after the cutover height, then switch to BLOCKS and check continuity.

#### gap-cn-wrb-precutover-stream-4, gap-x-concurrency-2-2 — A WRB whose signature list fails or never completes has no terminal state

**Medium · partially-confirmed · CN** · gap-cn-wrb-precutover-stream-4 was originally rated high

**What the code does.** With WRB streaming on, each closed record block is opened in the buffer with header and record-file item, its writer is registered in `openWrbWriters`, and only then is signing requested (CN:app/records/impl/BlockRecordManagerImpl.java:876-893). Footer, proof and close happen only on the success path of `recordFileHashFuture -> sign -> finishWrappedRecordBlockWithSignatureList` (:900-990). No failure path closes or discards the block, removes the writer, or completes `noOpenWrbWritersFuture`:

- the record-file hash future fails;
- `sign` throws ("RSA signing context not ready"; CN:app/tss/DualBlockHashSigner.java:60-63), converted to failed futures after the block is already open;
- the signature list fails `parseStrict`, after the footer has been written;
- platform status BEHIND cancels every in-flight RSA signing (CN:app/Hedera.java:807-811); the handler treats that as expected and only logs;
- the list never reaches the threshold: the 1-day timer in `RsaContext` only logs and removes the map entry, never completing the future (CN:app/hints/impl/RsaContext.java:50, 201-216).

The node's own signature is submitted once and silently skipped when the platform is not ACTIVE, CHECKING or FREEZING. Closes reach the buffer in completion order, with no queue or fallback (unlike the TSS path, no later block can prove an earlier WRB).

**Verifier corrections.**

- "Every later freeze waits 60 s" is wrong: `openWrbWriters` is in-memory, so it is the next freeze in that process lifetime, which then proceeds with a WARN.
- "Stuck until restart" is not general. An ack above the streamed block or a SkipBlock moves the worker past N, and the acked open block is pruned. The stall persists only if this CN is the BN's sole publisher or the failure is network-wide.
- A network-wide unsigned WRB needs nodes with at least half the weight to fail to gossip their signature for the same block; signatures are incorporated at pre-handle by default, so this is plausible only around mass restart or BEHIND events. No default-config trigger was demonstrated.
- Completing the future exceptionally on timeout would not help by itself, because the `exceptionally` block only logs.
- The record stream is unaffected and WRBs can be re-wrapped offline.

**Recommendation.** Give WRB blocks a terminal state on every failure path: retry signing, or remove the buffer block with an explicit skip marker and remove the writer. Do not open the buffer block before `sign` returns an attempt. Fail the RSA future on a timeout sized to the buffer horizon. Clean up on the BEHIND cancellation path. Resubmit the local signature when the list is still short. Add a metric for open WRB writers and their age.

**How to test.** Multi-node BOTH + WRB network: make the RSA signer fail or cancel for exactly one block on one node, and separately suppress signature submission on a majority of weight for one block. Assert later blocks still reach the BN, the BN learns block N is unavailable, and a subsequent freeze does not wait 60 s.

#### gap-x-multi-ack-observer-mode-1, gap-x-multi-ack-observer-mode-2, gap-x-multi-ack-observer-mode-3, gap-x-multi-ack-observer-mode-6 — Multi-ack / observer mode (`minAcksRequiredPerBlock > 1`) is a liveness cliff with several hidden dependencies

**Medium · partially-confirmed · CN (gap-x-multi-ack-observer-mode-2: both; gap-x-multi-ack-observer-mode-6: BN)** · the first two were originally rated high; one pass kept gap-x-multi-ack-observer-mode-1 at high

None of this is reachable at the HEAD default of 1, where observers are pruned and the fast path bypasses the per-endpoint map. It becomes live if CN#28398 (default 3) lands or an operator raises the value. For k = `minAcksRequiredPerBlock`:

**gap-x-multi-ack-observer-mode-1: Fewer than k acking endpoints freezes the watermark.** The watermark is the k-th highest non-expired per-endpoint value; with fewer than k the method logs a WARN and returns (CN:streaming/BlockBufferService.java:545-604). There is no degraded mode, deadline or override, and nothing validates k against the per-node `block-nodes.json` entry count, so BN-failure tolerance per CN is (configured BNs - k). Verifier correction: the freeze does not wait for the 60 s expiry. With exactly k sources the stale watermark of the silent one is still counted, so the watermark stops at its last ack; a BN that stays connected but stops acking freezes it indefinitely, because expiry is set only on disconnect. In GRPC-only mode the buffer fills in about 5 minutes and the node parks. In the default mode unacked blocks are pruned and, while saturation is at or above 50%, the monitor re-selects the streaming node every 10 s, displacing a healthy streamer if another candidate exists (e.g. k=3 with two BNs up; not in the 2-BN, one-down case). The TODO at CN:streaming/BlockNodeConnectionManager.java:614-620 admits an observer shortage is handled by switching the streamer. The rolling HAPI test expects the stall ("PendingAck: 10") and only checks recovery before the buffer fills.

**gap-x-multi-ack-observer-mode-2: Quorum progress depends on someone else delivering blocks to the observed BNs.** An observer only sends `AcknowledgeOnly(lastProduced)` (CN:streaming/BlockNodeObservingConnection.java:226-310). On the BN, `handleAcknowledgeOnly` acks only if it already holds the block; when behind it only logs at DEBUG, with no backfill trigger and no behind indication (BN:pub/PublisherHandler.java:484-521). An observed BN acks N only if another CN streams N to it or its backfill fetches it (sources off by default; 60 s scan). Verifier corrections: observer candidates are status-probed and range-filtered, so a never-fed BN yields no observer rather than an idle loop (same outcome: no quorum); a disconnected endpoint expires about 90 s after its last ack, not 60 s; at 50% saturation the CN may move its stream to a starved in-range BN and feed it, then flap back. The multi-ack HAPI tests pass only because priorities are rotated so every BN has a streamer.

**gap-x-multi-ack-observer-mode-3: The streamed-to BN is not part of the quorum.** The observer target is k, on BNs other than the streamed one, so observers alone can advance the watermark (CN:streaming/BlockNodeConnectionManager.java:939-946). (a) Pruning removes acked blocks below `watermark - 10 + 1` without regard to the stream cursor, so a slow-but-progressing stream, a catch-up start, or a ResendBlock more than about 10 blocks behind ends with TOO_FAR_BEHIND although the CN could have kept feeding that BN. (b) Saturation is computed from the quorum watermark, so a streamed BN that accepts data but never acks is not replaced until the 24 h reset. The only GRPC-mode multi-ack test sets `ackedBlocksToRetain=125`, which hides (a). The 30 s BN penalty example is weak; it more likely trips the send timeout first.

**gap-x-multi-ack-observer-mode-6: Observer mode multiplies BN handler fan-in.** `HandlerMode.PASSIVE` is a gauge only; a passive publisher is a full entry in `handlers` and `handlerFlowState`, with no BN-side cap or idle timeout (BN:pub/PublisherHandler.java:420-470; LSPM:227-248). Each CN holds up to k+1 publish streams, so with few BNs every BN carries a handler per CN. That scales the blocking ack fan-out (bn-publisher-handler-3) and the END_ALL blast radius, and it pushes every BN past the 10-handler threshold at which the aggregate flow-control latch (bn-publisher-handler-1) becomes possible and permanent. Verifier correction: a BN with fewer than 10 handlers "could never have tripped", not "would have recovered". Passive handlers consume almost no budget themselves, so the first trip still needs about 10 saturating handlers in one tick.

**Failure scenario.** GRPC-only mode with k=2. A group of CNs each list the same two BNs. One BN is restarted for an upgrade that takes more than 5 minutes. Every CN in the group has one acking endpoint, each buffer reaches 100%, and the handle threads park, for an outage that k=1 would have ridden through. With a shared priority-1 BN and unfed lower-priority BNs, the same freeze occurs with every BN healthy.

**Recommendation.** Do not raise the default until there is an explicit degraded mode (after a deadline fall back to `max(1, reachable sources)` with a loud metric, or require "k of the configured and reachable set"). Warn at config load when configured BNs < k+1. Do not treat a quorum shortfall as a reason to switch the streamer. Make the extra custody copy something the CN causes: stream to k BNs, or have the BN treat `AcknowledgeOnly(N)` ahead of its tip as a backfill trigger and reply "behind". Tie pruning to `min(quorum watermark, streaming cursor)` within a bound, or raise `ackedBlocksToRetain` when k > 1. Give the streamer its own ack deadline. Fix the aggregate latch first and keep passive handlers out of flow-control arithmetic. Expose a gauge of non-expired ack sources versus k.

**How to test.** 4 CNs in GRPC-only mode with k=2 and default timers, 2 BNs each: hold one BN down for 10 minutes. 30 simulated CNs with one shared primary and k=2 against 3 real BNs, with and without backfill sources. k=2 at the default `ackedBlocksToRetain=10` with the streamed link throttled below block rate for 60 s. BN soak with 30 publishers of which 20 are AcknowledgeOnly-only.

#### gap-x-quiescence-idle-windows-1 — An abandoned block is recovered only when later blocks complete, never by time

**Medium · partially-confirmed · both** · originally rated high

**What the code does.** After `blockIsEnding()` the abandoned block sits in `blocksToResend`. That set is consulted only when a publisher offers that exact header, or as the return value of `endOfBlock` when some handler finishes another block (BN:pub/LiveStreamPublisherManager.java:327-370, 1099-1112). Nothing pushes ResendBlock to an idle connected publisher. If the BN is not told of the disconnect, the stall rule needs a block at least 4 higher to complete or persist. `nextExpectedBlock` is advanced on header accept and not moved back on abandon. On the CN a SkipBlock advances the cursor with no re-offer (CN:streaming/BlockNodeStreamingConnection.java:383-401), a new connection starts at the BN's `nextExpectedBlock` (CN:streaming/BlockNodeConnectionManager.java:1205-1215), and one or two unacked blocks never reach the 75-block trigger.

**Verifier corrections.**

- The open-ended delay needs block production to pause: `quiescence.enabled=true` (default false, no production override in the repo) or a network-wide stall. With a block every 2 s the exposure is one to four block periods.
- A reconnect path that does re-offer the block exists: `wantedBlock()` expires after 2000 ms, and a connection created with -1 starts at the latest produced block.
- Greedy backfill is on by default and clears the entry within about a minute where peer sources are configured.
- Nothing is lost: the CN keeps the unacked block, and other BNs are unaffected.
- That exactly one block completes per wake cycle ("up to four wake cycles / days") was not demonstrated. A restart of the ACCEPT holder may itself generate rounds; a plain stream drop is the simpler trigger.

**Failure scenario.** Quiescence enabled. Block N+1 is open across a quiet window; CN-A holds ACCEPT, the others were skipped to N+2. CN-A's stream drops. The BN schedules N+1 for resend but asks nobody. The network wakes for one transaction, N+1 closes, and it quiesces again. No CN offers N+1 and no block completes, so that BN neither persists nor serves the block until the next wake.

**Recommendation.** Make recovery time-driven: when a block enters `blocksToResend`, send ResendBlock to a connected handler immediately and retry on a timer; add a wall-clock bound to the stall rule; move `nextExpectedBlock` back on abandon. On the CN, start from `min(BN nextExpectedBlock, earliest unacked closed block)` and add an ack deadline per closed block. Fix before quiescence is enabled anywhere with BLOCKS mode.

**How to test.** Real BN plus 3+ CNs with quiescence on. Let the network quiesce, kill the CN holding ACCEPT for the open block, submit one transaction, and assert the BN acks and serves that block within 10 s. Repeat with the connection black-holed.

#### gap-x-tss-proof-liveness-1 — The signing liveness margin can be far smaller than the consensus margin

**Medium · partially-confirmed · CN** · originally rated high

**What the code does.** A block signature completes only when valid partial-signature weight is strictly greater than `floor(totalWeight / signingThresholdDivisor)` (default 2), where `totalWeight` is the full target roster weight but only scheme members can contribute (CN:app/hints/impl/HintsContext.java:442-443, 737). Once the key grace period ends (`transitionHintsKeyGracePeriod=300s`, bootstrap 60 s) preprocessing starts with valid-key weight of `floor(2T/3)+1` (CN:app/hints/impl/HintsControllerImpl.java:571-583). With coverage c, signing tolerates losing only c - 1/2 of weight among members, as little as about 1/6, against a consensus budget of just under 1/3. The code only logs a WARN at coverage of 5/6 or below (HintsContext.java:229-243); nothing refuses the scheme, extends the grace period or lets late nodes join mid-scheme.

**Verifier corrections.** Coverage is not re-rolled at every staking period. hinTS keys are persisted in state per (partyId, numParties, crsId) and reloaded by each new construction, so for a weight rotation with unchanged membership the "all nodes have published" branch fires at once with full coverage, regardless of who is restarting. Low coverage arises only when nodes have no stored key for the current CRS and party size and miss the whole grace window: bootstrap or TSS enablement at cutover, a new CRS after party-size growth, or newly added nodes. It normally heals at the next construction. The network halt needs GRPC-only mode; the "parks after 5 unproven blocks / 10 s" figure was not traced here (see gap-x-tss-proof-liveness-2).

**Failure scenario.** At TSS enablement a group with 30% of weight misses the 60 s key window. The scheme is adopted at 70%. Members holding 21% then go offline, within the consensus fault budget. Consensus continues but signer weight is 49%, so no block can be proven until members return or the next construction hands off.

**Recommendation.** Treat coverage as a liveness parameter: require at least 5/6 before preprocessing starts, or keep the previous scheme when the candidate's coverage is lower. Add a late node by a follow-up construction as soon as its key is published. Export coverage and current signer margin as metrics. Most relevant for the cutover/bootstrap window.

**How to test.** Hold about 30% of weight down across a construction for which those nodes have no stored key until the scheme is adopted, bring it back, then stop members with about 20%. Assert proofs keep being produced.

#### gap-x-tss-proof-liveness-3 — A lost or unreadable hinTS BLS key is silently replaced, and the node submits invalid partial signatures indefinitely

**Medium · confirmed · CN**

**What the code does.** `signWithBlsPrivateKey` goes through `getOrCreateBlsPrivateKey`, which returns the newest key at or below the construction id or, if none is found or the file cannot be read (missing directory, I/O error, permission-check failure), generates a fresh key with one INFO line (CN:app/tss/SequentialContentManager.java:74-79, 141-159, 207-217; CN:app/hints/impl/HintsKeyAccessorImpl.java:45-53). The key lives under the node-local relative `tss.tssKeysPath` (default `data/keys/tss`). The scheme in state still holds the hinTS key derived from the old private key, so every partial signature the node produces fails `verifyBls` on every peer and on itself. Peers drop it with no log above DEBUG (CN:app/hints/handlers/HintsPartialSignatureHandler.java:116-123, 233-245); there is no rejected-partial counter or per-node participation metric (CN:app/hints/impl/HintsSigningMetrics.java). `submitPartialSignature` does not verify its own output, although `KeyProvenanceSigner` (:120-127) does on the provenance path. It does not heal at the next construction: publications in state for the same party count and CRS are reused, and a node republishes only when state has none for it (CN:app/hints/impl/HintsControllerImpl.java:707-708). `nextKey` rotation exists in the store but is never triggered.

**Failure scenario.** An operator rebuilds a node from a state snapshot onto a new host and restores the signing keys but not `data/keys/tss/hints`. The node starts cleanly, reaches ACTIVE and takes part in consensus normally, but contributes no signer weight. If the same procedure is applied across a fleet until affected weight reaches the threshold, every block becomes unprovable with consensus healthy and no metric pointing at the cause. The fleet-wide case needs a correlated operator error; the GRPC-mode park claim was not traced here.

**Recommendation.** Never create a key at signing time. If state holds a publication for this node and the matching private key is missing, fail loudly and do not submit. Verify the node's own partial signature before submitting. Add counters for rejected partial signatures per creator and a "last valid partial signature" gauge per node. Provide a supported way to republish a key into the next construction.

**How to test.** On a 4-node network delete `data/keys/tss/hints` on one node and restart it. Assert an alert on that node and a rejected-partial metric on peers; repeat on a second node.

#### gap-x-tss-proof-liveness-4 — Signing attempts have no lifecycle

**Medium · partially-confirmed · CN**

**What the code does.**

- **Single submission.** The local partial signature is submitted once at block close. If gossip is unavailable the submission is skipped and the returned future completes normally (CN:app/hints/impl/HintsServiceImpl.java:204-220; HintsSubmissions.java:143-163). Nothing resubmits.
- **No cleanup on completion.** `incorporateValid` completes the future but neither removes the entry nor cancels its timer; removal happens only when the 24 h timer fires, and that timer never completes or fails the future (CN:app/hints/impl/HintsContext.java:53, 606-621, 717-758). At a 2 s block period that is about 43,200 retained `Signing` objects and scheduled tasks on a single-thread scheduler.
- **Peer-created attempts.** Pre-handle creates a `Signing` for any (message, constructionId) carried by a partial signature that BLS-verifies under its creator's key, with no check that the message is a block hash this node expects and no per-creator cap (CN:app/hints/handlers/HintsPartialSignatureHandler.java:195-213).
- **No fallback in the block manager.** A cancelled or failed future is only logged (CN:app/blocks/impl/BlockStreamManagerImpl.java:1079-1182).

**Verifier corrections.** The "100-200 MB" heap figure is an estimate; it is a bounded steady-state cost, not a leak. The abuse case needs a Byzantine roster member producing valid signatures under its own key; the 1,000/s rate was not verified. A single node's skipped signature does not stop a block being proven, and the skip is logged at INFO. All signings are cancelled and removed on BEHIND and on `stop()`. This is adjacent to the publish protocol, affecting only time-to-proof.

**Recommendation.** On completion cancel the timer and replace the entry with a short-lived tombstone. Bound attempts created from peers' messages (a window around locally expected hashes, or a per-creator cap). Fail the signature future after a bounded time so the block manager can alert or resubmit. Resubmit the local signature for pending blocks on becoming ACTIVE.

**How to test.** A 24 h soak with a heap histogram showing the retained `Signing` count; a fuzz test submitting valid partial signatures over random messages from one node while watching peers' heap.

#### gap-x-tss-proof-liveness-5 — The BN accepts publishers and whole blocks while holding no ledger id, then ends every publisher on every block

**Medium · partially-confirmed · BN**

**What the code does.** The ledger id is all the BN needs to verify TSS proofs across hinTS rotations. In-stream it is looked for only in block 0 and only while no TSS data is held (BN:verif/hasher/BlockHasher.java:268-276). The other sources are the persisted bootstrap file and peer BNs, polled only when `roster.bootstrap.tss.blockNodeSourcesPath` is set (default empty; BN:block-node/roster-bootstrap-tss/src/main/java/org/hiero/block/node/roster/bootstrap/tss/RosterBootstrapTssPlugin.java:149-175). On mainnet the ledger id is published in the TSS adoption transaction long after block 0 (BN:docs/block-node/Cutover-Process.md:131-132), so the in-stream path cannot fire. Nothing gates ingest on the data: verification checks at start only that the native library loads, and the publisher and health plugins never look at `TssData`. A BN without it accepts whole blocks and fails each with `MISSING_VERIFICATION_DATA`, mapped to END_ALL (BN:verif/verifier/TSSVerifier.java:70-77; BN:pub/LiveStreamPublisherManager.java:547-553). Verification always uses the single current `TssData` regardless of `validFromBlock`, and both installers accept only a strictly later one.

**Verifier corrections.** `serverStatusDetail` does already expose `tssData`, and the operator docs use it as the pre-cutover check; the gap is that neither the BN (readiness, admission) nor the CN acts on it. Dependence on the bootstrap file is the documented cutover design, and replacing a wrong value is a documented reset procedure. A BN that was offline across a hinTS rotation is not affected. The CN-side reaction was not traced in this pass.

**Failure scenario.** Cutover day: a BN was provisioned without the bootstrap file or lost it with the volume. It reports healthy. Each CN that selects it uploads a full block and gets EndOfStream(ERROR) along with every other publisher, then retries after its cool-down for as long as the BN is in its config.

**Recommendation.** Scan every verified block, not only block 0, for a `LedgerIdPublication` when none is held. Until a ledger id is held, report not-ready and refuse publish streams at the first header with a specific code. Expose "ledger id present / validFromBlock" as a metric.

**How to test.** A BN with no bootstrap file and no peers against a network whose first TSS block is not block 0; connect two publishers and assert it refuses them up front or reports not-ready.

#### gap-cn-iss-fatal-path-1 — After a network rollback the BN keeps the abandoned fork

**Medium · partially-confirmed · both** · originally rated high

**What the code does.** The BN arbitrates a header on its number alone: `n <= lastPersisted` gives SKIP_AND_ACK or END_DUPLICATE, with no comparison of content (BN:pub/LiveStreamPublisherManager.java:1099-1130). Verification uses the footer's `previousBlockRootHash` only as a hashing input (BN:verif/hasher/BlockHasher.java:421-446). No code path replaces or truncates stored blocks; the operator docs describe only a full reset. On the CN, a BN whose `nextExpectedBlock` is ahead of the latest produced block is an eligible "ahead" candidate; the connection starts at that number and idles until the block exists (CN:streaming/BlockNodeConnectionManager.java:423-436; CN:streaming/BlockNodeStreamingConnection.java:1197-1217). SKIP_AND_ACK and EndOfStream carry the BN's latest number, which the CN applies as a cumulative ack with no clamp or hash check.

**Verifier corrections.**

- The trigger is a governance-driven restart from an older state whose replay produces different content. No CN procedure for that was found. If replay is identical (ordinary restart or reconnect) the behaviour is benign and intended.
- The halt variant needs GRPC-only mode and a rollback deeper than 150 blocks, and may self-clear when a connection starting from the latest produced block draws a SKIP_AND_ACK. It is the "BN ahead of CN" form of CN#27620 / BN#3772. Note the proposed fix for that deadlock (acks by number for blocks the BN already holds) would make the fork case worse.
- The hash needed for detection is already on the wire in the ack; the CN never reads it.
- "Presented as verified" overstates it: a consumer that checks previous-hash linkage sees the break.
- Unverified compounding factor: a stale persisted buffer directory may raise `lastProducedBlockNumber` and cause regenerated blocks to be ignored on open.

**Failure scenario.** The network is restarted from saved state N0 with a fix; blocks N0+1..Nold on every BN belong to the abandoned fork. In the default mode CNs reach Nold+1, the BN accepts it, and its ack marks the regenerated N0+1..Nold as acknowledged. The BN now serves old-fork blocks followed by new-fork blocks, with the hash chain broken at Nold+1.

**Recommendation.** Treat reuse of a persisted block number as a first-class case. Compare the acked root hash with the local block before counting an ack (no proto change needed). In BN verification check the footer's previous root against stored block n-1 and surface a distinct "chain mismatch" failure. Provide an operator-driven truncate-to-block procedure and write the rollback playbook for both repos (CN#25013). Alarm on the CN when every BN's `nextExpectedBlock` is ahead of its own state after a restart.

**How to test.** Solo network with a real BN: run to block 300, stop all CNs, restore saved state from about block 100 with PCES removed, restart. Assert on what the BN stores for 101..300 and 301+.

#### gap-cn-iss-fatal-path-3 — An unprovable publisher is never fenced

**Medium · partially-confirmed · both**

**What the code does.** A publisher that sends a header and items but never a proof holds sole ownership of block N whenever it wins the first-header CAS (see x-security-4 for the release rules). After the stall rule ends it with EndOfStream(TIMEOUT), the CN applies no cool-down (transient code), and the BN keeps no per-peer memory: handlers are keyed by a per-connection id and all state is dropped in `removeHandler` (BN:pub/LiveStreamPublisherManager.java:233-267, 836-864). The CN jumps to `ack + 1` on any ack above its streaming block, ignoring the root hash (CN:streaming/BlockNodeStreamingConnection.java:302-319), and SkipBlock advances it by one (:383-395).

**Verifier corrections.**

- The ack fan-out is not what keeps the node racing. A publisher that loses a header race gets SkipBlock and moves on like any healthy non-winner; the hash-blind ack jump is real but secondary.
- "Up to five times in 30 s" is not reachable: each win costs about four block periods, so 2-3 cycles fit in 30 s. That means the EndOfStream limit is never hit, and the loop can continue indefinitely with no cool-down.
- For a self-ISS CN the window is bounded: on CATASTROPHIC_FAILURE the CN shuts down its BN connections (but see gap-cn-iss-fatal-path-5 for the delay). The "unbounded non-ISS unprovable node" case is unsubstantiated; the cited 1-day attempt timeout was not verified in this pass.
- The delay stays under the CN's 30 s high-latency threshold, so healthy CNs do not switch and nothing is lost.

**Failure scenario.** Diverged CN D wins header N at t=0. Healthy CNs get SkipBlock(N) and stream N+1..N+4, which queue unforwarded. At about t=10-12 s BlockEnd(N+4) triggers TIMEOUT for D and ResendBlock(N) to a healthy CN. Every healthy CN on that BN sees about 10-12 s ack latency for five blocks. D reconnects with no cool-down and can win again with probability about 1/k.

**Recommendation.** On the CN, do not jump forward on an ack whose root hash does not match the local block, and stop offering new headers while more than a few own blocks are unproven. On the BN, add the wall-clock header-to-BlockEnd bound and keep a short per-peer failure memory (by remote address until authenticated identity exists) so a publisher that just timed out loses header races for a cool-down. BN#1840 covers the missing penalty box.

**How to test.** One simulator publisher that sends header and items but never a proof, re-syncing to the tip on every ack, with three normal publishers at a 2 s block period. Measure ack latency distribution and stall timeouts over 10 minutes.

#### gap-bn-optional-plugins-ack-path-3 — storedBlocks is grow-only, never reconciled with what providers hold, and seeds the ack watermark

**Medium · partially-confirmed · BN** · originally rated high

**What the code does.** At start `storedBlocks()` is the union of ranges loaded from `block-ranges.json` and ranges each provider reports from its disk scan. `removeAvailableBlockRange` touches only the provider's set; nothing removes from `storedBlocks`, and the file is reloaded unconditionally (BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:334-338, 471-486, 764-786). The file is rewritten only when the stored count crosses a multiple of 1000 and in `stop()`, with no fsync. The archive plugin also adds ranges derived from bucket listings, including a blanket `addStoredBlockRange(0, nextBlockToQueue-1)` (BN:block-node/cloud-storage-archive/src/main/java/org/hiero/block/node/cloud/storage/archive/CloudStorageArchivePlugin.java:494-528). The publisher manager seeds `lastPersistedBlockNumber` from the last range end once, at start, and has no update handler to correct it downward (BN:pub/LiveStreamPublisherManager.java:904-932). Verification rolls `lastVerifiedBlock` to the same number; backfill and the bucket poller treat the ranges as known. `serverStatus.lastAvailableBlock` stays truthful because it reads `availableBlockSet`. In the chart, application-state storage is a separate volume from live and archive storage (BN:charts/block-node-server/values.yaml:222-280).

**Verifier corrections.** A stale (behind) file is harmless because the disk scan restores the tip. "Stored but not locally available" is intentional, so archived or evicted blocks are not re-backfilled; the flaw is that locally reported ranges share the same never-reconciled set and that the publisher watermark is taken from it. A partial guard exists (`discardStoredBlocksPastPeerHead`) but only when stored ranges exceed the peers' head. The trigger is an operator or storage event on one BN. The falsely acked blocks had already been acked before the loss, so the CN's durability picture is not made materially worse. The CN's reaction to END_DUPLICATE was not traced. Tracked in substance by BN#3240; related #3249, #3814, #4056.

**Failure scenario.** An LFH BN loses its live-storage volume while application-state storage survives, claiming blocks up to X. On restart the BN holds nothing above disk tip D but seeds `lastPersisted = X`. A CN offering blocks in (D, X] gets SKIP_AND_ACK or END_DUPLICATE; backfill and bucket recovery skip the range. The hole persists until someone deletes `block-ranges.json`.

**Recommendation.** Seed the publisher manager, verification and backfill from `availableBlockSet`. Keep "archived remotely" as a separate set with its own consumers. At start reconcile the file against providers and alert on claims nothing backs. Remove the blanket 0..N-1 registration.

**How to test.** Ingest 2,500 blocks, stop cleanly, delete the last 500 block files, restart. Assert `nextExpectedBlock == lastAvailableBlock + 1` and that a publisher offering the deleted blocks is accepted.

#### gap-bn-optional-plugins-ack-path-6, gap-bn-optional-plugins-ack-path-7 — Cloud plugins: no repair path for missed uploads, and unbounded retention while S3 is unavailable

**Medium · -6 partially-confirmed, -7 confirmed · BN**

**What the code does (-6, no repair path).** cloud-storage-expanded uploads only in reaction to a `VerificationNotification` and keeps failures in an in-memory retry buffer (60 s, 30 blocks) (BN:block-node/cloud-storage-expanded/src/main/java/org/hiero/block/node/cloud/storage/expanded/ExpandedCloudStoragePlugin.java:326-372, 486-496; RetryBuffer.java:126-145). An exhausted or evicted block is never uploaded. Nothing re-reads it from the local store, records the hole, or scans the bucket at start-up; the plugin never calls `addStoredBlockRange`. The buffer is flushed as failures in `stop()`, usually undeliverable because messaging stops first, and lost on a crash. For PUBLISHER-source blocks the only effect of the failure notification is ejecting all CNs (previous group), so that cost buys nothing.

**Verifier correction (-6).** The claim that a BACKFILL-source failure does nothing is wrong. `BackfillPlugin.handlePersisted` re-queues a failed BACKFILL block for re-fetch, which re-triggers verification and upload (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:632-662). In the cloud-only `rfh` profile (no publisher) there is therefore a runtime repair loop. Whether that re-fetch can be suppressed when another plugin already marked the block stored was not traced. In-memory-only retry is a documented design choice. No block is lost from the node; the loss is completeness of the one-object-per-block bucket.

**What the code does (-7, unbounded retention).** Archive: while recovery is pending every verified block is put into `blocksStash`, an unbounded `ConcurrentSkipListMap`; `currentBlockQueue`, the temp-archive queues and `tempOverflowStash` are also unbounded (BN:block-node/cloud-storage-archive/src/main/java/org/hiero/block/node/cloud/storage/archive/CloudStorageArchivePlugin.java:106, 129, 755-762). When recovery fails it is resubmitted on the next verification notification with no back-off or cap (:474-487, 1057-1070), so during an outage the plugin stays in recovery and stashes every block. Expanded: one virtual thread per verified block with no concurrency cap, each holding the block and its compressed bytes; `uploadTimeoutSeconds` is never applied to an upload (ExpandedCloudStoragePlugin.java:244-245, 361-371). Whether the external S3 client can hang on a black-holed connection could not be inspected; the in-repo client of the same lineage sets only a 30 s connect timeout. This heap (`-Xmx10G`) is shared with the publish path on an all-profile node.

**Failure scenario.** A 10-minute S3 incident at 0.5 blocks/s leaves about 270 objects permanently missing from the expanded bucket, with no record of which. A multi-hour outage on an RFH or all-profile node grows the archive stash until the heap is exhausted (hours at 1 MB blocks, days at 100 KB; faster under backfill).

**Recommendation.** Track an upload cursor or missing set durably and fill it from the local store in the background; then the plugin never needs to emit a failure on the live path. Bound every queue and stash by bytes and fall back to "read from local store later". Apply a real per-request timeout, cap concurrent uploads, and back off recovery resubmission.

**How to test.** Pause MinIO for 5 minutes, then list the bucket against the BN's available range and assert no gaps after recovery. Black-hole the S3 endpoint (timeout toxic, no RST) for 2 hours at 0.5 blocks/s of 1 MB blocks and watch heap and virtual-thread count.

### Low severity (verified)

These were checked against the code and found real but narrow: unreachable at defaults, bounded in effect, or hygiene. Each is shorter than the entries above.

#### cn-streaming-connection-6 — Deterministic BN rejections are classed as transient, so a rejected block is re-sent in a reconnect loop

**Low · partially-confirmed · both** · also reported as bn-publisher-handler-10, spec-conformance-11 · originally medium

**What the code does.** `handleEndOfStream` maps TIMEOUT, DUPLICATE_BLOCK, BAD_BLOCK_PROOF and INVALID_REQUEST to `TRANSIENT_END_STREAM_RECEIVED` with no cool-down (CN:streaming/BlockNodeStreamingConnection.java:365-376), and the forced reselection bypasses the 10 s global cool-down. The CN reconnects on the next 200 ms tick and resumes at the same block. The only brake is the 6th EndOfStream within 30 s (30 s extended cool-down), after which the cycle repeats. There is no per-block rejection memory and no dedicated metric. The BN reuses `server.maxMessageSizeBytes` (default 131,072,000, minimum 1 MiB) as a cumulative per-block ceiling and reports a breach as INVALID_REQUEST (BN:pub/PublisherHandler.java:185, 816-825); the limit is neither advertised nor negotiated. The CN-side analogue: an item above the hard limit closes with INTERNAL_ERROR, waits 15 s and retries the same item (:734-759).

**Why low.** The size path is unreachable at defaults (CN blocks are at most about 20 MB against a 125 MB ceiling); it needs an operator to lower the BN limit, and the BN docs do say the setting is also the per-block ceiling. BAD_BLOCK_PROOF is deterministic only if the CN itself produced a bad proof or the wrong publisher is blamed (BN#3436). The CN does log the code and approximate block at INFO. With several BNs the extended cool-down allows failover. Impact is wasted reconnects and uploads.

**Recommendation.** Split codes into retry-now, retry-elsewhere and block-rejected; for the last, track (node, block) and back off exponentially after the second rejection with a distinct metric. Have the BN advertise its size limits. Related: CN#24225, BN#2598, BN#1840.

**How to test.** A BN with `server.maxMessageSizeBytes=1 MiB` against a CN producing 3 MB blocks, and a simulator that always answers BAD_BLOCK_PROOF for block N; assert the reconnect rate decays and a metric identifies the block.

#### bn-publisher-handler-6 — Flow control by parking the delivery thread; BN penalty (30 s x n) versus CN send timeout (2 s x 3)

**Low · partially-confirmed · both** · also reported as x-liveness-6, spec-conformance-9, bn-server-runtime-7, x-security-11, bn-publisher-manager-11 · originally medium

**What the code does.** Back pressure is applied by parking inside `onNext` while the budget is <= 0, with no interrupt check, no release of an ACCEPT the handler holds, and no message to the publisher (BN:pub/PublisherHandler.java:232-241). A penalty holds the budget at -1 for `30 s x penaltyCount` after 15 consecutive fully consumed intervals (BN:pub/LiveStreamPublisherManager.java:1443-1483). The budget counts messages, not bytes. Penalty state is per handler id and vanishes on reconnect. On the CN a blocked send times out and the worker restarts the same block from its header on the same stream; the third timeout in 60 s closes with TIMEOUT.

Separately, and reachable without any throttling (any send stall over 2 s): a repeated header for the block already in progress is not treated as a new block, so `handleAccept` registers a fresh queue for the same number and already-forwarded leading batches are forwarded to messaging a second time (BN:pub/PublisherHandler.java:558, 808-815).

**Why low.** A penalty needs 1500 or more requests at a sustained 10,000 requests/s. An honest CN replaying a 150-block buffer sends a few hundred soft-limit-packed requests, synchronously, so the stated catch-up scenario is not reachable at defaults; only an abusive or buggy client, or tuned-down budgets, would hit it. The reachable pauses are one 10 ms refresh. The CN's writes block only after the 8 MiB HTTP/2 window fills. A parked ACCEPT holder is bounded by the stall rule when other publishers exist. Not verified: that parking hides END_STREAM or freezes the whole connection, and what verification does with a re-emitted header.

**Recommendation.** Replace parking with explicit protocol back pressure (stop granting ACCEPT, or a throttle signal / EndOfStream with retry-after) and release a paused handler's in-flight block. Align penalty durations with CN timeouts. On the CN, a send timeout should end the stream or send an explicit abandon, not re-send on the same stream.

**How to test.** `perHandlerMessageBudget=10`, `penaltyDurationSeconds=30`, a CN catching up 150 blocks; observe CN timeouts, duplicate headers into messaging and time-to-ack for other publishers.

#### bn-messaging-verify-persist-ack-7 — Unverified blocks are streamed to live subscribers with no retraction, and the corrected resend is skipped

**Low · partially-confirmed · BN** · also reported as x-security-8 · originally medium

**What the code does.** The forwarder publishes item batches as they arrive and releases the proof on EndOfBlock without waiting for verification (BN:pub/LiveStreamPublisherManager.java:1527-1600). Subscriber sessions consume the same ring with no verification gating (BN:block-node/stream-subscriber/src/main/java/org/hiero/block/node/stream/subscriber/BlockStreamSubscriberSession.java:700-741, 1062-1073). On a verification failure nothing is sent to subscribers, and when the good copy is re-forwarded a session whose `nextBlockToSend` has moved past N skips it.

**Why low.** This is documented design: the subscribe protocol states live blocks are unverified, may contain errors and may be repeated, and that receivers verify from the BlockProof (BN:docs/design/communication-protocol/subscribe-block-stream.md:118, 128). The residual gap is narrower: the docs say blocks "may be repeated" but the session never sends the corrected copy, and there is no retraction signal, so a verifying subscriber must detect the failure itself and re-request N from history. It is on the BN-to-subscriber side and cannot stall CNs. Whether production consumers verify was not checked; nor was the "125 MB of arbitrary items" claim.

**Recommendation.** Gate the subscriber stream (or just the proof and BlockEnd) on verification, or add a "block N retracted, resend follows" message and re-send the verified copy.

**How to test.** Publisher A sends block N with a corrupted proof, publisher B supplies the valid N; assert the live subscriber's final copy has a valid proof.

#### bn-publisher-manager-8 — An unsuppliable resend entry makes the BN eject publishers after each block

**Low · partially-confirmed · both** · also reported as spec-conformance-7 · originally medium

**What the code does.** While N sits in `blocksToResend`, every `endOfBlock` from every handler returns RESEND(N); `nextBlockToResend` peeks without removing (BN:pub/LiveStreamPublisherManager.java:345-350, 1062-1096). A CN that no longer holds N closes with TOO_FAR_BEHIND or ERROR (CN:streaming/BlockNodeStreamingConnection.java:410-433). The BN prunes resend entries 100 blocks back; the CN retains 10 acked blocks. ResendBlock is delivered only as the reply to a handler's own end-of-block, not tied to a prior Skip, and idle handlers never see it.

**Why low.** The entry is not the root cause. Verification ordering means a BN missing N cannot persist anything above it with or without the entry; CNs would get BehindPublisher and close just the same. The 100-block prune cannot be reached by publisher traffic while N is missing. The usual creation path is satisfied at once, because the handler that triggers stall detection gets RESEND(N) about 4 blocks later, inside CN retention. The CN's TOO_FAR_BEHIND triggers on-demand backfill, which clears the entry. Residual issues: the 100 vs 10 retention mismatch, backfill being the only recovery and off by default, and untargeted asks that disconnect CNs that already declined.

**Recommendation.** Track which handlers declined an entry and stop asking them; hand the gap to backfill on the first TOO_FAR_BEHIND. Have the CN reply "cannot supply" without tearing down the stream (CN#27644).

**How to test.** Two BNs, `minAcks=1`: force a stall-resend of N on BN1 after BN2 acked it and the CN pruned it, with backfill disabled and then enabled; measure recovery time and connection cycles.

#### cn-streaming-connection-5 — The manager learns of a closed connection only after blocking teardown

**Low · partially-confirmed · CN** · originally medium

**What the code does.** `close()` sends EndStream while still ACTIVE (bounded by the request timeout, about 2 s), then moves to CLOSING, runs `completeRequests` (3 s), `client.close()`, executor shutdown with a hard-coded 5 s `awaitTermination`, and only then sets CLOSED and calls `notifyConnectionClosed` (CN:streaming/BlockNodePublisherConnection.java:309-458). The monitor treats the stream as missing only when the ref is null, which that call clears. Nothing stops the worker before EndStream is written, contrary to the proto ("SHALL cease sending block items").

**Why low.** The realistic extra failover delay is 2-5 s; 10 s is a theoretical upper bound, since I/O tasks run on virtual threads, are interrupted on timeout, and `client.close()` precedes the executor shutdown. No data is lost. The worker-still-streaming violation is real only for closes started on the gRPC reader thread, with a sub-millisecond window on a healthy link. In the black-hole case a nested close makes the outer one throw `IllegalConnectionStateTransition` (CLOSED -> CLOSING); it is not caught in `close()` but reaches the worker's generic catch, which logs a WARN with a stack trace. Noise only.

**Recommendation.** Transition to CLOSING and notify the manager first, then do best-effort teardown asynchronously under one short budget. Skip EndStream and half-close when the reason is TIMEOUT or CONNECTION_ERROR.

**How to test.** Black-hole the active BN (DROP) with a healthy second BN; assert time from first send timeout to first item on the new connection is under 3 s.

#### cn-block-production-6 — Block files are not crash-safe, and the completion marker is reused after replay

**Low · partially-confirmed · CN** · originally medium

**What the code does.** `openBlock` opens the final `N.blk.gz` with create-or-truncate; `closeCompleteBlock` creates `N.mf` only if absent; nothing is fsynced and there is no temp-and-rename (CN:streaming/FileBlockItemWriter.java:346-396, 437-463). After a crash, replay rewrites `N.blk.gz` in place; a surviving `N.mf` says "complete" while the rewritten file is partial, for as long as the proof is pending. The buffer snapshot has the same weakness (cn-block-buffer-7).

**Why low.** A corrupt upload needs an external marker-driven uploader (not in either repo, behaviour unverified) to read the file in the rewrite window. The result is one truncated gzip from one node, detectable, with other nodes' copies available. Two encodings of N (direct and indirect proof) are both valid. No CN or BN gRPC path reads these files.

**Recommendation.** Write to `N.blk.gz.tmp`, fsync, rename, fsync the directory, then create the marker; delete a stale marker in `openBlock`. Have bucket consumers verify proofs.

**How to test.** `kill -9` and hard-stop a CN under load with the uploader paused; restart and check every file with a marker for parseability and proof validity.

#### cn-block-production-10 — A block cannot close while the signer is not ready, including on the freeze round

**Low · partially-confirmed · CN** · originally medium

**What the code does.** `shouldCloseBlock` returns false while `blockHashSigner.isReady()` is false, before the freeze-round check (CN:app/blocks/impl/BlockStreamManagerImpl.java:1598-1617). Rounds handled in that window accumulate into one open block with no size or duration bound. In BLOCKS mode the 40 MB `maxBlockExecutionSizeBytes` budget then throttles non-exempt transactions (:1344-1368).

**Why low.** The finding missed the paired ingest gate: `IngestChecker.verifyReadyForTransactions` rejects all user submissions with `WAITING_FOR_LEDGER_ID` while the signer is not ready (CN:app/workflows/ingest/IngestChecker.java:262-270). User traffic is already refused, so the 40 MB throttle adds no loss, and a freeze cannot be newly submitted. Readiness is effectively monotonic after bootstrap. The residual issues: the bootstrap block is unbounded and reaches BNs as one large block spanning the hinTS + WRAPS ceremony; a freeze scheduled before a readiness regression would not be a block boundary; and nothing alarms on a long-open block.

**Recommendation.** Close blocks on schedule regardless of readiness and let them wait for an indirect proof, or at least always close on the freeze round. Alarm when a block has been open for several block periods.

**How to test.** Delay hinTS readiness by 10 minutes under load in BLOCKS mode; observe block size and BN behaviour, then freeze before readiness.

#### cn-transport-6 — The TLS client offers no ALPN and sends `:scheme http`

**Low · partially-confirmed · CN** · originally medium

**What the code does.** The BN never terminates TLS; its docs expect an ingress or load balancer to. The PBJ gRPC client opens the TLS socket with an empty protocol list, speaks HTTP/2 by prior knowledge, and hard-codes `:scheme` to `http`. This was confirmed at PBJ 0.16.2, the version the CN pins, not only 0.14.0. The CN sets no ALPN (CN:streaming/BlockNodeClientFactory.java:91-105; CN:streaming/config/BlockNodeTlsConfiguration.java:90-103). L7 terminators that select HTTP/2 only through ALPN are expected to reject the stream; L4 terminators and sniffing proxies should work. The proxy-side behaviour was not tested. CN TLS tests run against a Helidon simulator that accepts prior-knowledge h2.

**Why low.** TLS to BNs is opt-in per endpoint and off by default. The failure would be deterministic and immediate on first enablement behind an affected proxy, with no block loss. The chart's ingress stub is disabled by default, so it is not a recommended nginx deployment.

**Recommendation.** Fix in PBJ (pass `h2` as the ALPN protocol; derive `:scheme` from the URI). Add a CN interop test through nginx and HAProxy TLS termination before cutover.

**How to test.** The BN simulator behind nginx (`ssl` + `http2`) and behind HAProxy (`alpn h2`); assert a block is acknowledged end to end.

#### gap-cn-wrb-precutover-stream-9 — The CN never checks that the WRB's record-file bytes hash to the value that was signed

**Low · partially-confirmed · CN** · originally medium

**What the code does.** The signatures cover the hash the V6 record writer computed from the bytes it streamed. The WRB carries a `RecordStreamFile` rebuilt separately and PBJ-serialised, with sidecar metadata recomputed by mirror code (CN:app/records/impl/WrappedRecordFileBlockHashesCalculator.java:63-101; WrappedRecordSidecarUtils.java:24-117). The CN holds both values at close and does not compare them. The BN recomputes `SHA-384(int32(6) || record_file_contents)` and rejects on any failing known-node signature.

**Why low.** At HEAD the two paths are byte-equivalent for every realistic input: the version comes from the same expression on both sides, items use the same codec, and sidecar roll-over matches `SidecarWriterV6`. The only divergences are a single sidecar record above `sidecarMaxSizeMb` (256 MB) or kind `UNSET`. The "empty message gets signed" claim is unreachable. This is defence in depth against future drift, which would make every node emit WRBs that every BN rejects. WRB streaming is off by default.

**Recommendation.** Before closing the WRB, hash the mirrored bytes and compare with the signed hash; on mismatch raise an ERROR metric and do not stream. Better, build the item from the bytes the writer produced. Add a CI test asserting equality against real `BlockRecordWriterV6` output.

**How to test.** A property test feeding random record and sidecar mixes through both paths asserting hash equality, plus an end-to-end WRB test against the real BN verifier.

#### gap-cn-wrb-precutover-stream-11 — A WRB is one unsplittable item; above the 125 MiB hard limit no CN can send it

**Low · partially-confirmed · both** · originally medium

**What the code does.** A WRB is a header plus one `RecordFileItem` containing the whole record file and every uncompressed sidecar file, sent as a single gRPC message. Nothing on the record path bounds it: the 40 MB execution budget applies only in BLOCKS mode, and the 256 MB sidecar roll splits bundles within the same item. Above the per-BN hard limit (131,072,000, matching the BN default) the worker logs FATAL and closes with INTERNAL_ERROR; there is no skip path (CN:streaming/BlockNodeStreamingConnection.java:734-759).

**Why low.** WRB streaming is off by default and transitional. That mainnet throttles can produce a >125 MiB record block was not demonstrated. Both limits can be raised together by config (BN up to 1,610,612,736). The record stream is unaffected, so the block is recoverable by offline wrap. That the oversized block is re-selected after every reconnect was inferred, not traced. Same class as CN#24225 / BN#2598.

**Recommendation.** Split sidecars into separate items or requests, or at least detect an oversize WRB at build time and apply an explicit skip-and-alert path. Document the largest WRB the throttles can produce.

**How to test.** Generate a record block with sidecars above 125 MiB with WRB streaming on; repeat at 30-60 MiB over an impaired link.

#### gap-x-multi-ack-observer-mode-4 — Observer failure handling: no EndOfStream rate limit, and observer faults cool the node down for streaming too

**Low · partially-confirmed · CN** · originally medium

**What the code does.** The observer's `handleEndStream` never calls `addEndOfStreamAndCheckLimit`; the four transient codes and `IDLE_RECEIVE` carry no cool-down (CN:streaming/BlockNodeObservingConnection.java:123-156). Observing and streaming share one cool-down timestamp per `BlockNode` (CN:streaming/BlockNode.java:238-254, 513-531), so an observer-only fault, or an unreachable status probe made for observer selection, removes that BN from streaming candidacy for 15 s.

**Why low.** The reported reconnect storm is not reachable against the BN at HEAD. END_ALL carries only ERROR or PERSISTENCE_FAILED, which an observer maps to a 15 s cool-down; BAD_BLOCK_PROOF goes only to the supplying handler, and no BN path sends a transient code to a handler that only sends AcknowledgeOnly. The 200 ms retry applies only with a deficit of 2 or more observers. The missing limit is a latent gap against a misbehaving BN. The shared cool-down is real but bounded. Observers exist only when `minAcks > 1`.

**Recommendation.** Apply the EndOfStream limit and jittered backoff to observers. Keep separate cool-down state for observing and streaming.

**How to test.** End an observer with SUCCESS and kill the streaming connection 5 s later; measure time to re-establish streaming.

#### gap-x-multi-ack-observer-mode-7 — Ack-source identity is the literal address:port string, and a per-endpoint watermark is never lowered

**Low · partially-confirmed · CN** · originally medium

**What the code does.** A "unique block node" is a distinct `BlockNodeEndpoint(host, port)` built from the raw address string, and duplicate detection uses the same string (CN:streaming/config/BlockNodeEndpoint.java:10; CN:streaming/BlockNodeConfigService.java:210-243). Two DNS names, a name and its IP, or differently cased names for one BN are two quorum members; a load-balanced name is one member whatever the backend. `acknowledgeBlock` does `watermark = max(old, n)` and clears the disconnect expiry for any message, including a lower ack or an EndOfStream number (CN:streaming/BlockBufferService.java:492-543). Entries are removed only at shutdown.

**Why low.** At the default `minAcks=1` the per-endpoint map is bypassed. The alias case needs the operator to list one BN twice. The stale-watermark case can lift the quorum only up to the old value M, never beyond; blocks above M still need a real second ack. Expired entries are ignored, so non-removal is hygiene. Relevant if CN#28398 lands.

**Recommendation.** Bind acks to an authenticated BN identity and count distinct identities. Track the watermark per connection session and let a lower report lower it. Remove entries when a node leaves the configuration.

**How to test.** Configure one BN under two addresses with `minAcks=2` and assert the CN reports one source. Wipe an observed BN's storage mid-run and assert its watermark drops.

#### gap-x-quiescence-idle-windows-2, gap-x-quiescence-idle-windows-3 — Quiet windows: the idle reaper closes publish streams after 120 minutes, and the protocol has no idle signal

**Low · partially-confirmed · both** · -2 was originally high (one pass rated it medium), -3 originally medium

**What the code does (-2).** The BN applies `idleConnectionTimeoutMinutes=120` and a 5-minute reaper period to every listener (BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:27-31, 46-47; ServiceBuilderImpl.java:410-411, 434-435); the javadoc justifies the value for subscriber streams only. Helidon's idle clock is reset by HEADERS, frames on a non-zero stream and stream-level WINDOW_UPDATE, not by PING on stream 0; this was checked at the pinned 4.5.6 as well as 4.3.4. The CN's only quiet-time traffic is the PBJ client's PING on each 30 s read timeout. So after 120-125 minutes with no block items the BN writes GOAWAY NO_ERROR "Idle timeout". The PBJ server gives the handler no terminal callback, so `PublisherHandler` stays registered. The CN maps the close to CONNECTION_ERROR (15 s cool-down).

**What the code does (-3).** The quiescence decision has three inputs (unsigned relevant transactions, target consensus time, pending ingest); BN acks are not one, and hinTS partial signatures are not relevant transactions (CN:app/quiescence/QuiescenceController.java:256-271). It is taken in the signature callback of block N, by which time N+1 may be open with its header already streamed (`maxRequestDelay=100 ms`). The streaming classes and the BN publish design doc do not mention quiescence. The BN forwards the header-only block and holds it with no wall-clock bound; subscriber sessions recycle every 30-33 minutes; and a quiesced network is indistinguishable from dead CNs, since the 300 s unavailability timeout fires only with zero connected publishers.

**Why low.** `quiescence.enabled` defaults to false and no production config enables it, so blocks flow every block period and none of this occurs. The other trigger is a consensus halt over 2 hours. If triggered, the cost is one spurious reconnect per connection roughly every 2 hours and a delayed first ack on wake; no block loss. The wake-up sequence in -2 (dead handler owning N+1, "unbounded" first ack) is unverified. Subscriber recycling during quiescence is documented as intended. The CN observer already treats "nothing new unacked" as non-idle. The leaked-handler point stands on its own (bn-server-runtime-6).

**Recommendation.** Add an explicit idle message on the publish stream, sent every few seconds when there is nothing to send, carrying the latest closed block and a quiesced flag; use it for receive deadlines on both sides, to reset the reaper, and for BN health ("quiesced" versus "no publishers"). Exempt the publish listener from the reaper or set it above the longest legitimate quiet window. Classify a NO_ERROR GOAWAY as a benign close. Document quiescence in `publish-block-stream.md`.

**How to test.** Set the idle timeout and period to 1 minute, connect CNs with quiescence enabled, go quiet for 3 minutes and assert the publish connections are still open; then submit one transaction and assert an ack within one block period. Compare BN metrics across a 10-minute quiet window with the same window after killing all CNs.

#### gap-cn-iss-fatal-path-4 — In GRPC-only mode, back pressure can park a diverged node before its ISS is detected

**Low · partially-confirmed · CN** · originally medium

**What the code does.** The ISS detector receives state-signature transactions only from the handle output wire (CN:platform-sdk/swirlds-platform-core/src/main/java/org/hiero/consensus/ConsensusLayerWiring.java:183-186). A diverged node gets no proofs, so its blocks stay open; once five non-newest blocks are open, back pressure parks the handle thread before `startRound`. Acks from the honest fork do not prune those blocks, because the retention threshold is clamped to the highest buffered block. If a majority of round-R signatures has not been handled by then, SELF_ISS is never raised locally: no CATASTROPHIC_FAILURE, no triage flush, and BN connections stay up.

**Why low.** GRPC-only mode only. It needs peer hash time plus consensus latency above about 8-10 s of consensus time (unmeasured; the estimate is 2-3x nominal). The node is already lost either way; the cost is misdiagnosis as a back-pressure stall and missing ISS artefacts. Peers can still report OTHER_ISS, and the parked node logs in-progress saturation at 100%.

**Recommendation.** Do not let block-stream back pressure gate consumption of state-signature transactions, or exempt the in-progress facet from blocking. At minimum raise a distinct alarm when all in-progress blocks are waiting on proofs.

**How to test.** GRPC-only network with an injected divergence on one node and state-signature gossip delayed by more than 5 block periods; assert the node reaches CATASTROPHIC_FAILURE.

#### gap-cn-iss-fatal-path-5 — BN connection shutdown at CATASTROPHIC_FAILURE sits behind unguarded steps on the status monitor thread

**Low · partially-confirmed · CN** · originally medium

**What the code does.** `Hedera.newPlatformStatus` runs inline on the status monitor's thread. In the CATASTROPHIC_FAILURE branch `blockNodeConnectionManager().shutdown()` runs after: `shutdownGrpcServer()` (up to 5 s for each of three servers), `clprRuntime().stop()`, `notifyFatalEvent()` plus `awaitFatalShutdown` (up to 10 s, then pending-block flushes), and `stageDetectedIssOnFailure()` (CN:app/Hedera.java:776-806). None is individually guarded there. The staging step has no time bound and can block on `stageLock` while the detection thread copies to `issBlockDir` (CN:app/blocks/failure/IssDetectionStagingCoordinator.java:190-225, 267-280).

**Why low.** The flush-and-stage-before-shutdown order is deliberate, because shutdown clears the buffer they read. Once `notifyFatalEvent` runs no items are written, so the node leaves an idle open stream and is not still streaming diverged content. Staging is off by default (`issBlockStagingEnabled=false`); the indefinite hang needs that flag plus a hung mount. `terminateServer` catches exceptions, so "stop() throws and the stream never stops" is largely speculative. The default worst case, which the finding missed, is about 25 s before the publish stream closes, during which the BN falls back to its stall rule. One already-failed node; no data loss.

**Recommendation.** Wrap each step in its own try/catch. Stop offering blocks to BNs first with a cheap call that does not clear the buffer, then flush and stage on a separate thread with an overall deadline, then clear.

**How to test.** Inject a blocking filesystem for `issBlockDir` and a throwing `GrpcServerManager.stop`; assert `BlockNodeConnectionManager.shutdown` is still reached within a bound.

#### gap-bn-optional-plugins-ack-path-4 — A cloud upload success is a full acknowledgement trigger

**Low · partially-confirmed · BN** · originally medium

**What the code does.** The success branch of `handlePersisted` ignores `blockProviderPriority` and the sender: any `succeeded=true` above the watermark advances `lastPersisted` and acks every handler (BN:pub/LiveStreamPublisherManager.java:589-634). Cloud notifications carry no root hash, so such an ack has an empty `block_root_hash`. If the local write fails and the S3 PUT succeeds, the BN first sends PERSISTENCE_FAILED to all, then silently moves the watermark to N; reconnecting CNs are told N is persisted although the BN cannot serve it. The archive plugin reports success and calls `addStoredBlockRange` per uploaded part, while the multipart upload is completed only at the end of a 10^5-block group (about 2.3 days); until then the bytes are not a readable object and a bucket rule that aborts incomplete multipart uploads would delete them.

**Why low.** Normally files-recent wins the race and the cloud notification is a no-op. The scenario needs the all-plugins profile plus local persistence failing while S3 is healthy, on a node that is already loudly unhealthy. The acked block is durably in the expanded bucket, so this is an ack-semantics and serveability gap, not loss. RFH nodes have no publisher. The docs warn only about lifecycle rules on `tmp/`.

**Recommendation.** Define which provider(s) constitute "persisted" for acks and have the manager require them. For archive, report success only for data in a completed object, or complete uploads on a time bound and document the lifecycle-rule constraint.

**How to test.** Make the files-recent write throw for block N while a fake S3 client succeeds; assert no BlockAcknowledgement for N and no SKIP_AND_ACK for N on reconnect.

#### gap-x-concurrency-2-4 — `streamWrappedRecordBlocks` is read live by the block-stream writer but cached at construction by the record manager

**Low · partially-confirmed · CN** · originally medium

**What the code does.** `FileAndGrpcBlockItemWriter` re-reads the property on every open, item and close, with no per-writer latch (CN:streaming/FileAndGrpcBlockItemWriter.java:45-75). `BlockRecordManagerImpl` caches it in its constructor (CN:app/records/impl/BlockRecordManagerImpl.java:305). It is a network property that `ConfigProviderImpl.update()` applies live with no restart-only guard. A live false -> true change leaves the open and proof-pending blocks unclosed in the buffer and opens no further blocks, while the WRB leg stays off: gRPC output stalls on every node at the same block until restart. A live true -> false change silently drops the tail of blocks the normal leg never opened, then mixes both legs in one buffer (whether their numbers collide was not verified).

**Why low.** It needs a deliberate privileged file-121 update of this cutover flag without a restart; the rehearsal flips it only across version upgrades. Block files are still written, back pressure would not engage, and a restart resolves it.

**Recommendation.** Latch the decision per writer at `openBlock` and make both producers use one source: both cached (documented as restart-only) or both switched at a block boundary by one owner.

**How to test.** Change the property mid-block in both directions via a properties update; assert the buffer never holds an open block older than the newest closed one.

### Low severity (unverified)

These were reported at low severity and not independently verified. They are listed for completeness; treat the mechanics as the reporter's reading of the code.

| ID | Repo | Claim | Suggested fix | Suggested test |
|---|---|---|---|---|
| cn-block-production-14 | CN | On BEHIND the app cancels in-flight hinTS signings, and on reconnect a new Dagger component is built while the old manager's open and pending blocks are never flushed or closed. `FileBlockItemWriter` streams are dropped (fds held until GC, `.blk.gz` left without markers), unclosed `BlockState`s are not in the shutdown snapshot, and the node's output has a gap (CN:app/Hedera.java:803-807, 1562-1577; CN:app/blocks/impl/BlockStreamManagerImpl.java:1146-1151; CN:streaming/BlockBufferService.java:222-252). | Explicitly abandon the old manager's blocks before rebuilding: close and delete partial files, abandon buffer entries so the BN is told. Document that a reconnecting node's file output has a gap. | Force repeated reconnects under load; track open fds, partial files and BN TIMEOUT/resend counts. |
| cn-transport-10 | CN | Every status check builds a new client (DNS, TCP, optional TLS, HTTP/2 preface), makes one unary call bounded by 1 s, and closes; any miss marks the node unreachable with a cool-down. Only `next_expected_block` is read; `serverStatusDetail` is never called (CN:streaming/BlockNodeConnectionManager.java:353-369, 1410-1435; CN:streaming/BlockNodeServiceConnection.java:277-332; BN:protobuf-sources/src/main/proto/block-node/api/node_service.proto:170-208). | Keep one long-lived service connection per BN, retry once before declaring unreachable, and gate streaming on a version check at first contact. See also CN#27604. | netem 2% loss and 200 ms RTT on the service port; count spurious "unreachable" results per hour for a healthy BN. |
| cn-transport-11 | CN | The Helidon resolver uses only `addresses[0]`, with no fallback to other A/AAAA records. Separately `ipV4AddressAsInt()` does a blocking `InetAddress.getByName` on every 200 ms monitor tick until it caches an IPv4 result, which never happens for IPv6-only or unresolvable names (CN:streaming/AbstractBlockNodeConnection.java:104-146; CN:streaming/BlockNodeConnectionManager.java:559-560). | Try all resolved addresses within the connect budget. Record the remote address from the connected socket once, off the monitor thread. | Multi-A hostname with the first address black-holed; IPv6-only hostname with the resolver delayed 5 s. Measure monitor loop period. |
| bn-publisher-manager-12 | BN | In `checkForStalledHandlers`, when the completed block equals one a handler is still streaming (persisted via backfill or another copy), the handler gets EndOfStream(TIMEOUT) although a SkipBlock plus ack would let it continue. The `M > N+3` rule also fires on persisted notifications from backfill running ahead; a todo at :590 marks it (BN:pub/LiveStreamPublisherManager.java:590-592, 843-847, 877-888). | For the same-block case remove the queue and let the next batch get SkipBlock. Restrict the `M > N+K` rule to publisher completions. Related: BN#3946. | Run backfill and a live publisher over the same range; assert zero EndOfStream(TIMEOUT). |
| bn-backfill-recovery-11 | BN | Greedy backfill schedules a live-tail gap whenever a peer reports a block above this node's newest, even while a CN is streaming it; the bucket poller independently pulls from last stored + 1. Each copy gets its own verification session and is written again in place. The on-demand trigger takes its range end from the publisher's unauthenticated `EndStream.latestBlockNumber` (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:472, 686; BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/BucketPoller.java:184). | A shared claims registry keyed by block number consulted before fetching or starting a second session; idempotent persistence; suppress greedy live-tail while a publisher is delivering the next block; clamp the on-demand range to what peers report. | Live publisher plus a peer consistently one block ahead for an hour with `greedy=true`; assert zero duplicate sessions and writes. |
| x-concurrency-10 | CN | `ConnectionMonitorTask` and the streaming worker catch `InterruptedException`, re-assert the flag and continue, so one interrupt becomes a hot spin in which every sleep, `invokeAll` and `future.get` fails at once. No production path interrupts these threads today; the verification of cn-streaming-connection-7 agreed it is latent (CN:streaming/BlockNodeConnectionManager.java:508-525, 1433-1439; CN:streaming/BlockNodeStreamingConnection.java:640-664). | Exit the loop if no longer active, or clear the flag deliberately; have `shutdown()` interrupt and join the monitor. | Interrupt the monitor once while active; assert it still sleeps between iterations and can connect. |
| gap-x-quiescence-idle-windows-7 | CN | Keep-alive is a side effect: the PBJ client writes a PING on each read timeout, and the CN passes `grpcOverallTimeout` (30 s; also the connect timeout) as that timeout. Raising it above a middlebox idle limit silently removes the keep-alive, and the PING is written without waiting for its ACK, so a silently dead BN is noticed only at kernel retransmission timeout (CN:streaming/BlockNodeClientFactory.java:93-123; CN:streaming/BlockNodePublisherConnection.java:162-176, 560-575). The PING-on-timeout behaviour was confirmed at PBJ 0.16.2 during verification of gap-x-quiescence-idle-windows-2. | A dedicated keep-alive interval with a PING ACK timeout, or the in-band idle message with a receive deadline; `TCP_USER_TIMEOUT` as a backstop. | Firewall-DROP the BN's IP while the stream is idle; measure time until the CN declares it dead, then repeat with one transaction every 30 s. |
| gap-x-tss-proof-liveness-7 | CN | After a construction handoff the previous construction is accepted only for `MIXED_MODE_BLOCKS = 3` further blocks; later `incorporateValid` returns silently, so a pre-handoff block whose signature has not completed depends on an indirect proof. A threshold crossed as the window closes logs a misleading "invalid aggregate" ERROR. A node whose handle thread lags sees new-construction partial signatures before it has handled the handoff and can use them only at handle time (CN:app/hints/impl/HintsContext.java:58, 266-279, 343-359, 720-757; CN:app/hints/handlers/HintsPartialSignatureHandler.java:112-115, 145-151). | Keep the previous construction acceptable while any local pending block was signed under it; distinguish "no longer accepted" from "invalid" at INFO; buffer newer-construction signatures at pre-handle and replay them. | Trigger a weight rotation while one node's handle thread is delayed several seconds; assert no invalid-signature ERROR and bounded pending-proof depth. |
