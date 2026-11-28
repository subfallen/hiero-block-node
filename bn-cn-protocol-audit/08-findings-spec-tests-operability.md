## Spec drift, test gaps and operability

Scope: findings where the code is not shown to be wrong on the default path, but where (a) the specification, docs or Javadoc disagree with the code, (b) the tests cannot detect a regression in a fault path, or (c) an operator cannot see or act on a failure. Nothing in this section is rated above medium after verification: every item reported as high was downgraded because it is a coverage or detection gap, not a defect that itself stalls a node or loses a block. Several of them do, however, decide how long the defects catalogued in the other sections stay undetected.

Conventions:

- Citations are `BN:path:line` (hiero-block-node @ 232ca055) and `CN:path:line` (hiero-consensus-node @ 5c0d5a8c).
- Status is the verifier outcome: **confirmed**, **partially-confirmed** (core claim holds, details or severity corrected; the corrected version is what is written here) or **unverified** (reported by an auditor, not independently checked).
- Issue references (BN#n, CN#n) come from the verifiers' tracking notes and were not re-checked against GitHub.

Three facts recur and are stated once here:

- **Back pressure is off by default.** `isBackpressureEnabled()` is `streamMode == BLOCKS && writerMode == GRPC` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockStreamingBase.java:79-82). Defaults are `streamMode=BLOCKS`, `writerMode=FILE_AND_GRPC` (CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:42-46). In the default mode a full buffer (`maxBlocks=150`, `maxBytes=15g`, CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockBufferConfig.java:52-53; about 300 s at `blockPeriod=2s`) prunes unacknowledged blocks instead of blocking the handle thread. BN#4029 states back pressure will not be enabled at cutover.
- **BN health is one boolean.** `/healthz/livez` and `/healthz/readyz` both return 200 iff app state is `RUNNING` (BN:block-node/health/src/main/java/org/hiero/block/node/health/HealthServicePlugin.java:114,136), set once in `start()` and changed only in `shutdown()` (BN:block-node/app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java:313,340).
- **CN reaction to EndOfStream.** Only `TIMEOUT`, `DUPLICATE_BLOCK`, `BAD_BLOCK_PROOF`, `INVALID_REQUEST` are transient with no cool-down; every other code (including `PERSISTENCE_FAILED`, `ERROR`) closes with `END_STREAM_RECEIVED` and a basic cool-down (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java:365-376). Defaults: `basicNodeCoolDownSeconds=15`, `extendedNodeCoolDownSeconds=30`, `globalCoolDownSeconds=10`, `maxEndOfStreamsAllowed=5` per `endOfStreamTimeFrame=30s` (CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java).

### Summary

| id | title | repo | severity | status |
|---|---|---|---|---|
| bn-messaging-verify-persist-ack-11 | Persistence failure loops without the BN reporting unhealthy; partial files left behind | BN | medium | partially-confirmed |
| bn-server-runtime-5 | Liveness = readiness = one boolean; swallowed plugin `start()` failures leave a "healthy" BN | BN | medium | partially-confirmed |
| gap-x-ops-readiness-signals-1 | No alert rule ships in either repo; `/healthz` is 200 in every stall mode | both | medium | partially-confirmed |
| gap-x-ops-readiness-signals-2 | BN ack clamp is silent: no lag/age gauge, no log naming the wedged block | both | medium | partially-confirmed |
| gap-x-ops-readiness-signals-3 | BN has no publisher identity above DEBUG; `/statusz/inbound` lists configured endpoints, not live streams | both | medium | partially-confirmed |
| x-lifecycle-upgrade-11 | Cutover is one-way with no rollback runbook and manual BN readiness | both | medium | partially-confirmed |
| gap-cn-wrb-precutover-stream-7 | `streamWrappedRecordBlocks` interacts silently with streamMode / writerMode / liveWrite | CN | medium | partially-confirmed |
| x-safety-13 (+ x-security-14) | No test of a wrong-hash, out-of-bound or non-durable acknowledgement; no crash-after-ack test | both | medium | partially-confirmed |
| cn-tests-1 | No network-level fault injection in CN protocol tests | CN | medium | partially-confirmed |
| cn-tests-2 | Default mode prunes unacked blocks on a long BN outage; recovery half untested | both | medium | partially-confirmed |
| cn-tests-3 | CN fault-path tests run against a simulator that diverges from the real BN publisher | both | medium | partially-confirmed |
| bn-tests-6 | BN simulator diverges from the CN streaming client | both | medium | partially-confirmed |
| cn-tests-6 | Send-timeout recovery re-sends the block from its header on the same stream; tested against a mock only | both | medium | partially-confirmed |
| cn-tests-8 | CN BN-comms suites use node-0 log scrapes as oracle and skip stream validation | CN | medium | partially-confirmed |
| cn-tests-10 (+ bn-tests-10, low) | Large blocks not exercised end to end at default limits | both | medium / low | partially-confirmed |
| bn-tests-1 | No BN-repo test runs a real CN with `streamMode=BLOCKS` | both | medium | partially-confirmed |
| bn-tests-2 | WAN impairment tests unscheduled; `latency-severe` passes without recovery | BN | medium | partially-confirmed |
| bn-tests-3 | Long-outage rejoin (BehindPublisher, TOO_FAR_BEHIND, backfill, resume) has no enabled integrated test | both | medium | partially-confirmed |
| bn-tests-5 | Multi-publisher arbitration tested single-threaded only; no storage oracle | BN | medium | partially-confirmed |
| bn-tests-8 | No BN kill/restart at a chosen protocol point; no real persistence-failure test | BN | medium | partially-confirmed |
| bn-tests-11 (+ cn-tests-9, low) | No rolling BN upgrade under traffic, no systematic version-skew matrix | both | medium / low | partially-confirmed |
| gap-x-ops-readiness-signals-4 | CN alert recommendations and legacy dashboard use metric names that no longer exist | CN | low | confirmed |
| gap-x-ops-readiness-signals-7 | BN fleet view ranks nodes by max stored block; holes are invisible | BN | low | confirmed |
| cn-streaming-connection-4 (+ x-liveness-5, x-safety-10, bn-publisher-handler-12) and spec-conformance-10 | TOO_FAR_BEHIND EndStream numbers are rejected or ignored by the BN; "no block" sentinels undefined | both | low | partially-confirmed |
| cn-tests-5 (+ bn-tests-7) | BN flow control / penalty never triggered against a real CN | both | low | partially-confirmed |
| cn-connection-manager-8 | block-nodes.json reload semantics are fragile | CN | low | partially-confirmed |
| cn-block-buffer-9 | Back-pressure state gauge reads "action stage" while the handle thread is still blocked | CN | low | partially-confirmed |
| cn-transport-5 | Keepalive-looking knobs in block-nodes.json are inert on the PBJ client path | CN | low | partially-confirmed |
| cn-transport-7 | Single-fingerprint certificate pinning has no rotation overlap | CN | low | partially-confirmed |
| cn-tests-7 | Multi-publisher tested with at most 4 lock-stepped CNs; no lagging publisher, no fan-in | both | low | partially-confirmed |
| cn-tests-11 | Perf/longevity runs never fail a BN under load | CN | low | partially-confirmed |
| cn-tests-12 | Fault tests override the timers that matter | CN | low | partially-confirmed |
| bn-server-runtime-10 | No startupProbe; health port bound last; `\|\| sleep 30d` hides JVM exit | BN | low | partially-confirmed |
| bn-tests-9 | No soak test in the BN repo (CN repo has SDLT/MDLT with real BNs) | both | low | partially-confirmed |
| bn-tests-12 | Ten publish-protocol tests disabled; test plan stale | BN | low | partially-confirmed |
| gap-cn-wrb-precutover-stream-13 | WRB fault scenarios untested | both | low | partially-confirmed |
| gap-x-multi-ack-observer-mode-8 | Multi-ack end-to-end coverage is narrow | both | low | partially-confirmed |
| gap-x-quiescence-idle-windows-10 | No test combines quiescence / long idle with publish streaming | both | low | partially-confirmed |
| gap-cn-iss-fatal-path-7 | ISS + BN coverage is simulator-only; reused block numbers untested | both | low | partially-confirmed |
| gap-x-ops-readiness-signals-5 | "Blocks Persisted/s" counts failed notifications; no persistence-failure metric | BN | low | partially-confirmed |
| gap-x-ops-readiness-signals-9 | CN metrics cannot distinguish "config/watcher gone" from "all BNs unreachable" | CN | low | partially-confirmed |
| gap-x-ops-readiness-signals-10 | Cheap derived stall signals exist but no panel or documented rule uses them | both | low | partially-confirmed |
| 25 further low-severity items | see "Low severity, unverified" at the end | | low | unverified |

---

### Operability (medium)

#### bn-messaging-verify-persist-ack-11 — Persistence failure loops without the BN reporting unhealthy, and leaves partial files behind

*Repo: BN. Severity: medium. Status: partially-confirmed.*

**What the code does.**

- A failed `PersistedNotification` with source `PUBLISHER` calls `endAllHandlersAndClearTracking(blockNumber, PERSISTENCE_FAILED)`, followed only by `@todo(2240,2236) Mark the publisher plugin _unhealthy_` (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:648-653). That method resets `nextUnstreamedBlockNumber` to N, republishes N as the expected block, ends every handler and clears the tracking maps (:673-700). The in-code comment at :692-696 says nothing stops immediate reconnects and "If the failure is permanent, then we will fail again".
- Verification does not block the retry: the block is removed from `recentlyVerifiedBlocks` on a failed persist (BN:block-node/block-verification/.../VerificationServicePlugin.java:323-327), so N is accepted, re-verified and re-written each time.
- Health does not change. No code on the write-failure path calls `serverHealth().shutdown()`; files-recent does so only when root-directory creation fails at start (BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileRecentPlugin.java:174-177). There is no free-space check anywhere in BN main sources and no persistence-failure metric outside backfill.
- `writeBlockOrFail` opens `Files.newOutputStream` directly on the final path (no temp file plus rename); the `IOException` catch logs and returns false without deleting (BlockFileRecentPlugin.java:432-453). While the process runs, the block is not added to `availableBlocks`. The startup scan (:180-197, :248-261) adds every file with the right extension without validating content.
- `SessionResultHandler` has the matching `@todo mark the plugin unhealthy` in its `RuntimeException` catch (BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/session/SessionResultHandler.java:120-123).
- Retention defaults: files-recent `blockRetentionThreshold=96_000` (FilesRecentConfig.java:27); files-historic 0 = unlimited (FilesHistoricConfig.java:39).

**Failure scenario.** The live volume fills or goes read-only. Each CN pointed at this BN goes connect -> stream block N -> `EndOfStream(PERSISTENCE_FAILED)`. The loop is damped by the CN, not tight: `PERSISTENCE_FAILED` is non-transient, so the CN cools the BN down (15 s basic / 30 s extended) and fails over if it has another BN. Cost is roughly one re-streamed and re-verified block per CN per cool-down period. Kubernetes probes and the central `/healthz` monitor stay green throughout. After the operator frees space and restarts, a truncated N file left by the last failed attempt is advertised as an available block.

**Impact.** A BN that cannot ingest looks healthy to orchestration and to its operator, and depends entirely on CN-side cool-down for damping. A corrupt block file can be trusted after restart. A CN with more than one BN configured is not stalled. The mid-run partial file is harmless while the process stays up (not in `availableBlocks`; truncated and overwritten on the next attempt).

**Recommendation.** On persistence failure: stop accepting publisher streams (or answer new streams immediately with an explicit not-ready status), flip readiness, export free-space and persistence-failure metrics with alerts, back off before accepting N again. Write to a temp file and rename; delete on failure; validate (or at least size-check) files in the startup scan. Add a low-disk watermark that refuses publishers before ENOSPC.

**How to test.** Fill the BN data volume during streaming with several publishers. Assert readiness goes false, reconnect rate is bounded, no partial files remain, and recovery after freeing space needs no manual cleanup. See also bn-tests-8 (no such test exists) and gap-x-ops-readiness-signals-5 (the persisted-rate panel stays non-zero).

---

#### bn-server-runtime-5 — Liveness and readiness are the same boolean; swallowed plugin start failures leave a "healthy" BN

*Repo: BN. Severity: medium. Status: partially-confirmed.*

**What the code does.**

- `startPlugins` runs each non-facility plugin's `start()` in a parallel stream and catches `Throwable`, logging WARNING and continuing; the comment marks this as deliberate ("logged and skipped so every plugin gets a chance to start"), introduced by f2c44b4a (#3631) (BN:block-node/app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java:402-414). `start()` then sets `State.RUNNING` with no failure accounting (:304-314).
- `HealthFacility` has only STARTING / RUNNING / SHUTTING_DOWN (BN:block-node/spi-plugins/src/main/java/org/hiero/block/node/spi/health/HealthFacility.java:11-34). The helm chart points both probes at these endpoints (BN:charts/block-node-server/templates/statefulset.yaml:256-270).
- `StreamPublisherPlugin` registers its gRPC service in `init()` (:170-179) but assigns `publisherManager` only in `start()` (:182-196); `initiatePublisherHandler` dereferences it with no null check (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/StreamPublisherPlugin.java:210-213).
- `serverStatus` builds its response purely from `ApplicationStateFacility` ranges.

**Corrections to the original report.** The swallow covers only `start()` of non-facility plugins. `init()` failures abort the process (constructor loop at BlockNodeApp.java:248-252 has no catch) and messaging / app-state facility `start()` failures propagate (:307-309). `BlockFileRecentPlugin` has no `start()`; `BlockFileHistoricPlugin.start()` only triggers zipping. `VerificationServicePlugin.start()` shuts the node down when the TSS native library is unusable. So "persistence failed to start" as originally written does not occur.

**Failure scenario (narrowed).**

- `StreamPublisherPlugin.start()` throws (metric registration or manager construction): `publisherManager` stays null and every publish stream fails with an NPE.
- `VerificationServicePlugin.start()` throws unexpectedly: the node accepts blocks but never verifies, persists or acks.
- Backfill, cloud-storage or roster-bootstrap `start()` fails: that function is silently disabled.

In each case the pod is Live and Ready and `serverStatus` answers, so CNs keep selecting the node until timeouts and cool-down apply.

**Impact.** One BN silently black-holing, with CN failover to other BNs. Trigger probability is low (start-time exceptions are mostly deterministic and likely caught in CI). The larger consequence is structural: no health signal reflects runtime degradation (disk, backlog, age of last persisted block), which is what makes bn-messaging-verify-persist-ack-11 and gap-x-ops-readiness-signals-1 possible.

**Recommendation.** Fail fast for a required-plugin list (publisher, verification, at least one persistence provider). Split probes: liveness = process not deadlocked; readiness = required plugins started, persistence writable, backlog below a threshold. Expose a NOT_READY / DEGRADED state in `serverStatus` so CNs deprioritise the node.

**How to test.** Start a BN with a plugin that throws in `start()` (or with the publisher's metric registration forced to fail). Assert the pod does not become Ready and a CN or simulator does not select it. Note `BlockNodeAppTest` overrides `startPlugins` without the catch, so it does not cover the production path.

---

#### gap-x-ops-readiness-signals-1 — No alert rule ships in either repo; the only centrally monitored BN signal stays 200 in every stall mode

*Repo: both. Severity: medium (reported high). Status: partially-confirmed.*

**What the code does.**

- No `PrometheusRule` and no `- alert:` in any yaml/tpl in either repo. BN chart monitoring templates are `servicemonitor.yaml` and `grafana-dashboard-configmap.yaml`, both gated on `kubepromstack.enabled` (BN:charts/block-node-server/templates/servicemonitor.yaml:5), default false (BN:charts/block-node-server/values.yaml:367-368). The CN has dashboards only (CN:hedera-node/infrastructure/grafana/dashboards/production/hedera-node/block-stream.json, block-stream-v80.json).
- BN doc table: "High level alerts are intentionally left out during the beta 1 phase" (BN:docs/block-node/metrics.md:399-403). Publisher-related rules are `publisher_open_connections > 40` (L, :415) plus M rules on `publisher_block_send_response_failed`, `publisher_stream_errors`, `publisher_receive_latency_ns`, `app_state_status`, `verification_blocks_error`, `messaging_handler_failures`. There is no rule on ack progress, zero publishers or ingest rate, although `publisher_latest_block_number_acknowledged` and `publisher_blocks_ack_sent` exist.
- Go-live runbook: the central health monitor gets `/healthz` (BN:docs/block-node/operations/production-guide/network-validation-go-live.md:68). Per the common facts above, that is 200 for any stall that does not call `shutdown()`.
- The only BN progress signal at INFO is a heartbeat line every `heartbeatPeriodSeconds=300` (BN:block-node/server-status/src/main/java/org/hiero/block/node/server/status/ServerStatusConfig.java:26).
- The CN doc does recommend page-level rules: H on `blockStream_buffer_saturation > 30`, H on `blockStream_buffer_backPressureState != 0`, L on `blockStream_conn_activeConnIp == 0 for 60s`, H on received endStream persistenceFailed / badBlockProof / error (CN:hedera-node/docs/design/app/blocks/BlockNodeStreamingMetrics.md:201-251). These are documentation, not shipped rules, and part of the table uses stale metric names (gap-x-ops-readiness-signals-4).

**Failure scenario.** A BN wedges on one block (acks clamp at N-1). The pod is Ready, `/healthz` is 200, the central monitor is green; nobody is paged on the BN side. Each CN streaming to it fills its 150-block buffer in about 300 s. In the default FILE_AND_GRPC mode the CN then silently prunes unacknowledged blocks (blocks remain on CN disk), creating a BN-side gap that needs backfill or bucket recovery; with `writerMode=GRPC` it engages back pressure. A CN operator is paged only if they built the documented rules by hand.

**Impact.** Longer time-to-detect for every stall mode in the other sections; not a cause of stall. Whether mainnet operations deploy equivalent rules from private infrastructure cannot be determined from the repos. It would be high only with `writerMode=GRPC` and no external alerting.

**Recommendation.** Ship versioned rule files next to the dashboards in both repos (a `PrometheusRule` template gated like the ServiceMonitor, plus a plain rules YAML for Alloy/Mimir users). Minimum page-level rules: CN seconds-since-last-ack, back-pressure state, zero active streaming connections, unacked prune, missing blocks; BN seconds-since-last-ack with publishers connected, zero publishers, persistence failures, aggregate flow-control pauses, contiguous tip not advancing. Make readiness reflect ability to ingest and have the central monitor consume an ack-age signal. The richer `/statusz` endpoints exist but are not handed to the central monitor.

**How to test.** Game day on staging: inject each stall mode (wedged block, flow-control latch, read-only persistence volume, deleted block-nodes.json, suspended worker thread) and record time-to-page for the CN operator and the BN operator separately.

Tracking: CN#26787, CN#24384 (neither covers shipping rule files or ingest-aware readiness).

---

#### gap-x-ops-readiness-signals-2 — The BN ack clamp is silent: no lag or age gauge and no log naming the wedged block

*Repo: both. Severity: medium (reported high). Status: partially-confirmed.*

**What the code does (BN, confirmed).**

- `correctForResendAndStreaming` returns `earliestKnownGap - 1` with no log and no metric (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:715-728). If the clamped value is not above `lastPersistedBlockNumber` the ack branch in `handlePersisted` is skipped silently (:616-634).
- `metrics.latestBlockNumberAcknowledged.set()` (:633) runs after the `parallelStream().forEach(sendAcknowledgement)` loop (:628-632), so a blocked ack write freezes the gauge exactly as a clamp does.
- Gauges: open connections, lowest/highest inbound, latest acknowledged (:1654-1720). No lag, age or oldest-unacked gauge. Highest-inbound advances on header handling (:1174-1200).
- Acks are logged at TRACE (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:323-327), ending codes at DEBUG (:370), stall detection at DEBUG (LiveStreamPublisherManager.java:881). Chart log level is INFO (BN:charts/block-node-server/values.yaml:317-321).
- The shipped panel "Inbound Block Numbers (per node)" plots lowest, highest and acknowledged as three absolute series (BN:charts/block-node-server/dashboards/block-node/Hiero-Block-Node-Plugins/stream-publisher.json:329-357); at mainnet heights a 150-block gap is a hairline.
- Heartbeat prints only oldest/newest/next-expected (BN:block-node/server-status/src/main/java/org/hiero/block/node/server/status/ServerStatusServicePlugin.java:353-369).

**Corrections.**

- BN "cannot name a wedged block at any production log level" is too strong. WARNING lines with block numbers exist for verification failures that end streams (:1800-1814), a collected proof with unforwarded batches (:1040-1043), and stale-resend pruning (:1079-1084). A stalled in-flight block increments `publisher_stall_timeouts_sent`, which is on the "Publisher Problems/s" panel.
- The clamp is self-limiting for two of its sources: a stalled in-flight block is evicted once another block completes more than `MaxFutureBlocksBeforeStalled` (default 3) ahead; resend entries are pruned once `staleResendPruneBuffer` (default 100) behind (PublisherConfig.java:51-52). The uncovered case is the window itself (up to ~100 blocks for a resend entry) and any clamp cause that is not a verification failure.
- CN: "neither side exports blocks-of-lag" is false. The CN exports `blockStream_buffer_numBlocksPendingAck`, unacked blocks/bytes saturation, `saturation` and `backPressureState` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/metrics/BlockStreamMetrics.java:141,207-221; recorded at CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockBufferService.java:1037-1039), all with v80 dashboard panels, and logs saturation transitions at WARN (:1153) and ERROR (:730).
- Real CN gaps: no seconds-since-last-ack gauge; no per-block-node ack lag; four (not five) `*ToAck` latency running averages are updated only when an ack arrives (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java:246-267), so they hold their last healthy value during a total ack stall.

**Failure scenario.** An entry lingers in `queueByBlockMap`, `activeResendBlocks` or `blocksToResend`. Acks clamp below it. The BN operator sees publishers connected, items flowing and three overlapping lines; nothing at WARNING for the pure clamp path. Finding the block needs DEBUG/TRACE or a heap inspection. The CN operator does see pending-ack and saturation climbing.

**Impact.** Lengthens diagnosis of a BN-side wedge; the operator who owns the wedge has the weakest view of it. It does not cause or prolong the wedge at protocol level.

**Recommendation.** BN: export `publisher_ack_lag_blocks`, `publisher_seconds_since_last_ack`, `publisher_oldest_unacked_block` (the clamp value) and its age; log at WARNING, rate-limited, when the clamp holds one block for more than a few seconds, with the block number and reason (awaiting proof / in resend set / awaiting verification / awaiting persistence). Until then, lag is derivable as `publisher_highest_block_number_inbound - publisher_latest_block_number_acknowledged`; put that on a panel. CN: export `secondsSinceLastAck` globally and per block node. BN#3996 (consolidating in-flight state) would make a clamp reason easier to expose.

**How to test.** Publisher sends header, items and EndOfBlock for block N with the proof omitted, then N+1..N+200. Assert that within 30 s a BN metric and a BN WARNING name N, and that a CN lag gauge crosses its threshold before saturation reaches the action stage.

---

#### gap-x-ops-readiness-signals-3 — Cross-organisation fault attribution: BN has no publisher identity above DEBUG and `/statusz/inbound` is configuration, not live state

*Repo: both. Severity: medium (reported high). Status: partially-confirmed.*

**What the code does (BN).**

- `/statusz/inbound` merges `knownPublishers()`, `inboundPartners()` and `backfillSources()` into a field named `activeEndpoints`, and returns an empty object whenever `knownPublishers` is empty even if the other lists are not (BN:block-node/health/src/main/java/org/hiero/block/node/health/InboundStatusHandler.java:40-47). Those lists come from files and the address book (BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:574-590, 680-682). Nothing reads the publisher manager's handler map.
- The handler receives only the client-supplied `hiero-correlation-id` metadata; no peer address (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/StreamPublisherPlugin.java:155-163).
- DEBUG-only: handler added / removed (LiveStreamPublisherManager.java:246, :276), "ending with code" (PublisherHandler.java:370), SKIP (:837/:846), RESEND (:856), Behind (:875), DUPLICATE_BLOCK (:891), oversize disconnect (:821), onComplete (:968), stalled-block end (LiveStreamPublisherManager.java:881). `endAllHandlersAndClearTracking` (:673-700) logs nothing, and neither does its PERSISTENCE_FAILED call site.
- All publisher metrics are unlabelled (`@todo(1415) add label`, PublisherHandler.java:321).
- The one INFO lifecycle line, "Handler {0} is ending mid-block {1}" (LiveStreamPublisherManager.java:356), carries a handler id and block number, not the correlation id.

**Corrections.**

- Fault-type terminations are visible at production level: verification failures at WARNING with block and code (LiveStreamPublisherManager.java:1801-1814), `handleEndError` at WARNING with correlation id and handler id (PublisherHandler.java:905), received EndStream TIMEOUT/ERROR at INFO/WARNING (:731-745, :923), invalid EndStream and EndOfBlock mismatch at INFO (:634, :653, :662). None carries a peer address.
- The correlation id is structured (`N<nodeId>-[STR|SVC]#-JVM<token>`, CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/AbstractBlockNodeConnection.java:159-168), so it does name the consensus node. It is client-asserted, not authenticated.
- The CN already logs `[correlationId/host:port/STATE]` on every connection line via `toString()` (AbstractBlockNodeConnection.java:196-203, :401-403), including the EndOfStream INFO line (BlockNodeStreamingConnection.java:333-338). The original recommendation to add the BN host to CN close lines is already met.
- Real CN gaps: worker-loop stall is a WARN only, checked every 200 ms against a 500 ms threshold, with no metric (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeConnectionManager.java:864-884); no per-block-node last-ack-age gauge.

**Failure scenario.** CN 7 reports its buffer saturating against BN X. BN X's operator sees `publisher_open_connections=3` and cannot tell at INFO whether CN 7 is one of them, whether it was disconnected with a routine code, or whether it stopped sending. For a stall without an EndOfStream code the CN-side evidence (saturation, perhaps send timeouts) is the same for a wedged BN, a BN flow-control pause, a network black hole and the CN's own worker stalling. Each side asks the other to enable debug logging and reproduce.

**Impact.** MTTR for cross-operator incidents; no direct availability effect.

**Recommendation.** BN: log handler connect and disconnect at INFO with correlation id, remote address, last block received, last block acked and the EndOfStream code; add a bounded publisher label to last-item-age and last-block gauges; add a live per-handler view to `/statusz` (peer, state, current block, budget, penalty end, last ack sent); fix the empty-object shortcut and rename or document `activeEndpoints`. CN: export worker-stall and per-block-node last-ack-age metrics. Document the correlation id as the shared incident key in both runbooks.

**How to test.** Blind drill: inject one of {BN wedge, BN flow-control latch, CN->BN black hole, CN worker suspended} at random; two people with production-level logs and dashboards for their own side only must each attribute the fault within 5 minutes.

---

#### x-lifecycle-upgrade-11 — The cutover is one-way, has no rollback runbook, and BN readiness is checked by hand

*Repo: both. Severity: medium. Status: partially-confirmed.*

**What the code does.**

- `V0740BlockStreamSchema` runs when `blockStream.enableCutover` is true (default `"true"`, BlockStreamConfig.java:88-89) and `BlockInfo.previewStreamOverwritten` is false (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/schemas/V0740BlockStreamSchema.java:60-74). It logs the pre-cutover trailing state with the comment "once overwritten, the restarted BlockStreamManager cannot reconstruct it" (:116-128), overwrites the `BlockStreamInfo` singleton (:204-225) and sets the one-way flag (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/Hedera.java:1699-1707). Nothing in main sources clears the flag or restores the singleton.
- In BLOCKS mode the record manager is not called per round (Hedera.java:1766-1783); `BlockInfo.lastBlockNumber` "stays at the last record block in BLOCKS mode" (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/BlockStreamManagerImpl.java:634-637).
- A BN with no TSS data returns `MISSING_VERIFICATION_DATA` (BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/verifier/TSSVerifier.java:70-75), which maps to `Code.ERROR`, `END_ALL`, no resend (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:547-553).
- No rollback or roll-forward procedure for `streamMode` or the cutover in either repo's docs (only Helm chart rollback). BN operator steps are documented and manual: reset the store, RSA roster, backfill, TSS bootstrap, and a readiness table checked by hand with grpcurl/kubectl (BN:docs/block-node/operations/preparing-your-block-node-for-wrb-cutover.md:146-157, 204-277, 294-355, 359-400, 448-458).

**Corrections.**

- The rehearsed plan is staged: BOTH + FILE_AND_GRPC + `streamWrappedRecordBlocks=true` with `enableCutover=false` for a release, then BLOCKS + `enableCutover=true` together (CN:hedera-node/test-clients/scripts/solo/e2e-block-stream-cutover/README-three-stage-cutover.md:25-30). Reset, RSA-roster and backfill misconfigurations should therefore surface before the irreversible step; only TSS verification is first exercised at the cutover.
- The CN already supports BOTH after the overwrite (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/records/impl/BlockRecordManagerImpl.java:740-751). A fallback-output window is a configuration choice the rehearsed plan does not take.
- BN automation exists in part: RSA roster auto-fetch from Mirror Node or peers; TSS bootstrap via peer query; `serverStatusDetail` exposes `tssData` and `nodeAddressBook`.
- Not verified: that switching back to BOTH/RECORDS resumes records "with a hole and a stale running hash" (inferred from the frozen `BlockInfo`), and that an un-reset BN falsely acks preview-numbered blocks at cutover.

**Failure scenario.** On cutover day some tier-1 BNs lack TSS data. Each answers the first TSS-signed block with `EndOfStream(ERROR)` to every publisher; CNs cool down for 15 s, reconnect, offer the same block and loop until an operator supplies the data. Record streams have stopped and there is no documented way back, so the authoritative output sits on CN disks (FILE_AND_GRPC) while each BN is fixed.

**Impact.** Operational risk concentrated in one upgrade, with no automated gate and no fallback output.

**Recommendation.** Add an automated readiness gate consumed by CNs or the upgrade tooling (store free of preview data, ledger id present and matching, backfill reached the cutover block). Keep BOTH for a defined window after TSS-signed blocks begin. Write and rehearse a rollback-or-roll-forward runbook on a mainnet-sized fork. Have the BN report not-ready rather than loop on `MISSING_VERIFICATION_DATA` (see bn-tests-11).

**How to test.** Full cutover rehearsal on a mainnet-state fork with deliberately unready BNs (no TSS file, stale preview store, backfill off). Record which failures self-heal, which need operator action, and time until every BN is gap-free.

Tracking: falls under CN#24383, CN#24384, CN#23185, CN#25013; CN#28298 reports the three-stage rehearsal panel is flaky.

---

#### gap-cn-wrb-precutover-stream-7 — `streamWrappedRecordBlocks` interacts silently with streamMode, writerMode and liveWrite

*Repo: CN. Severity: medium. Status: partially-confirmed.*

`blockStream.streamWrappedRecordBlocks` defaults to **false** (BlockStreamConfig.java:95), and `hedera.recordStream.liveWritePrevWrappedRecordHashes` to true, so none of the combinations below occurs on pure defaults. Each needs the flag set to true (the planned pre-cutover WRB phase) and then left on or combined inconsistently. There is no startup validation of the combination anywhere in hedera-app.

**What the code does, per combination.**

1. **BLOCKS + FILE_AND_GRPC + flag true.** `FileAndGrpcBlockItemWriter` forwards to gRPC only when `streamToBlockNodes() && !streamWrappedRecordBlocks()`, with no log on the suppressed path (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/FileAndGrpcBlockItemWriter.java:45-74). `HandleWorkflow` skips the record manager in BLOCKS mode (HandleWorkflow.java:626), so no WRBs exist either. Nothing reaches block nodes; no back pressure (needs GRPC); blocks still land on disk. If a BN connection is active, the freeze wait runs to `hedera.nowFrozenWriteTimeout=60s` and logs a WARN (Hedera.java:1832-1838, 1876-1894).
2. **GRPC + BOTH + flag true.** The main supplier returns a plain `GrpcBlockItemWriter` with no flag check (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/BlockStreamModule.java:106-113); the "wrb" supplier (:125-131) feeds the same singleton `BlockBufferService`, whose `openBlock` replaces an open `BlockState` and ignores an open when the existing one is closed (BlockBufferService.java:357-371). Downstream effect of the mix was not traced.
3. **FILE + flag true.** `streamToBlockNodes()` is `writerMode != FILE` (BlockStreamConfig.java:105-107), so the buffer never starts and WRB writes return silently (BlockBufferService.java:202, 348, 388, 418). This contradicts the Javadoc on `streamToBlockNodes()` (:100-104) and on the wrb supplier (BlockStreamModule.java:117-120). `hapiTestPreCutover` runs this combination (CN:hedera-node/test-clients/build.gradle.kts:257).
4. **Cached vs live read.** `BlockRecordManagerImpl` caches the flag in a final field (:305); `FileAndGrpcBlockItemWriter` re-reads it per call (:46). Turning forwarding on mid-block is benign (null `BlockState` returns). Turning it off mid-block leaves an open, never-closed `BlockState`; the resulting stall is plausible, not traced.
5. **Flag true + `liveWritePrevWrappedRecordHashes=false`** (or before voting state is initialised). WRB forwarding lives only in `updateWrappedBlockHashes` (BlockRecordManagerImpl.java:876-893), called only at :1052 under `(votingBlockNumInitialized() || votingComplete) && liveWritePrevWrappedRecordHashes()`. No WRBs and no preview blocks are streamed. The solo script's 0.79.0 stage uses this deliberately with no BN deployed.

**Failure scenario.** The switch to BLOCKS is applied by changing `streamMode` only, with the WRB flag still true. CNs write native blocks to disk and send nothing to BNs; no error on the BN side, one WARN per freeze on the CN side. The repo's cutover script does set and verify the flag false at the BLOCKS stage (solo-three-stage-block-stream-cutover.sh:2087-2091), so this is an operator-error path.

**Impact.** Unvalidated configuration hazard plus Javadoc drift. Nothing is lost on the CN (file writer), but BNs fall behind with no metric for "streaming enabled but nothing forwarded".

**Recommendation.** Validate the combination at startup and on config update; fail fast or log ERROR with a metric. Derive one effective "what goes to gRPC" decision in one place, fixed for the component's lifetime. Make the buffer reject a second number space. Correct the Javadoc.

**How to test.** Parameterised startup test over streamMode x writerMode x streamWrappedRecordBlocks x liveWritePrevWrappedRecordHashes asserting, per cell, which block type reaches a simulator or that startup is refused.

---

### Test gaps (medium)

#### x-safety-13 (with x-security-14) — Nothing tests a wrong-hash, out-of-bound or non-durable acknowledgement, or a crash after ack

*Repo: both. Severity: medium. Status: partially-confirmed.*

This is a test and hardening gap. The checks a test would assert do not exist in production code.

**What the code does.**

- **Hash.** `BlockAcknowledgement` carries `block_root_hash = 2` ("Publisher MAY use it to verify", BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto:288-305). The CN streaming package never reads it; `handleAcknowledgement` uses only `blockNumber()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java:204-207). The CN's BN simulator builds acks with the number only (CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/junit/hedera/simulator/SimulatedBlockNodeServer.java:1253-1264).
- **Bound.** `acknowledgeBlocks` has no upper bound; when the ack exceeds the produced or streaming block it jumps `streamingBlockNumber` to `max(current, ack+1)` (BlockNodeStreamingConnection.java:278-320). `handleEndOfStream` feeds `endOfStream.blockNumber()` through the same path (:327-341). The buffer watermark is `Math.max` with no validation (BlockBufferService.java:531-549, 614-640). Unit tests assert this as intended (`BlockBufferServiceTest.testFutureBlockAcked`, :1167-1195; EndOfStream with `Long.MAX_VALUE`, BlockNodeStreamingConnectionTest.java:1276-1290). Ack-ahead is a designed catch-up mechanism (comment at BlockNodeStreamingConnection.java:305-310).
- **Durability.** No `force(` / `fsync` / `SYNC` / `DSYNC` in BN `block-node/**/main`; the CN's `BlockBufferIO` uses plain `Files.write` (CN:.../BlockBufferIO.java:280). BN e2e uses graceful `restartContainerCmd` only (BN:tools-and-tests/suites/src/main/java/org/hiero/block/suites/BaseSuite.java:296-300). The comment in `testBlockBufferDurability` says restart plus buffer persistence is not tested there (CN:.../suites/blocknode/BlockNodeSimSuite.java:236-264).
- **x-security-14 (BN flow control).** `LiveStreamPublisherManagerFlowControlTest` (:140-212) covers the aggregate path only as far as "budgets cleared, metric incremented", with two handlers at 10/10. No publisher-module test runs the refresh after an aggregate pause and expects budgets to return, covers a silent slot holder with no other block completing, or a publisher-selected END_ALL failure type. (The auditor sampled, not exhausted, the simulator and e2e directories.)

**What already exists (the original overstated the gap).**

- CN's BN simulator: EndOfStream with arbitrary code and block number, BehindPublisher, SkipBlock, ResendBlock at arbitrary numbers, ack suppression, restart with or without state (SimulatedBlockNodeServer.java:300-366). `publisherHandshakeResponses` sends BehindPublisher at lastVerified-1 (roughly "ack then forget"); `publisherHandshakeTooFarBehind` uses the same controls.
- BN simulator: `invalidBlockHash` (BlockGeneratorConfig.java:42), `MidBlockFailType`, `EndStreamMode`, slow-down modes. BN suites cover bad proof, duplicate, skip and multi-publisher acks (PositiveMultiplePublishersTests.java:581-749).
- Still absent on the BN side: win-and-stall, header spam, TOO_FAR_BEHIND with a huge latest value.

**Failure scenario.** A BN refactor that acks on verification rather than persistence, or acks the wrong number after a resend, passes CI and shows up as missing blocks later. With `minAcksRequiredPerBlock=1` (default) a single wrong ack is enough for the CN to release a block.

**Impact.** Regressions in ack truthfulness or durability are undetectable by tests in either repo.

**Recommendation.** Decide the ack contract first (is the CN to check `block_root_hash`; is an ack above the last produced block legal on a streaming connection). Then add simulator modes for wrong hash and ack-then-forget on the CN side and win-and-stall / header spam / garbage body on the BN side. Add crash-consistency tests for BN block files and the CN buffer directory. Model-check the ack/prune/crash state machine and turn counterexample traces into simulator scripts.

**How to test.** Jepsen-style harness: N CNs, M BNs, nemesis = {partition CN-BN, kill -9 CN, power-cut BN, lying BN, stalling publisher}; checker = every block number produced is readable with the correct root hash from at least one BN, and no CN pruned a block before that was true.

Mitigations: raising `minAcksRequiredPerBlock` (CN#28398 proposes 3) dilutes one lying BN; BN#4029 bucket recovery. Nearest tracking: BN#1478, BN#1663, BN#3600, CN#21649.

---

#### cn-tests-1 — No network-level fault injection in any CN protocol test

*Repo: CN. Severity: medium (reported high). Status: partially-confirmed (two verifiers).*

**What the tests can do.** `BlockNodeAction` offers START / SHUTDOWN(_ALL), injected responses (EndOfStream, SkipBlock, ResendBlock, BehindPublisher), `UPDATE_SENDING_BLOCK_ACKS` and assertion verbs (CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/spec/utilops/BlockNodeOp.java:312-349). Simulator shutdown is `server.stop()`. `BlockNodeContainer.pause()` is misnamed: it runs `StopContainerCmd` (graceful) (CN:.../containers/BlockNodeContainer.java:510-537); there is no docker pause / SIGSTOP. The only latency lever is a fixed `Thread.sleep(1500)` before acks (SimulatedBlockNodeServer.java:722-726). No toxiproxy / netem / iptables anywhere in test-clients. The only WAN emulation in the CN repo is static netem in the longevity workflow: 42 ms delay from BNs, 21 ms +/- 5 ms from CNs, 0.1% reorder, no loss, no variation (CN:.github/workflows/833-call-single-day-longevity-test.yaml:110-112, 756-762).

**Why it matters: the streaming connection has no silent-peer detector.**

- `checkActiveStreamingConnectionStalled` only does `logger.warn`; its Javadoc ("the connection will be closed") is false. The "heartbeat" it reads is the CN worker loop's own timestamp (BlockNodeStreamingConnection.java:679, 702, 972), so it measures local thread liveness, not peer silence (CN:.../BlockNodeConnectionManager.java:864-885; `connectionStallThresholdMillis=500`).
- High-latency evaluation runs only inside `handleAcknowledgement` (BlockNodeStreamingConnection.java:204-234; `highLatencyThreshold=30s`, `highLatencyEventsBeforeSwitching=5`). No ack, no evaluation.
- The monitor loop has no ack-age or receive-idle trigger for the streaming connection (BlockNodeConnectionManager.java:548-592). The observing connection does have `IDLE_RECEIVE` (BlockNodeObservingConnection.java:251-263).
- PBJ client (0.14.0 sources): on read timeout (`grpcOverallTimeout` 30 s) it sends a PING and loops; it never fails the call on a missing PONG. HTTP/2 ping is an opt-in per-node setting that is only parse-tested (see cn-transport-5).
- Remaining detectors: send timeouts (2 s base + 250 us/KB, max 30 s; 3 per 60 s closes with TIMEOUT, BlockNodePublisherConnection.java:708-775) and the buffer action stage (`actionStageThreshold=50.0` of `maxBlocks=150` = 75 unacked blocks, about 150 s; BlockNodeConnectionManager.java:788-826). `BlockBufferConfig.actionGracePeriod` (20 s) is unread and bounds nothing.

**Corrections.**

- "BN accepts data but never acks" is functionally covered: `testProactiveBlockBufferAction` disables acks and asserts the 50% action-stage switch within a 2-minute window (BlockNodeSimSuite.java:170-198). What is missing is a time bound under defaults and the true transport cases.
- Latency alone is exercised cross-repo by the BN repo's Chaos Mesh solo scenarios (delay only; see bn-tests-2).
- Unverified: whether send timeouts need the kernel send buffer to fill (HTTP/2 window exhaustion may trip them sooner with larger blocks), and whether acks from observer connections keep the buffer drained so the saturation trigger never fires for a dead primary. Both are what the missing tests would settle.

**Failure scenario.** A BN host loses power or a firewall starts dropping packets (no FIN/RST). With small blocks the CN's writes succeed into buffers, no ack arrives, the stall check only logs. By static reading the CN holds the dead connection until 75 unacked blocks (~150 s) or three send timeouts. No test shows whether fail-over takes 5 s or 150 s.

**Impact.** Slow, unmeasured fail-over; no block loss in the window (buffer holds 150 blocks; FILE_AND_GRPC also writes to disk). A regression in time-to-failover would pass every suite. The missing ack-age detector on the primary stream is a design issue in its own right.

**Recommendation.** Put a fault-injecting TCP proxy between CN subprocesses and both the simulator and the real BN, with verbs for black-hole, half-open, latency, loss, rate limit and one-direction drop. Assert a bound on time-to-failover under default config for each. Separately decide whether a silent peer should be detected by an ack-age timer or HTTP/2 ping with PONG timeout rather than by buffer growth.

**How to test.** Black-hole the active BN (both directions, then each direction) under default config with 2 BNs; measure time to "Selected new block node for streaming" and peak unacked count. Repeat with 1% and 5% loss plus 200 ms RTT and assert no block is lost or duplicated on the BN.

Tracking: partial overlap with BN#3600, CN#27421 (draft), CN#21649, CN#24381; none covers black-hole, half-open or asymmetric partition.

---

#### cn-tests-2 — Default mode prunes unacked blocks on a long BN outage; the recovery half is never tested

*Repo: both. Severity: medium (reported high). Status: partially-confirmed (two verifiers).*

**What the code does.** With back pressure off (default), the prune loop removes unacknowledged blocks, including incomplete ones (WARN only for those), once `maxBlocks` or `maxBytes` is exceeded (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockBufferService.java:905, 957-975). A BN whose wanted block is below the CN's earliest buffered block gets `applyCoolDown(BlockNodeOutOfRange)` and is excluded from selection (CN:.../BlockNodeConnectionManager.java:1386-1396); it must get the gap elsewhere. This is intentional: the Javadoc at BlockStreamingBase.java:74-76 says every block stays on disk, so the buffer prunes instead of stalling.

**What is tested.**

- `noBackPressureWhenBlocksAndFileAndGrpc`: real BN, `maxBlocks=15`, BN shut down, 20 blocks, asserts no back pressure. The BN is never restarted (CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/suites/blocknode/BlockNodeBackPressureSuite.java:43-84).
- `publisherHandshakeTooFarBehind` (simulator, default FILE_AND_GRPC, `maxBlocks=15`): BehindPublisher / ResendBlock for a pruned block -> `EndStream(TOO_FAR_BEHIND)`, production continues (BlockNodeSimSuite.java:408-461). So the CN-side reaction is tested.

**What is not.** Cross-system convergence. The real-BN test image has neither backfill nor cloud-storage plugins (BlockNodeContainer.java:66-79). Simulator catch-up is `Math.max(lastVerifiedBlockNumber, highestPeerVerifiedBlock(nodeId))`, an instantaneous jump (BlockNodeController.java:338-339).

**Recovery paths that exist on the BN side, both opt-in.**

- `cloud-storage-download` (BN#4102 / #4029, at BN HEAD) reads the CN upload bucket; it has plugin-level unit and integration tests. It is absent from the default helm plugin list (BN:charts/block-node-server/values.yaml:115) and defaults endpoint, bucket and credentials to empty (CloudStorageDownloadConfig.java:33-43). No CN-side production uploader for regular blocks was found under `com.hedera.node.app.blocks`; the bucket path appears to depend on an external uploader of CN block files.
- `backfill` is in the default plugin list, but its sources are commented out by default (values.yaml:354-359).

**Failure scenario.** All BNs a CN streams to are unavailable for more than ~5 minutes (common-mode BN bug, bad release, regional outage). The CN prunes. On return each BN's next-expected block is below the CN's earliest and it is cooled down on every selection pass (15 s / 30 s, re-evaluated each pass). If the outage hit every BN, no peer holds the range; recovery depends on the operator-enabled bucket path. Whether the network converges without manual intervention has not been exercised end to end. BN#3839 documents the related field symptom (a backfilled BN never gets back inside the CN buffer window).

**Impact.** No block loss at source (CN disk) and no consensus stall. Operational risk at cutover: the designed safety net is new, opt-in and unproven end to end.

**Recommendation.** Extend the FILE_AND_GRPC test: restart the BN after the buffer has pruned past its last block and assert the BN eventually holds a gap-free chain and the CN resumes streaming to it. Add backfill and cloud-storage-download to `BlockNodeContainer` for that test. Add a two-BN variant with both down past the buffer horizon. Decide whether cloud-storage-download belongs in the default plugin profile for tier-1 BNs.

**How to test.** 4 CN x 2 real BN (with backfill), default config; stop both BNs for 3x the buffer horizon under load, restart them 60 s apart; assert via subscribe that every block number is present with matching hashes; measure time to convergence.

Tracking: BN#4081 (E2E for buffer saturation, not yet written), BN#4080 / PR #4152, BN#3839, CN#21649, CN#28398.

---

#### cn-tests-3 — CN fault-path HAPI tests run against a simulator that diverges from the real BN publisher

*Repo: both. Severity: medium (reported high). Status: partially-confirmed (two verifiers).*

All protocol-level fault injection (EndOfStream codes, Skip, Resend, Behind, slow or missing acks) is in BlockNodeSimSuite, BlockNodeTlsSuite and WrbStreamingSuite, against `SimulatedBlockNodeServer`. The `BlockNodeMode.REAL` suites (BlockNodeSuite, BlockNodeBackPressureSuite, NodeDeathReconnectBlockNodeSuite, BlockNodeSoftwareUpgradeSuite) only stop/start containers, restart CNs and upgrade.

**Divergences** (simulator lines in CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/junit/hedera/simulator/SimulatedBlockNodeServer.java):

| Aspect | Simulator | Real BN |
|---|---|---|
| Ack | Sent inside the EndOfBlock branch, broadcast to all streams, number only (:684-728, :1260-1263). Optional fixed 1500 ms delay; toggle to suppress | After verification and persistence, with root hash |
| Proofs | Logged only (:646-675); BAD_BLOCK_PROOF / PERSISTENCE_FAILED / ResendBlock only when injected | Verified; can end stream or request resend |
| Duplicate header | Bare ack for a completed block (:595-604); SkipBlock only when another stream is mid-block (:607-621) | `SKIP_AND_ACK` within `duplicateBlockSkipWindow=5`, else `EndOfStream(DUPLICATE_BLOCK)` (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:1114-1122; PublisherConfig.java:59) |
| AcknowledgeOnly | No branch in `onNext` (:562-684); silently ignored, although production CN observers send it | Handled (BN:.../PublisherHandler.java:484-524) |
| CN EndStream | Stream removed from tracking (:562-564); earliest/latest not validated | Validated (PublisherHandler.java:617-750) |
| After EndOfStream | `pipeline.onNext` only (:900-921); stream left open | Handler shut down, stream completed |
| Message size | 4 MiB under the comment "Default values of the actual block node" (:80-81, :186) | 131_072_000 (BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:40), same as the CN hard limit, plus a per-block cumulative ceiling (PublisherHandler.java:818-825) |
| Flow control | `request(Long.MAX_VALUE)` (:755) | Per-handler and aggregate budgets; parks reads |

**Corrections.** The missing root hash hides nothing today because the CN does not read it. The 4 MiB cap makes the simulator stricter, not looser: it cannot mask a bug the real BN would accept, but messages between 4 MiB and 125 MB cannot be tested against it (the original "6 MB item" example was inverted).

**Failure scenario.** A CN change that mishandles SkipBlock followed immediately by an ack for a higher block, the BN completing the stream after EndOfStream, an AcknowledgeOnly round trip, or BN read back-pressure passes every simulator test. The real BN's `SKIP_AND_ACK` / `DUPLICATE_BLOCK` window, the path a lagging CN actually hits, has no fault-injected end-to-end coverage with the real CN client; the BN repo covers the BN side with its own simulator as publisher (see bn-tests-6).

**Impact.** Cross-repo protocol regressions of the kind already seen (CN#27620, BN#3772, BN#3814, CN#27644) can escape CI.

**Recommendation.** Either drive the same fault matrix against the real BN container through a proxy plus BN-side test hooks, or make the simulator a thin wrapper around the real stream-publisher plugin with fake verification and persistence so decision logic is shared. Minimum: fix the 4 MiB cap and its comment, ack with a root hash after a configurable delay decoupled from EndOfBlock, implement the skip-window / duplicate rules and AcknowledgeOnly, complete the stream after EndOfStream.

**How to test.** Contract test: replay one recorded publisher session (duplicates, mid-block header change, AcknowledgeOnly, oversize block) against both the simulator and the real BN and diff the response sequences.

---

#### bn-tests-6 — The BN simulator diverges from the CN streaming client

*Repo: both. Severity: medium. Status: partially-confirmed.*

The mirror image of cn-tests-3. Simulator paths are under BN:tools-and-tests/simulator/src/main/java/org/hiero/block/simulator/.

1. **Transport.** `ManagedChannelBuilder.forAddress(..).usePlaintext().build()` with no compression, deadline or keepalive (grpc/impl/PublishStreamGrpcClientImpl.java:97-99). The CN default is ZSTD over PBJ (`grpcCompressionType` default "ZSTD", CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:89; applied at CN:.../BlockNodeClientFactory.java:116-124). No BN-repo client enables TLS or compression.
2. **Responses.** One `AtomicReference` slot, polled only between batches and only for resend/skip (PublishStreamGrpcClientImpl.java:119-121). `PublishStreamObserver` calls `updateLastAcked()` with resend, skip and behind block numbers (:71-82). BehindPublisher is not strictly ignored: it is stored and can be handed to `handleNodeBehind` later when the stream is disabled (:141), never promptly.
3. **EndOfStream.** Immediate reconnect to the same address at blockNumber+1 (mode/impl/PublishClientManager.java:90-96, 141-146). The CN applies 5-per-30 s, node and global cool-downs, and fails over.
4. **Transport error.** `streamEnabled=false` and nothing else (PublishStreamObserver.java:125-130). The CN reconnects.
5. **Resend.** `resetToBlock` regenerates from block 0 (CraftBlockStreamManager.java:230-246), so the CN's "block no longer buffered -> TOO_FAR_BEHIND" branch (CN:.../BlockNodeStreamingConnection.java:410-420) cannot occur.
6. **Mid-block failure.** ABRUPT throws (PublishStreamGrpcClientImpl.java:210-212); the `finally` at PublisherClientModeHandler.java:111-113 then calls `onCompleted()` plus `channel.shutdown()`, a graceful half-close, contradicting `MidBlockFailType`'s Javadoc. EOS mode calls `onError`. Neither produces a silent half-open connection.
7. **Missing behaviours.** No AcknowledgeOnly, no jump-ahead on a higher ack (CN: BlockNodeStreamingConnection.java:302-304), no multi-BN priority; fixed `blockItemsBatchSize=1000`.
8. **Content.** Unseeded `new Random()` (CraftBlockStreamManager.java:119, :422); two simulators never produce identical bytes for one block number, whereas all CNs do.
9. **Control loop.** `handleResendBlock`, `handleSkipBlock`, `handleNodeBehind` call `start()` from inside `handleResponse`, itself inside the streaming loop in `start()` (PublishClientManager.java:106, 132, 138). Hygiene only: overflow would need thousands of lost races in one run. Each unwinding frame also calls `shutdown()` again on the shared client.

Fault knobs: `midBlockFail` and `unorderedStream` have zero references under tools-and-tests/suites; `generator.invalidBlockHash` is used by two enabled tests.

**Correction.** Real-CN coverage in the BN repo is not limited to weekend runs: Solo e2e is scheduled on weekdays and weekends (BN:.github/workflows/solo-e2e-scheduler.yml) and a Solo-based k6 workflow has a `pull_request` trigger (job bodies not read). The compression example is only as strong as the BN's unit coverage of zstd request decoding, which was not checked; no BN e2e suite sends a compressed request.

**Failure scenario.** A BN change that breaks under real CN behaviour (a compressed request, an ack-triggered jump to a block the manager did not expect, a reconnect during the previous handler's delayed shutdown) passes every simulator suite on the PR and is first seen in a Solo run or in production.

**Recommendation.** Build the publisher test client from the CN's own streaming classes (`BlockNodeConnectionManager`, `BlockBufferService`, `BlockNodeStreamingConnection` published as a test artifact) fed by a canned block source. Failing that: async per-response handling, bounded resend buffer, cool-downs, reconnect on transport error, ZSTD, AcknowledgeOnly mode, seeded byte-identical blocks, an iterative control loop, and a real abrupt mode (`shutdownNow` or socket drop).

**How to test.** Record the request/response trace of a real CN against a BN under skip, resend, behind and end-of-stream; replay the same conditions with the simulator and diff.

Note: the tracker summary for CN#25521 says ZSTD is not the default; at CN HEAD it is.

---

#### cn-tests-6 — Send-timeout recovery re-sends the block from its header on the same stream; tested against a mock only

*Repo: both. Severity: medium. Status: partially-confirmed.*

**What the code does (CN).** `sendRequest` runs on a virtual-thread executor; on `TimeoutException` the future is cancelled with `cancel(true)` and `handleSendTimeout` runs (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodePublisherConnection.java:561-574). The connection closes only when timeouts in the window reach the limit (:708-777); otherwise TIMEOUT is returned and the worker calls `resetForBlockStart(true)` (`itemIndex=0`, `requestCtr=1`) for items (BlockNodeStreamingConnection.java:1071-1077) and for EndOfBlock (:884-889; reset at :1155-1168). Defaults: 2000 ms base + 250 us/KB, max 30 s, 3 per 60 s (BlockNodeConnectionConfig.java:84-88). Nothing checks whether the timed-out request was delivered.

**What the BN does with a repeated header for the block in progress.**

- Handler state is reset only when the header's number differs (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:558-566). The manager returns ACCEPT for a currently streaming block (LiveStreamPublisherManager.java:286-292, 1173-1181). `handleAccept` registers a fresh queue (PublisherHandler.java:808-815); `registerQueueForBlock` clears any collected proof/end marker (LiveStreamPublisherManager.java:306-320). The forwarder has already pushed earlier batches of the first attempt into messaging (:1517-1570). Messaging therefore carries header N, some items, header N again, all items, proof.
- **Verification: safe.** A batch with `isStartOfNewBlock` cancels the active session and starts a new one (BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/session/BlockSessionHandler.java:101-135); the cancelled session reports `CANCELLED_INCOMPLETE`, which the manager maps to no action (LiveStreamPublisherManager.java:557-559). The BAD_BLOCK_PROOF / mixed-hash outcome in the original report does not occur.
- **Persistence: safe.** Only the whole verified block is written (BlockFileRecentPlugin.java:314-320).
- **Live subscribers: not safe.** `BlockStreamSubscriberSession` forwards any live batch whose block number equals `nextBlockToSend`, with no check for a repeated header (BN:block-node/stream-subscriber/src/main/java/org/hiero/block/node/stream/subscriber/BlockStreamSubscriberSession.java:711-718).

**Failure scenario.** Under transient congestion one request for block N exceeds its timeout after the BN received it. The CN re-sends N from the header. A mirror node on the live stream receives header N and partial items, then header N again with the full block. If the EndOfBlock request is the one that times out, it receives the whole body twice before a single proof. The same malformed shape already arises when a different publisher re-supplies a block after a mid-block drop; the CN timeout retry makes it reachable from a single healthy connection.

**Unknown.** What Helidon's client does when the virtual thread is interrupted inside `sendRequest`. If the interrupt closes the socket, the retry errors and the connection closes (benign). If the thread was parked on HTTP/2 flow control, the stream survives and the re-send happens as described.

**Test coverage.** Only the mocked-`GrpcCall` component test (CN:hedera-node/hedera-app/src/test/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnectionComponentTest.java:1497-1600). The CN simulator logs and ignores a duplicate header (SimulatedBlockNodeServer.java:623-631). BN publisher tests cover a mid-block drop then resend on another stream (PublisherManagerRegressionTest.java:462), not a same-stream re-header, and no subscriber assertion exists for the repeated-header shape. The publish protocol doc has no mid-block restart text.

**Recommendation.** Specify same-stream block restart in the protocol document. Have the subscriber session drop or reset on a repeated header. Consider closing the stream on a send timeout instead of re-sending on a stream of unknown state. Add a real-BN test with a proxy-delayed request.

**How to test.** Proxy that stalls every 50th CN->BN DATA frame for 3 s under load for an hour; verify BN chain integrity and compare live-subscriber output item-for-item with CN block files.

---

#### cn-tests-8 — CN BN-comms suites use node-0 log scrapes as oracle and are excluded from stream validation

*Repo: CN. Severity: medium. Status: partially-confirmed.*

**What the tests do.** `hapiTestBlockNodeCommunication` (tag BLOCK_NODE) is in `prCheckWithoutStreamAndLogValidation` (CN:hedera-node/test-clients/build.gradle.kts:400-406); the tag expression omits STREAM_VALIDATION|LOG_VALIDATION with the comment "We don't want to run stream or log validation for ISS or BLOCK_NODE" (:699-706). No suite under suites/blocknode references `validateStreams`, `StreamValidationOp`, `BlockNodeReader`, `BlockNodeSubscribeClient`, serverStatus or subscribe. `mutliAckWithRollingBlockNodes` (4 real BNs) asserts only "PendingAck: 0", "PendingAck: 10" and "Desired number of observing connections reached" on `byNodeId(0)` (BlockNodeSuite.java:256-328); `validateHappyPath` is a list of `assertBlockNodeCommsLogDoesNotContainText` on node 0 (:331-404). 91 `byNodeId(0)` uses across the suites against 3 `byNodeId(2)` and 2 `allNodes()`. Contiguity is asserted in two simulator tests on the simulator's in-memory received set (BlockNodeSimSuite.java:395-396, 516-517, 571-588), which is wiped on simulator restart (comment at :512-514). The 23 `BlockNodeMode.REAL` usages have no BN-content assertion.

**Correction.** The harness does have BN-content checks, in other tasks: `StreamValidationOp.requireBlockNodeReceived` / `readBlockNodeCopyInBackground` (CN:.../spec/utilops/streams/StreamValidationOp.java:930-1035) and `TssCutoverTest` polling `BlockNodeReader.lastStoredBlock` (:108-123). The gap is that the suites exercising failure paths skip them. That check is also weak for real BNs: `blocksMissingFrom` tests only `number > lastStoredBlock` (:1019-1026), with range read-back as the implicit hole detector.

**Failure scenario.** A regression makes the CN skip a block after fail-over (for example an ack for N+1 advancing past unsent N on a new connection). In `mutliAckWithRollingBlockNodes` the log still shows "PendingAck: 0" and the test passes while the BN has a hole. Tests also depend on DEBUG log wording, so a log refactor can turn a "does not contain" check into a vacuous pass.

**Recommendation.** At the end of every real-BN test, read the BN's block range via subscribe/status and assert contiguity and hash equality with the CN's block files (or a second BN). Assert on metrics and BN state rather than log text, and on all CNs. Re-enable stream validation for the task using `BlockNodeBlockSource` where the test does not deliberately destroy the stream.

**How to test.** Mutation check: introduce an off-by-one in `streamingBlockNumber` advancement after reconnect and confirm at least one HAPI suite fails.

---

#### cn-tests-10 (medium) and bn-tests-10 (low) — Large blocks are not exercised end to end at default limits

*Repo: both. Status: partially-confirmed (both).*

**Limits at defaults.** CN request soft limit 2 MiB (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/config/BlockNodeConfiguration.java:17); CN hard limit `defaultMessageHardLimitBytes=131072000` (BlockNodeConnectionConfig.java:74); `maxBlockSizeBytes=20971520` with `maxBlockSizeLimitEnabled=true` (BlockStreamConfig.java:56-62). BN `server.maxMessageSizeBytes=131_072_000` (ServerConfig.java:40), reused as the per-block cumulative ceiling (`maxTotalBlockBytes`, BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:185), enforced with `INVALID_REQUEST` (:807-825). BN `server.http2.maxFrameSize=8_388_608` (WebServerHttp2Config.java:30). The limits are aligned: a 20 MiB block is about 16% of the BN ceiling.

**What is tested.**

- CN: soft/hard-limit packing and rollback, by unit and component tests with mocks (BlockNodeStreamingConnectionTest.java:1019, 1077; ComponentTest :350, 459, 723). No blocknode HAPI suite generates an item above the soft limit or a block near 20 MiB.
- BN: the cumulative ceiling by unit arithmetic against a mocked pipeline (PublisherHandlerTest.java:2831-2848; LiveStreamPublisherManagerTest.java:3059-3080). Simulator defaults: at most 10 events of 10 transactions (BlockGeneratorConfig.java:32-35); largest suite override 100-200 events. `BlockItemBuilderUtils.createNumberOfLargeBlocks` has no callers. "Large block" tests exist only for cloud-storage-archive and block-access, which bypass the publisher.
- CN's BN simulator rejects any message above 4 MiB (cn-tests-3), so such a test cannot be written against it.
- CITR perf/longevity runs set `BLOCK_NODE_SERVER_MAX_MESSAGE_SIZE_BYTES=300000000` (CN:.github/workflows/support/citr/block-node-values.yaml:52-53; workflows 831:555, 833:575, 835:579, 875:574), which also raises the per-block ceiling; the shipped 125 MB default is never validated under load.
- `hapiTestWraps` and `hapiTestCutover` set `blockStream.maxBlockSizeBytes=0` and tolerate BN rejection: "FILE_AND_GRPC keeps a file drain while the block node rejects the genesis WRAPS blocks" (CN:hedera-node/test-clients/build.gradle.kts:265-269).

**Corrections.**

- A default BN rejecting an ordinary block needs the size budget disabled or bypassed, or an operator lowering `server.maxMessageSizeBytes`. The realistic trigger is the already-tracked oversized single item (CN#24225 / BN#2598). The proxy/ingress-with-smaller-limit variant is not grounded in code.
- The Solo `grpc_tuning.max_frame_size: 8388608` override cited by bn-tests-10 configures the BN->BN backfill client (default 2 MB, BN:block-node/base/src/main/java/org/hiero/block/node/base/client/BlockNodeClient.java:93-94), not the CN->BN publish path.
- The loop is accurate: `INVALID_REQUEST` is transient with no cool-down, so an unacceptable block is retried indefinitely, bounded only by 5 EndOfStreams per 30 s. That path is untested end to end.

**Impact.** Untested risks are performance and memory (flow-control stalls, heap pressure from large item sets, ack latency for 8-20 MiB blocks, the send-timeout formula capping at 30 s) and the unbounded retry of a block a BN will never accept. Nothing checks that the two 131072000 defaults stay in sync across repos.

**Recommendation.** Real-BN tests that produce (a) a single item of 3-8 MB, (b) a block close to `maxBlockSizeBytes`, (c) a block above the BN ceiling, asserting the outcome for each, including that an unacceptable block does not loop forever. Run at least one perf configuration with BN defaults. Remove the simulator's 4 MiB cap. Record block-size and per-request-size histograms.

**How to test.** Parameterised e2e over item sizes {64 KiB, 1 MiB, 4 MiB, 6 MiB} and block sizes up to `maxBlockSizeBytes`, ZSTD on, both sides at defaults: assert all acknowledged and byte-identical on read-back. Soak: 15-20 MiB blocks every 2 s for 30 minutes over a 50 Mbit/s, 150 ms RTT link; record ack latency, send timeouts and saturation.

---

#### bn-tests-1 — No BN-repo test runs a real CN with `streamMode=BLOCKS`

*Repo: both. Severity: medium (reported high). Status: partially-confirmed (two verifiers).*

**What the harness does.** The single generator of CN `application.properties` for Solo runs writes `blockStream.streamMode=BOTH`, `blockStream.writerMode=FILE_AND_GRPC` and `blockNode.connectionStallThresholdMillis=5000` (BN:tools-and-tests/scripts/solo-e2e-test/scripts/lib/cn-application-properties.sh:112, 122, 124). The CN default for the last is 500 (BlockNodeConnectionConfig.java:76). `restore_cn_block_stream_properties` actively undoes Solo's own BOTH->BLOCKS rewrite and fails the deploy if the pod's file does not match (BN:tools-and-tests/scripts/solo-e2e-test/scripts/solo-deploy-network.sh:731-770, called at :841). The only other setter, step 12 of the manually dispatched wrb-distribution-steps1-12, seds `writerMode` to GRPC and leaves `streamMode=BOTH` (scripts/wrb-distribution/stop-cn-record-production.sh:102-105), so back pressure is still off. The "mid-load-backpressure" step in tests/high-load.yaml:57-70 asserts BN messaging queue percent and mirror lag, not CN state.

**Corrections.**

- Back pressure against a real BN is covered in the CN repo: `BlockNodeBackPressureSuite.testBlockBufferBackPressure` (:86-135, `BlockNodeMode.REAL`, BLOCKS+GRPC, saturation, CHECKING status, recovery after BN restart), a 4-real-BN variant (:137-213), and BlockNodeSuite multi-ack with rolling real BNs (:164-240). That coverage uses a pinned released BN image (`BLOCK_NODE_VERSION`, BlockNodeContainer.java:49) and only "BN fully down" as the fault.
- A production stall requires `writerMode=GRPC`, which is neither the default nor the planned cutover setting. At the cutover default the equivalent BN regression shows up as pruned blocks and BN gaps.

**The gap that remains.**

- No BN-repo test runs the cutover default (BLOCKS + FILE_AND_GRPC), where there is no record-stream fallback; the prune path is exercised only under BOTH.
- BN-HEAD ack regressions (delayed or withheld acks, resend clamping, end-stream loops) are not tested against a back-pressure-enabled CN before a BN release.
- Stall-warning behaviour runs 10x more lenient than production defaults.

**Recommendation.** Add Solo profiles for both BLOCKS + FILE_AND_GRPC and BLOCKS + GRPC with CN connection defaults untouched; run smoke, high-load, node-restart and the latency definitions under them on the weekend/RC matrix. Assert on CN-side metrics (back-pressure state, buffer saturation, pending acks), not only BN height.

**How to test.** Solo paired-3 and fan-out-3cn-2bn: (a) pause BN verification or persistence for longer than the CN buffer window; assert CNs fail over, prune or apply back pressure per mode, then recover without manual action; (b) all BNs down for 10 minutes, back up; assert no block is missing on any BN.

Tracking: BN#4081, BN#3600, CN#21649, CN#28298. Nothing tracks a BLOCKS-mode Solo profile or removing the 5000 ms override.

---

#### bn-tests-2 — WAN impairment tests are unscheduled, and `latency-severe` passes when the CN->BN stream never recovers

*Repo: BN. Severity: medium (reported high). Status: partially-confirmed (two verifiers).*

**What exists.** `latency-{cn-to-bn,cn-to-cn,bn-to-bn,all-three,stress,severe}.yaml` and `chaos-foundation-smoke.yaml` under BN:tools-and-tests/scripts/solo-e2e-test/tests/. None is in the daily or weekend/rc matrices (BN:.github/workflows/solo-e2e-scheduler.yml:177-203); tag pushes map to the weekend matrix (:163-165). They run only by `workflow_dispatch` of solo-e2e-test.yml, which auto-installs Chaos Mesh when the test name contains "chaos" or "latency" (:655-664).

**`latency-severe` contradicts its header.** Header: "spread <= 5 after chaos confirms stream survival and recovery" (latency-severe.yaml:26-30) and that the tier mirrors production where high-latency BNs "permanently fall behind" (:15-17). Assertions: `blocks-converged` with `tolerance_blocks: 150` ("the CN<->BN1 stream may die", :183-187); `blocks-increasing` and `block-rate-floor` on `block-node-3` only ("BN1 stream may not recover at this severity tier", :189-203). `assert_blocks_converged` compares only `serverStatus.lastAvailableBlock` across BNs (solo-test-runner.sh:1378-1406), so BN1 can pass via BN-to-BN backfill with its publish stream dead.

**Corrections.** The weak assertions are specific to `latency-severe`. `latency-stress` (5 s + 50% loss) asserts `tolerance_blocks: 5` with `target: all` (latency-stress.yaml:136-149), and `latency-cn-to-bn` asserts on all BNs; they are just not scheduled.

**Fault primitives.** The runner's only network events are `inject-latency` / `clear-latency` (solo-test-runner.sh:822-909); the one template is netem delay with optional loss (chaos-templates/network-latency.yaml.tmpl). One-way is a `direction=to` delay, not a black hole. No partition, bandwidth cap, reorder, corrupt or duplicate. Pod-level events (restart, node-down/up, scale) exist.

**Failure scenario.** A change that prevents a CN->BN stream re-establishing after heavy loss (a cool-down or EndOfStream-limit interaction) merges unnoticed: the latency tests are not run, and `latency-severe` passes anyway. On mainnet a distant BN stays permanently behind and serves only backfilled data.

**Recommendation.** Put `latency-cn-to-bn` and `latency-stress` on the weekend/RC matrix (a small change, since Chaos Mesh install is already conditional). Split `latency-severe` into a divergence check and a recovery check that requires `blocks-increasing` on every BN and tight convergence after clear, and that distinguishes stream recovery from backfill (for example publisher connection count or acked-block progress on BN1). Add partition, one-way drop and bandwidth-limit events to the runner.

**How to test.** paired-3 or 7cn-3bn: full CN->BN1 partition for 2x the CN buffer window, then heal; assert BN1 converges to within 5 blocks, has no gaps, and the CN that prefers BN1 is streaming to it again within a bound.

Tracking: BN#3600 (bandwidth chaos PR #3387 is a draft), CN#21649, CN#27421.

---

#### bn-tests-3 — Long-outage rejoin (BehindPublisher, TOO_FAR_BEHIND, backfill, resume) has no enabled integrated test

*Repo: both. Severity: medium (reported high). Status: partially-confirmed (two verifiers).*

**Designed sequence.** A BN returns after an outage longer than the CN buffer; it answers the offered header with `BehindPublisher(lastPersisted)`; the CN, lacking lastPersisted+1, closes with `EndStream(TOO_FAR_BEHIND)`; the handler calls `notifyTooFarBehind` (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:935-939 -> LiveStreamPublisherManager.java:381); backfill fetches from peers; the CN reconnects after cool-down.

**Coverage.**

- **CN half: covered against a simulator.** `publisherHandshakeTooFarBehind` drives BehindPublisher for a pruned block, asserts `EndStream(TOO_FAR_BEHIND)`, reconnect and continued production, with `maxBlocks=15` and 1 s cool-downs (CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/suites/blocknode/BlockNodeSimSuite.java:398-457).
- **BN half: unit level only.** The three suite tests that would drive it are `@Disabled` ("cannot send 'to far behind' alone", "needs a full rewrite"; BN:tools-and-tests/suites/src/main/java/org/hiero/block/suites/publisher/positive/PositiveMultiplePublishersTests.java:85, :299, :441). The BN simulator cannot drive it: a stored BehindPublisher is not acted on while the stream stays enabled (PublishStreamGrpcClientImpl.java:119-125; PublisherClientModeHandler.java:134-139), and `handleNodeBehind` resets to N, not N+1 (PublishClientManager.java:98-101) whereas the CN uses blockNumber+1 (BlockNodeStreamingConnection.java:471).
- **No integrated test.** `full-history-backfill.yaml` says that at the default `earliestManagedBlock` the node "answers every offer from the Consensus Node with BlockNodeBehind", and raises `earliestManagedBlock` above the chain head (after wiping storage) to avoid the handshake (BN:tools-and-tests/scripts/solo-e2e-test/tests/full-history-backfill.yaml:15-28, :87, :100-101). `node-restart-resilience` restarts immediately. The CN REAL-container rolling test (BlockNodeSuite.java:164-325) runs with `maxBlocks=150` / `ackedBlocksToRetain=125` and does not assert TOO_FAR_BEHIND, backfill or resumption to the returned node.

**Correction to the failure scenario.** The governing step in a long outage is not the 3-per-30 s BehindPublisher limit. In `handleBlockNodeBehind` (BlockNodeStreamingConnection.java:442-494), the first non-ignored BehindPublisher whose block+1 is absent and below earliest closes immediately with TOO_FAR_BEHIND (:489). The `maxBehindPublishersAllowed=3` / `behindPublisherTimeFrame=30s` -> `EndStream(RESET)` limit (:468) and the 5 s ignore period (:450) matter only when BehindPublisher keeps arriving for blocks the CN could still serve. The untested question is the loop TOO_FAR_BEHIND -> cool-down -> reconnect -> BehindPublisher again, racing backfill; and, in most cases, the CN's status pre-check refuses to connect at all (see cn-streaming-connection-4).

**Impact.** A test gap on the path a BN takes after any outage longer than ~5 minutes. Priority is raised by the one field observation of this path failing (BN#3839: a backfilled BN never rejoins the live stream on previewnet).

**Recommendation.** Rewrite the three disabled tests against a CN-faithful client and fix the simulator's BehindPublisher handling (act on it promptly; reset to N+1). Add a Solo definition: scale BN1 down for longer than CN buffer retention, scale up with default `earliestManagedBlock` and non-empty storage; assert backfill triggered, gap closed and CN streaming to BN1 resumed within a bound.

**How to test.** Solo 2cn-2bn: node-down BN1 for 15 minutes under basic-load, node-up; within N minutes assert BN1 contiguous from 0 to head, `publisher_open_connections` on BN1 > 0, and CN logs show streaming to BN1 resumed.

Tracking: BN#3839, BN#4081, BN#3994, BN#3946, BN#3945, BN#1663/#1664/#1665, CN#21649.

---

#### bn-tests-5 — Multi-publisher arbitration is tested single-threaded only, with no storage oracle

*Repo: BN. Severity: medium. Status: partially-confirmed.*

**What the code relies on.** `LiveStreamPublisherManager` correctness under concurrency rests on lock-free interleavings across about ten shared structures (`nextUnstreamedBlockNumber` CAS, `blocksToResend`, `activeResendBlocks`, `queueByBlockMap`, `blockProofs`, `endBlocksReceived`, `activeStreamHandlerByBlock`, `persistedAheadOfAck`, the `resetIsActive` gate), touched by handler threads, the forwarder, the messaging notification thread and scheduled tasks. Production comments already record races: "an entry left behind by a TOCTOU race between..." (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:607-608), stale-resend pruning (:1055-1082), CAS notes (:834-845).

**What the tests do.** The manager is built on `BlockingExecutor` + `ScheduledBlockingExecutor` with hand-pumped queues (`executeSerially()`, ~20 call sites) and handlers are driven from the test thread (BN:block-node/stream-publisher/src/test/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManagerTest.java:174-176, :3075-3077, :4196-4198). Real thread contention exists only for forwarder/refresh restart (`LiveStreamPublisherManagerRecoveryTest.runConcurrently`, :145, used at :308, :437, :505) and one blocked `onNext` (PublisherHandlerFlowControlTest.java:106/:127). No test runs two or more handlers concurrently through `getActionForHeader` / `endOfBlock` / `blockIsEnding` / `handlePersisted`. No `Random` / `RepeatedTest`, no jcstress or Lincheck. `TestResponsePipeline` is a plain recorder with no ordering or monotonicity oracle (BN:block-node/app/src/testFixtures/java/org/hiero/block/node/app/fixtures/pipeline/TestResponsePipeline.java:17-21).

At system level, `testMultiPublisherSkip` asserts only that either simulator saw a status containing "skip_block" and `publishedBlocks() > 0` (PositiveMultiplePublishersTests.java:643-676).

**Corrections.** One unit test uses a third handler (`testMultipleStalledHandlersAllTerminated`, :3744-3760; its own comment says it "fails because handler 1 gets end stream, but no on complete call"). Other enabled two-simulator tests exist (Acknowledgements :594, DuplicateBlock :678, BadBlockProof :703, `testAutonomousBackfill` :148), all asserting status substrings or ack broadcast. Some suites read blocks back by number (backfill tests, GetBlock API tests); none asserts 0..N contiguity and block integrity after a multi-publisher race.

**Failure scenario (illustrative, not demonstrated).** Handler A's `blockIsEnding(N)` races a persisted notification for N+1 while handler B's header for N is in `getActionForHeader`, leaving N in neither `queueByBlockMap` nor `blocksToResend`, or leaving a stale resend entry that clamps later acks. On mainnet it would appear as a BN whose ack watermark stops advancing with ~30 publishers attached. The flaky ack-stall reports BN#4106 / #4038 / #4051 / #3976 are consistent with this class.

**Recommendation.** Plugin-level randomized stress test: 8-32 publisher threads streaming the same canonical chain with random delays, mid-block drops, duplicate headers and reconnects, on real executors, with an oracle checking (1) messaging received every block exactly once, whole and in order, (2) acks are monotone and never exceed the highest contiguous persisted block, (3) the run terminates with nothing left in the tracking maps. Consider jcstress or Lincheck for the four entry points. The state space is also a good model-checking target.

**How to test.** Seeded property test, 10k iterations nightly: N publishers, each a random walk over {send header, send items, send proof+end, drop connection, go silent, resend on request}, plus random persisted / verification-failed / backfill notifications; fail on any oracle violation or no progress for K steps.

Tracking: BN#1663 (+#1664/#1665/#1943), BN#1478, BN#3436, BN#3996/#3998, BN#3995. Nothing tracks a concurrent stress test with a storage oracle.

---

#### bn-tests-8 — No test kills or restarts the BN at a chosen protocol point; persistence failure has no end-to-end test

*Repo: BN. Severity: medium. Status: partially-confirmed.*

**What exists.**

- `node-restart-resilience`: one `restart` event on block-node-1 at a fixed delay of 15 (BN:tools-and-tests/scripts/solo-e2e-test/tests/node-restart-resilience.yaml:26-31). `execute_restart` is `kubectl rollout restart` + `rollout status` (solo-test-runner.sh:308-320): a graceful SIGTERM restart, not a kill. Assertions: node-healthy, block-available min_block 0, no-errors, blocks-increasing (:50-71); the runner's `archive-contiguous` and `blocks-converged` assertions are not used. It runs only on topology `single` (1 CN, 1 BN) in the weekend/rc matrix (solo-e2e-scheduler.yml:190).
- Container suites: `restartBlockNode` is called once, in the backfill test after blocks 0-2 are deleted (PositiveMultiplePublishersTests.java:193), at an uncontrolled point.
- No failpoint mechanism. Runner events (solo-test-runner.sh:822-909) include no disk-fill, IOChaos or pod-kill; the generic `command` event (:872) could do it ad hoc but no test does.
- Persistence failure: two manager unit tests (`persistenceFailurePublishesResetNextExpectedBlock`, LiveStreamPublisherManagerTest.java:425; `testHandlePersistedNotificationFailedPersistence`, :2363) and one handler unit test (PublisherHandlerTest.java:227), all with synthetic notifications. On the CN side, one simulator test injects a single `EndOfStream(PERSISTENCE_FAILED)` with 1 s cool-downs and asserts reconnect with no gap (BlockNodeSimSuite.java:353-359).
- CN-repo suites call `shutDownImmediately()` on real BNs mid-stream (BlockNodeSuite.java:269-295, BlockNodeBackPressureSuite.java:67-251), also at uncontrolled points.

**What is not exercised.** A kill at: header received but no proof; proof forwarded but not persisted; persisted but not acked; resend in flight. Sustained disk-full behaviour against a real BN; BN health during it (not marked unhealthy, per the `@todo` at LiveStreamPublisherManager.java:651); recovery when space returns.

**Failure scenario (hypothetical).** A BN is killed after forwarding block N to messaging but before persisting it, while the CN has moved on. On restart the BN's startup seeding and the CN's reconnect must agree on N; if they do not, the BN reports BehindPublisher repeatedly or leaves a gap at N that only backfill can close. Restart-state bugs BN#3814, #3249 and #3240 show this class has occurred.

**Recommendation.** Add an in-process failpoint to stop the app at named points (after header accepted, after proof forwarded, after verification, after persist before ack) and restart it on the same data directory against a CN-faithful publisher; assert no gap and no duplicate. Add a disk-full container test (small tmpfs volume) and a Solo event using Chaos Mesh IOChaos, asserting clean EndOfStream, a health change (once bn-messaging-verify-persist-ack-11 is fixed) and resumption. Use `kill -9` / pod delete with zero grace, not only rollout restart. Run node-restart-resilience on multi-CN topologies under load with a contiguity assertion.

**How to test.** Crash-recovery loop: 500 iterations of stream at 2 blocks/s, SIGKILL the BN at a random instant, restart, reconnect; after each, subscribe 0..head and verify contiguity and hashes.

---

#### bn-tests-11 (medium) and cn-tests-9 (low) — No rolling BN upgrade under traffic and no systematic CN/BN version-skew matrix

*Repo: both. Status: partially-confirmed (bn-tests-11 by two verifiers; cn-tests-9 by one).*

**Upgrade coverage that exists.**

- BN:.github/workflows/e2e-node-operator.yaml (nightly and per PR): install base -> push blocks 0-2 -> `helm upgrade` to snapshot -> push 3-4. "No consensus node; blocks are replayed from fixtures" (:4-8). Nothing streams during the upgrade.
- BN Solo scheduler: one CN version per run; tag push = tagged BN vs latest GA CN, Sunday rc = BN main vs CN rc, daily/weekend = BN main vs CN main (BN:.github/workflows/solo-e2e-scheduler.yml:216-250). Incidental skew, not an N-1/N/N+1 matrix; no scheduled run pairs an older BN release with a newer CN.
- wrb-distribution-steps1-12: two real `FREEZE_UPGRADE`s (v0.76.1, then latest rc) with CNs pushing to a BN in FILE_AND_GRPC (tests/wrb-distribution-steps1-12.yaml:436-449, 539-549). Manual dispatch only, not under load.
- CN `BlockNodeSoftwareUpgradeSuite`: 4 CNs, BLOCKS+GRPC, real BN, three `upgradeToNextConfigVersion()` cycles (:150-204). Config-version bumps on the same binaries against an unchanged BN: no true skew.
- CN workflow 906 (BN-version matrix): `workflow_dispatch` only, requires CN refs and BN versions as inputs (CN:.github/workflows/906-cron-block-node-matrix.yaml:3-17). Only the BN container image varies; the CN compiles against BN protobufs pinned by the single `block-node-version` key (v0.47.0; CN:hiero-dependency-versions/build.gradle.kts:25-37). Its plan doc says it "has not run on the real runners" (CN:.github/workflows/docs/bn-matrix-plan.md:8-14, :67-68).
- CN unit: `testOnNext_unknown` feeds only an UNSET response oneof (BlockNodeStreamingConnectionTest.java:802). `PublishStreamRequestBytesWireCompatTest` compares the CN's hand-rolled request types against the pinned upstream only.

**The BN's END_ALL policy, and what actually triggers it.** `MISSING_VERIFICATION_DATA`, `UNKNOWN_ERROR`, `UNRECOGNIZED_PROOF_TYPE`, `UNSUPPORTED_HAPI_VERSION`, `UNSUPPORTED_ITEM_TYPE` map to `FailureActionResult(resend=false, Code.ERROR, END_ALL)` (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:547-553), applied to PUBLISHER-sourced failures in the `(lastPersisted, nextUnstreamed)` window (:478-490). The CN treats ERROR as non-transient (15 s basic cool-down). Covered by parameterised unit tests only; no e2e references END_ALL, `Code.ERROR` or `UNSUPPORTED_HAPI_VERSION`. No health signal is raised.

Corrections on reachability:

- `UNSUPPORTED_HAPI_VERSION` and `UNRECOGNIZED_PROOF_TYPE` are never raised by production code (enum, mapping and switch only).
- An unrecognised proof type is skipped by `BlockVerifier.createVerifiers` (BN:block-node/block-verification/.../verifier/BlockVerifier.java:99-130); if none is recognised the result is `MISSING_MANDATORY_ITEM` -> resend scheduled, no stream ended (a different loop: resend, no ack).
- Unknown item fields >= 20 are hashed by category (`field % 20`; 3-15 hashed into a subtree, 0 and 19 ignored) by `BlockHasher.processFutureItem` (BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/hasher/BlockHasher.java:316-386). `UNSUPPORTED_ITEM_TYPE` arises only for fields < 20, categories 1, 2, 16-18, `REDACTED_ITEM`, `FILTERED_SINGLE_ITEM`.
- The realistic END_ALL trigger is `MISSING_VERIFICATION_DATA` (no TSS data, TSSVerifier.java:74; no RSA keys, RSAProofVerifier.java:122) and `UNKNOWN_ERROR`: operational skew at a cutover rather than HAPI-version skew (see x-lifecycle-upgrade-11).

On the CN side, an unknown EndOfStream code falls to the default branch (15 s cool-down per occurrence, extended only via the rate limit); an unknown response oneof is logged and counted. `AcknowledgeOnly` is implemented by the BN at HEAD (PublisherHandler.java:433-435), so the "old BN does not implement it" scenario applies only to BN releases that predate it (which release introduced it was not determined).

**Failure scenario.** (a) A BN is rolled while CNs stream under load; nothing asserts no gap and a bounded ack stall. (b) A BN lacking verification data at a cutover ends every stream with ERROR on each attempt; every connected CN loops at 15 s; the pod is Ready. (c) A CN release uses a reserved/specific-handling field number before BNs are upgraded: same loop.

**Recommendation.** Schedule a skew matrix (BN release N against CN N-1, N, N+1; and the reverse) and gate releases on it; run workflow 906 on real runners. Add a rolling-upgrade test: helm-upgrade each BN in turn while CNs stream under load, asserting no gap and bounded ack stall. Add a forward-compatibility contract test feeding the CN client responses generated from the next BN proto version. Add an e2e for END_ALL that checks the BN reports not-ready so CNs and operators route around it. Remove or implement the two dead failure types.

**How to test.** Solo fan-out-3cn-2bn: upgrade CNs to a build that emits an item in a "specific handling" category the BN build does not know; assert BN health reflects the incompatibility, CN alerts fire, and after upgrading the BNs streaming resumes and the gap is backfilled without manual steps. Rolling BN upgrade v(N-1)->vN across 3 BNs under sustained load with 4 CNs in `writerMode=GRPC`; assert no CN leaves ACTIVE and BN chains are identical afterwards.

Tracking: CN#28298, CN#26498, CN#25763, BN#3436, BN#1840, CN#24383/#24384. Nothing tracks a skew matrix or a rolling BN upgrade under traffic.

---

### Low severity, verified

#### gap-x-ops-readiness-signals-4 — CN alert recommendations and the legacy dashboard use metric names that no longer exist

*Repo: CN. Severity: low (reported medium). Status: confirmed.*

**What the code does.** Connection metrics are registered per connection type through `groupName(connectionType, group)` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/metrics/BlockStreamMetrics.java:1149-1152), giving `blockStream_streamingConn_*`, `blockStream_streamingConnRecv_*`, `blockStream_streamingConnSend_*` and observing/service variants (:423-457, 696-767, 970-990). The latency metric is `requestLatency`; `requestSendLatency` does not exist. Still un-prefixed and valid: `conn_activeConnIp`, `conn_endOfStreamLimitExceeded`, `conn_highLatencyEvents`, the `conn_*Latency` averages (:464-520), and all buffer metrics.

**Drift.** The metric reference tables in CN:hedera-node/docs/design/app/blocks/BlockNodeStreamingMetrics.md use the new names (:97-119, 145-197). The Alerting Recommendations in the same file do not: `conn_createFailure`, `conn_onError` (:223-225), `connSend_failure`, `connSend_endStream_*` (:234-239), `connRecv_endStream_*` including all three H-severity rows for bad block proof, persistence failed and error (:245-251), and `connSend_requestSendLatency` (:259; now `<type>ConnSend_requestLatency`, in microseconds, not the milliseconds the row states). Twelve rows are broken. `block-stream.json` queries the same old names; only `block-stream-v80.json` matches the code. The `recordHashes_*` gauges (:230-240) are not in the doc.

**Failure scenario.** An operator builds alerts from the table. On 0.80+ a BN returns PERSISTENCE_FAILED on every block; `blockStream_streamingConnRecv_endStream_persistenceFailed_total` climbs; the alert on the old name evaluates to no data and stays silent.

**Impact.** Doc/dashboard drift with no protocol effect. The highest-value alerts (buffer saturation, backPressureState, activeConnIp, ack latency) are unaffected.

**Recommendation.** Regenerate the alert table from the registered names and ship it as a rules file. Label `block-stream.json` as pre-0.80 or delete it.

**How to test.** CI check: parse every `expr` in dashboards and rule files, extract `blockStream_*` names and fail if a name is not produced by `BlockStreamMetrics` (a unit test can enumerate the registry after construction).

Tracking: loosely CN#26787, CN#24384. The stale names came in with CN#28028 / #28252 and were not fully cleaned by #28396.

---

#### gap-x-ops-readiness-signals-7 — BN fleet view ranks nodes by maximum stored block; a node with holes looks caught up

*Repo: BN. Severity: low (reported medium). Status: confirmed.*

**What the code does.** `app_historical_oldest_block` / `app_historical_newest_block` are gauges over `availableBlockSet().min()` / `.max()`, the union of all providers' ranges (BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:119-123, 180-186). The heartbeat logs the same min/max plus next-expected values (BN:block-node/server-status/src/main/java/org/hiero/block/node/server/status/ServerStatusServicePlugin.java:353-370). The "Fleet Health" table's "Behind leader" column is fleet max minus per-instance newest (BN:charts/block-node-server/dashboards/block-node/full-history-metrics.json:374-506); "Blocks Retained" is newest minus oldest (Hiero-Block-Node-Plugins/app-core.json:460-466). The runbook uses the heartbeat's `newestBlock` advancing as the ingest-health signal (BN:docs/block-node/troubleshooting.md:55-69, 113, 133-139, 173, 441). The only gap-related metrics are the counters `backfill_gaps_detected` / `backfill_gaps_submitted` (BackfillPlugin.java:62-64), which do not show whether a gap is still open.

**Failure scenario.** BN X misses block N, backfill cannot fetch a verifiable copy, the live stream continues from N+1. Fleet Health shows X level with the leader and with a full retained range. A mirror node subscribing from N-1 stalls at the hole. The operator following the runbook concludes ingest is healthy. (That a hole can persist while the tip rises is the subject of other findings and was not re-verified here; the runbook's own "Gaps in block height" symptom at :353 shows holes are an expected state.)

**Impact.** Delayed detection of a hole. Holes are discoverable through the `serverStatus` detail RPC (ranges), not from metrics or the fleet table.

**Recommendation.** Export `app_contiguous_newest_block` (highest block with no gap above `earliestManagedBlock`), a gap count and the lowest missing block. Base "blocks behind the leader" and the runbook's stall check on the contiguous tip; add both to the heartbeat.

**How to test.** Drop one block from a BN's live stream with backfill sources unable to serve it; assert the fleet table shows the node as behind and an alert fires within 60 s.

---

#### cn-streaming-connection-4 (with x-liveness-5, x-safety-10, bn-publisher-handler-12) and spec-conformance-10 — TOO_FAR_BEHIND EndStream numbers are rejected or ignored by the BN; "no block" sentinels are undefined

*Repo: both. Severity: low (both reported medium). Status: partially-confirmed.*

**What the code does.**

- The proto's block-number fields are uint64 with no "none" value (BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto:108, 142, 153, 385, 419). `EndStream.latest_block_number` "is the last _acknowledged_ block, not the last block produced" (:144-146), so the CN matches the proto.
- CN `sendEndStream` sets `earliest` from `getEarliestAvailableBlockNumber()` and `latest` from `getHighestAckedBlockNumber()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodePublisherConnection.java:475-482). Both getters map the `Long.MIN_VALUE` initialiser to -1 (BlockBufferService.java:696-707). The wire value for "none" is therefore -1, not `Long.MIN_VALUE` as spec-conformance-10 originally said.
- BN: for any non-ERROR code `isEndStreamRequestValid` requires `earliest >= 0 && latest >= earliest` (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:703-720). Otherwise it logs "received an invalid EndStream request" at INFO and returns `ShutdownResult` (:628-643, `@todo(2536)`), so `handleEndStreamBehind` is not reached. When valid, `notifyTooFarBehind` is called only if `latest > publisherManager.getLatestBlockNumber()` (= lastPersisted; :936-942). `notifyTooFarBehind` (LiveStreamPublisherManager.java:381-387) is the only production caller of `sendNewestBlockKnownToNetwork`.
- In the other direction the BN writes its internal -1 into `EndOfStream.block_number` and `BehindPublisher.block_number` (PublisherHandler.java:761-766, 883-885). The CN's guards test `Long.MAX_VALUE` (dead code; BlockNodeStreamingConnection.java:238, :472) and work only because -1 + 1 == 0.

**When the message is invalid.** `latest < earliest` is the normal state when no BN is acking that CN: the prune loop removes acked blocks first, then unacked ones when back pressure is off (BlockBufferService.java:900-992), leaving only blocks above the watermark. After a CN restart the watermark is -1 (only blocks above it are persisted, :871-879). With `ackedBlocksToRetain=0` (default 10; `@Min(0)` allows 0) `earliest = acked+1 > latest`. In the single-BN case the message is always invalid when TOO_FAR_BEHIND fires. When valid, the hint is suppressed if the lagging BN is the only one acking that CN (latest equals its own watermark).

**Why the impact is limited.**

1. The CN's status pre-check refuses to connect when `wantedBlock < earliestAvailableBlock` and applies a cool-down (BlockNodeConnectionManager.java:1386-1396), so no stream opens and no EndStream is sent. TOO_FAR_BEHIND is sent only from mid-stream paths: ResendBlock for a pruned block (BlockNodeStreamingConnection.java:426-428), BehindPublisher (:487-489), the worker loop (:1198-1205), or when the pre-check is bypassed. The "repeats indefinitely on reconnect" scenario is mostly unreachable.
2. The hint's only consumer is `BackfillPlugin.handleNewestBlockKnownToNetwork` (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:686-706), which returns immediately when `blockNodeSourcesPath` is empty (the default).
3. With sources configured, the periodic greedy scan (`scanInterval=60000` ms) finds the peer tip anyway (:392-406, :517).
4. With several BNs acking the same CN, the watermark is ahead of the lagging BN and `ackedBlocksToRetain=10` keeps the message valid.
5. For RESET and TIMEOUT the invalid and valid paths both end in a plain shutdown; the only difference is the log line.

**Net effect.** A dead or lossy fast-path hint, up to ~60 s extra catch-up latency, misleading "invalid EndStream" INFO lines, and a semantics mismatch: the BN uses "last acked" as "newest block known to network", so even an accepted hint understates the network tip. No block loss, no stall.

**Recommendation.** Define sentinels in the proto (or use optional/wrapper fields) and implement them identically on both sides. CN: never send -1 or `latest < earliest`; add a separate newest-block field if `latest` must keep "last acked" semantics. BN: act on TOO_FAR_BEHIND even when the numbers are inconsistent (treat malformed range fields as unknown), and log the inconsistency. Replace the dead `Long.MAX_VALUE` guards.

**How to test.** Fresh CN (no acks) against an empty BN and against a far-behind BN; assert each EndStream is accepted and each EndOfStream/BehindPublisher number is interpreted as intended. E2E: single BN, FILE_AND_GRPC, BN stopped for more than 150 blocks, restarted with a backfill peer; assert backfill begins after the first TOO_FAR_BEHIND.

Tracking: none directly; related BN#3839, BN#3994, BN#4056.

---

#### cn-tests-5 (with bn-tests-7) — BN publisher flow control and penalty pauses are never triggered against a real CN

*Repo: both. Severity: low (reported medium). Status: partially-confirmed.*

**Mechanics.** BN defaults: `perHandlerMessageBudget=100`, `totalMessageBudgetPerInterval=1000`, `flowControlRefreshIntervalNanos=10_000_000`, `consecutiveFullBudgetIntervalsForPenalty=15`, `penaltyDurationSeconds=30`, `penaltyResetIntervalSeconds=3600` (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherConfig.java:53-58). `onNext` parks the delivery thread while `messageBudget <= 0` (PublisherHandler.java:233-241). `refreshFlowControl` applies penalty = 30 s x penaltyCount after 15 consecutive exhausted refreshes; one non-exhausted interval resets the streak (LiveStreamPublisherManager.java:1454-1482); aggregate pauses do not count toward penalties (:1427-1429). The CN worker replays buffered blocks back to back with no pacing (BlockNodeStreamingConnection.java:646-657, 795-803, 911-956).

**Coverage.** BN: `PublisherHandlerFlowControlTest` and `LiveStreamPublisherManagerFlowControlTest` with synthetic budgets; nothing drives a real socket. The CN simulator never throttles reads. No reference to flow control or penalties in CN test-clients or BN tools-and-tests/suites. The aggregate limit zeroing every handler's budget when the sum is exceeded has one unit test and no system test.

**Why the reported failure loop is not reachable at defaults.** A penalty needs >= 1,500 requests delivered at >= 10,000 req/s sustained for 150 ms on one stream. The CN backlog is bounded at about 150 blocks (`maxBlocks=150`), roughly 300 requests for small blocks: about 3 exhausted intervals, not 15. Reaching 1,500 requests from 150 blocks would need ~10 requests per block, i.e. blocks near 20 MiB, ~3 GB in 150 ms. Each CN send is also a serial executor submit plus `future.get` with ZSTD. Realistic exposure is 10 ms per-handler micro-pauses during a burst, and a one-interval aggregate pause if 10 or more publishers burst at once.

**What remains.** CN behaviour when a BN stops reading a stream is unmeasured, including whether it surfaces as send timeouts at all (depends on HTTP/2 window behaviour, not traced). BN flow-control state is not signalled to the publisher. The safety margin between CN buffer size and BN penalty threshold is implicit: an operator raising `maxBlocks` well above default (roughly 750+ small blocks) or lowering BN budgets removes it, and no test couples the two sets of defaults.

**Recommendation.** Real-BN test: build a backlog, let the CN drain it at loopback speed, assert `flowControlPenaltiesApplied` does not increment and no TIMEOUT close occurs. Document the coupling between `maxBlocks` and the BN budgets or add client-side pacing. Consider exposing flow-control state in a response or status field.

**How to test.** 1 CN x 1 real BN on loopback, `blockPeriod=250ms`, `maxBlocks=1000`, stop BN for 4 minutes, restart; record BN penalty counters and CN operation-timeout counters during catch-up. Repeat with 30 simulated publishers to hit the aggregate budget.

Tracking: BN#1840, CN#25008, CN#21649.

---

#### cn-connection-manager-8 — block-nodes.json reload is fragile

*Repo: CN. Severity: low (reported medium). Status: partially-confirmed.*

1. **Delete or empty file tears down all streams.** `ENTRY_DELETE` publishes `List.of()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeConfigService.java:337-342), as does a file with zero nodes (:194-203; the comment calls this a valid configuration that disables all block nodes). The manager then calls `onTerminate(CONFIG_UPDATE)` on every node (BlockNodeConnectionManager.java:760-771); streams close at a block boundary. This is intentional and documented. Narrowing: the manager polls `latestConfiguration()` once per 200 ms tick (:571), so a typical editor delete-and-recreate is invisible; teardown needs a tick to land between the events or a real absence. A partial or empty write is a parse failure that keeps the previous config (:189-192). The real defect: when the file reappears with identical content, the still-terminated nodes compare equal, nothing clears `isTerminated` (BlockNode.java:262-268, 327-330), and recovery depends on `pruneNodes` (BlockNodeConnectionManager.java:1609-1617) followed by re-adding a few ticks later.
2. **Inconsistent validation.** One entry that fails `BlockNodeConfiguration.from` is skipped and the rest applied (:220-223, documented as intended); a duplicate host:port rejects the whole file (:231-243). A typo in the active node's entry removes it and forces a switch.
3. **Symlink-swapped mounts.** A `WatchService` on the directory (:129-133) handles only events whose context equals `block-nodes.json` (:334); no periodic poll or content hash. A Kubernetes ConfigMap/Secret directory mount updates via the `..data` symlink and would produce no matching event. Reasoned from standard kubelet behaviour, not run; whether any production deployment delivers the file that way is unverified.
4. **Doc drift.** CN:hedera-node/docs/design/app/blocks/block-nodes-json.md "Live reload behavior" says an unparsable file stops connections (the code keeps the previous config) and that a reload "shuts down any existing connections and restarts" (the manager diffs per node). Its statement for a missing/deleted file matches the code.

**Impact.** Transient teardown/reconnect on operator action; possibly a config update that never loads.

**Recommendation.** Validate the whole file and apply all-or-nothing, with an alert metric on rejection. Do not act on DELETE until the file has been absent for a grace period. Add a periodic content-hash poll. Clear the terminated flag when an endpoint is re-added. Fix the doc.

**How to test.** Reload matrix against a running CN: in-place write, two-chunk write, delete then create, atomic rename, `..data` symlink swap, one invalid entry, a duplicate, empty object; assert connection behaviour and that the final live set matches the file.

Related: gap-x-ops-readiness-signals-9 (watcher death is terminal).

---

#### cn-block-buffer-9 — Back-pressure state gauge reads "action stage" while the handle thread is still blocked in the recovery band

*Repo: CN. Severity: low (reported medium). Status: partially-confirmed.*

**What the code does.** `blockStream_buffer_backPressureState` is one gauge: 0 disabled, 1 action stage, 2 recovering, 3 active (BlockStreamMetrics.java:91-94, 385-408). On the tick that goes saturated -> not saturated but above `recoveryThreshold` (default 85), `disableBackPressureIfRecovered` sets `awaitingRecovery` and the gauge becomes 2 (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockBufferService.java:1255-1268, 1304-1306). On every later tick in the 85-100% band, control enters the "Action Stage -> Action Stage" branch and calls `recordBackPressureActionStage()` (:1223-1238) with no check of `awaitingRecovery` or the future. The trailing block (:1285-1287) records nothing. The handle thread stays parked in `ensureNewBlocksPermitted` (:732). RECOVERING is visible for one worker tick (1 s).

**Corrections.** With default thresholds (`actionStageThreshold=50`, `recoveryThreshold=85`) the gauge cannot read 0 while blocked. The whole path needs BLOCKS + GRPC. The documented H alert is `backPressureState != 0` (BlockNodeStreamingMetrics.md:217), which still fires; `buffer_saturation` reads above 85 with an H alert at 30.

**Failure scenario.** BLOCKS+GRPC; a BN acks enough to bring unacked from 150 to 140, then stalls. The node stays blocked (it cannot produce blocks to return to 100%) while the gauge shows 1. An operator triaging by state label underestimates severity. The blocked duration is logged only after release (:733-734).

**Recommendation.** Derive the gauge from the gate (future present and not done, plus `awaitingRecovery`). Add a "handle thread currently blocked" gauge and a blocked-milliseconds counter.

**How to test.** Unit test: drive saturation 100% -> 90% and hold for several ticks; assert the exported state stays active/recovering until release.

---

#### cn-transport-5 — Keepalive-looking knobs in block-nodes.json are inert on the PBJ client path

*Repo: CN. Severity: low (reported medium). Status: partially-confirmed.*

Verified against PBJ 0.14.0 and Helidon webclient-http2 4.3.4 sources (the only ones available locally). CN HEAD pins PBJ 0.16.2 and Helidon 4.5.4; **re-check against those**.

**What the code does.** `BlockNodeClientFactory` builds a `WebClient` with both `Http2ClientProtocolConfig` and `GrpcClientProtocolConfig`, then returns `new PbjGrpcClient(webClient, pbjConfig)` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeClientFactory.java:94-105). `PbjGrpcClient` uses only `webClient.client(Http2Client.PROTOCOL)`, opens its own socket and wraps it in an `Http2ClientConnection`; it has no reference to the Helidon gRPC protocol config and hardcodes `priorKnowledge() = true`.

- **Inert:** all of `clientGrpcConfig` (`heartbeat_period`, `poll_wait_time`, `abort_poll_time_expired`, `init_buffer_size`, `name`); from `clientHttpConfig`: `ping`, `ping_timeout` (read only by Helidon's connection cache, which PBJ bypasses) and `prior_knowledge`.
- **Effective:** `flow_control_block_timeout`, `initial_window_size`, `max_frame_size`, `max_header_list_size`.
- **Actual liveness probe:** a fire-and-forget HTTP/2 PING sent only when no inbound frame has arrived for `blockNode.grpcOverallTimeout` (30 s); nothing waits for the ACK.

The proto documents `heartbeat_period` as the heartbeat for long-running streaming calls (CN:hapi/hapi/src/main/proto/network/block_node_connections.proto:206-259).

**Failure scenario.** An operator with half-open connections through a load balancer sets `clientGrpcConfig.heartbeatPeriod=PT10S` and `clientHttpConfig.ping=true`. The file parses; nothing changes on the wire.

**Impact.** Doc/spec drift on optional, default-unset knobs. The substantive risk (no keepalive with ACK timeout, no idle deadline on the publish stream) is the transport finding referenced under cn-tests-1.

**Recommendation.** Implement the keepalive in the PBJ client and wire these fields to it, or delete the inert fields from proto and docs and reject them at load. Expose TCP_NODELAY and socket keepalive options.

**How to test.** Set `heartbeatPeriod=PT1S` and `ping=true`, capture with tcpdump, count PING frames per minute on idle and busy streams.

---

#### cn-transport-7 — Single-fingerprint certificate pinning has no overlap window for rotation

*Repo: CN. Severity: low (reported medium). Status: partially-confirmed.*

**What the code does.** `PinnedCertificateTrustManager` holds one `expectedFingerprint`; `checkServerTrusted` compares SHA-384 of the leaf's full DER encoding (not SPKI) and then calls `checkValidity()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/config/PinnedCertificateTrustManager.java:37, 55-69, 81-83). The schema has a single `certificate_sha384` per endpoint (CN:hapi/hapi/src/main/proto/network/block_node_connections.proto:172). `resolveSharedEndpointTls` rejects two different TLS configs on a shared endpoint (BlockNodeConfiguration.java:133-158), so streaming/service TLS cannot carry old and new fingerprints. No days-to-expiry metric or WARN exists.

**Failure scenario.** A BN serving a dozen CNs run by other organisations rotates or lets expire a pinned certificate. Each CN fails new handshakes to that BN until its operator updates block-nodes.json. The trust check runs only at handshake, so established streams continue until their next reconnect; the outage is not strictly simultaneous.

**Impact.** Loss of one BN per affected CN with normal failover; serious only where the pinned BN is a CN's only usable one. Pinning is opt-in: `{enabled:true}` without a fingerprint verifies against the platform trust store with hostname verification (BlockNodeTlsConfiguration.java:94-96), and TLS is off unless declared. Fingerprint updates are hot-reloaded and need no restart.

**Recommendation.** Accept a list of fingerprints per endpoint. Prefer SPKI pinning so a same-key renewal needs no CN change. Emit a metric and WARN for days-to-expiry of the certificate seen at the last handshake.

**How to test.** Rotate the simulator's certificate while streaming with staggered block-nodes.json updates; measure per-CN outage. Run with a pinned certificate that expires mid-test.

---

#### cn-tests-7 — Multi-publisher behaviour tested with at most 4 lock-stepped CNs; no lagging real publisher, no mainnet-scale fan-in

*Repo: both. Severity: low (reported medium). Status: partially-confirmed.*

**What exists.** CN repo: largest topology 4 CN x 4 real BN on one host, happy path (BlockNodeSuite.java:68-117); `NodeDeathReconnectBlockNodeSuite` runs 4 CNs on one real BN and asserts only node 0's log (:35-83). The simulator EndOfStream walk raises `maxEndOfStreamsAllowed` to 50 (BlockNodeSimSuite.java:293); `TOO_MANY_END_STREAM_RESPONSES` at default limits is unit-tested only. BN repo: `testMultiPublisherDuplicateBlock` starts a second simulator publisher at block 0 after the BN has persisted 8+ blocks and asserts DUPLICATE_BLOCK (PositiveMultiplePublishersTests.java:678-701), plus two-publisher skip/ack cases; the faster/slower publisher test is `@Disabled` (:508).

**Mechanics.** A header at or below lastPersisted gets `SKIP_AND_ACK` inside `duplicateBlockSkipWindow=5`, else `EndOfStream(DUPLICATE_BLOCK)` (LiveStreamPublisherManager.java:1112-1122; PublisherHandler.java:889-899). The CN counts every EndOfStream before the code switch; the trip is on the **6th** in 30 s (`size > maxAllowed`, BlockNodeStats.java:104), giving an extended 30 s cool-down.

**Why the hypothesised lockout is speculative.** On reconnect the CN starts at the BN's `nextExpectedBlock` from serverStatus (BlockNodeConnectionManager.java:406-436). Mid-stream, the BN sends each ack to all handlers (LiveStreamPublisherManager.java:628-631) and the CN jumps ahead to ack+1 (BlockNodeStreamingConnection.java:302-319). No concrete path to 6 DUPLICATE_BLOCKs in 30 s was shown. BN#2618 does record a `TOO_MANY_END_STREAM_RESPONSES` cool-down on perf-net.

**Gap.** No real-CN lagging-publisher convergence assertion; no end-to-end exercise of the EndOfStream limit at defaults; nothing near 30+ publishers on one BN (SKIP fan-out, aggregate budget of 1000 messages per interval).

**Recommendation and test.** Real-BN test with one CN artificially delayed, asserting convergence without tripping the limit. Scale test: 35 publishers on one real BN with 0-400 ms per-publisher latency and one publisher 20 blocks behind; assert no publisher enters extended cool-down and BN ack latency stays bounded.

Tracking: BN#1663 (+#1664/#1665/#1943), CN#21649, BN#3600, BN#2618.

---

#### cn-tests-11 — Performance and longevity runs never fail a BN under load

*Repo: CN. Severity: low (reported medium). Status: partially-confirmed.*

**What the workflows do.** 831/832/833/835/875 deploy 3 real BNs. Only 833 has chaos (`enable-chaos` default true): a one-shot static netem applied via `kubectl debug` (delays as in cn-tests-1, inside 10 gbit HTB classes; CN:.github/workflows/833-call-single-day-longevity-test.yaml:110-112, 738-786). The only BN kill is the setup-time "Temp down BlockNodes" before load starts. 833 does have a CN-side failure phase: "Start Reconnect" stops and restarts `network-node1-0` three times under load (:1248-1261), exercising CN restart and BN reselection, not BN fail-over. No step asserts BN-side completeness: BN post-processing is `getBlockNodeErrors.sh` (log grep, no assertion); `getLastBlock.sh` is unreferenced; the multi-day monitor says BN health does not change run state (204-disp-mdlt-monitor.yaml:210-223). `blockNodeClean.sh` deletes live-tier `*.blk*` files older than 59 minutes hourly on every BN pod during 831/832/875 and once per MDLT monitor invocation; the workflow comment says those files "are already archived" (not verified in BN code that removing live-tier files under a running BN is harmless).

**Failure scenario.** A leak in the CN reconnect path or buffer-saturation oscillation after a BN restart appears only when BNs fail during a long run. Current runs keep one connection per CN alive for the whole test.

**Recommendation.** Add a chaos schedule to the longevity run: kill or partition one BN every N minutes, rotate, occasionally two, vary latency, add 0.5-2% loss. At the end assert every BN holds the full chain; report max buffer saturation, fail-over time distribution and reconnect counts. Account for or stop the external live-tier pruning, which would confound a completeness check.

**How to test.** 24 h soak, 7 CN x 3 BN, `writerMode=GRPC`: random BN kill/partition every 10 minutes with 5-minute heal, RTT 150 ms +/- 50 ms, 1% loss; assert zero unexplained CN transitions out of ACTIVE and zero BN gaps.

Tracking: CN#21649, CN#25008, CN#27421, BN#3600, BN#4081, BN#3484.

---

#### cn-tests-12 — Fault tests override the timers that matter

*Repo: CN. Severity: low (reported medium). Status: partially-confirmed.*

**Overrides.** BlockNodeSimSuite (4 of 7 tests): `globalCoolDownSeconds=0`, basic/extended = 1 s; one test `highLatencyThreshold=1s` with 3 events; one `maxEndOfStreamsAllowed=50` (BlockNodeSimSuite.java:289-297, 539-548). BlockNodeTlsSuite: global/basic/extended = 1 s. BlockNodeSuite and BlockNodeSoftwareUpgradeSuite (real BNs): `blockNodeStatusTimeout=10s` (15 occurrences), and BlockNodeSuite `basicNodeCoolDownSeconds=1`. BlockNodeBackPressureSuite, NodeDeathReconnectBlockNodeSuite and WrbStreamingSuite keep default timers but shrink the buffer to 5-15 blocks. So "nearly every" was too strong, but no suite exercises the full production combination under faults (1 s status timeout against real BNs, 10 s global and 15/30 s node cool-downs, 30 s x 5 high-latency rule, 150-block buffer), and none adds WAN latency.

**Stale comment.** BlockNodeSuite.java:63-67 justifies the 10 s override by a single 1 s budget for the whole probe group. The code now gives each status task up to `connectionManagementTimeout` (3 s) for client creation plus a separate 1 s cap on the RPC, inside a 4.5 s batch timeout (BlockNodeConnectionManager.java:1419-1435), on a fresh `BlockNodeServiceConnection` per node per pass. A timeout yields a basic 15 s cool-down.

**Corrections.** The "about 150 s" slow-BN tolerance was wrong: latency is measured per block (BlockNodeStats.java:235-246), so five consecutive >30 s acks arrive roughly 40 s after a constant 30 s lag begins. The WAN risk (1 s status timeout too tight on intercontinental links) is already tracked as CN#27604.

**Recommendation.** Run the core fail-over scenarios once with pure defaults behind a WAN-emulating proxy (150-300 ms RTT, TLS) and assert time-to-recover bounds. Raise the default `blockNodeStatusTimeout` or reuse a warm service connection. Update the comment.

**How to test.** Defaults only, TLS on, 300 ms RTT and 1% loss to all BNs: kill the active BN; measure time to resume streaming and whether any healthy BN is cooled down for a status timeout.

---

#### bn-server-runtime-10 — No startupProbe; the health port is bound only after every plugin has started; `|| sleep 30d` hides JVM exit

*Repo: BN. Severity: low (reported medium). Status: partially-confirmed.*

**What the code does.** The chart defines only liveness and readiness (BN:charts/block-node-server/templates/statefulset.yaml:256-270); liveness is `initialDelaySeconds 10`, `periodSeconds 10`, `failureThreshold 3` (values.yaml:294-305), about 40 s. Every `plugin.init()` runs serially in the constructor (BlockNodeApp.java:249-252); `start()` starts facilities and plugins, sets RUNNING, and only then calls `serviceBuilder.startAll()`, which binds the web servers including health (BN:block-node/app/src/main/java/org/hiero/block/node/app/ServiceBuilderImpl.java:300-306). Startup does volume-dependent I/O: full `Files.walkFileTree` passes over the historic archive root (BlockFileHistoricPlugin.java:246, :265), zip min/max discovery, and a walk of all recent block files (BlockFileRecentPlugin.java:252). The production base-image entrypoint is `bash -c "${BN_WORKDIR}/app-${VERSION}/bin/app || sleep 30d"` (BN:block-node/app/docker/Dockerfile:95); the chart sets no `command:` on the main container.

**Failure scenarios.**

- Slow start: a pod whose plugins need more than ~40 s is killed in a loop. Latent, not demonstrated: nothing shows startup exceeds 40 s on realistic volumes, and the probe values are operator-tunable Helm values.
- JVM exit: a non-zero exit leaves the container in `sleep`. Kubernetes recycles it only via liveness failure plus termination grace; plain Docker's HEALTHCHECK marks it unhealthy and `restart: always` never fires because the container does not exit. BN#4020 (mainnet JVM SIGSEGV) is the kind of crash whose recovery this slows.
- Inference to confirm at runtime (not traced through the generated `bin/app` script): with bash as PID 1 not forwarding signals, a Kubernetes SIGTERM may never reach the JVM, so every pod stop would be a SIGKILL after the grace period with no graceful plugin shutdown. If true, this matters more than the crash-hiding behaviour, given the absence of fsync noted under x-safety-13.

**Recommendation.** Add a startupProbe with a generous `failureThreshold`. Bind the health port early and report STARTING as live-but-not-ready. Remove `|| sleep 30d` from the production image (keep it in a debug target) and `exec` the JVM.

**How to test.** Inject a 90 s delay into a plugin `start()` under the default chart and observe restarts. `kill -9` the JVM inside the base image under Docker and observe container state. Send SIGTERM to the pod and check whether plugin shutdown logs appear.

---

#### bn-tests-9 — No soak test in the BN repo; the CN repo's longevity runs do include real BNs

*Repo: both. Severity: low (reported medium). Status: partially-confirmed.*

**BN repo.** Simulator suites are capped at 60-120 s per test (PositiveMultiplePublishersTests.java:57). The longest scheduled real-CN run is `high-load`: 420 s of load, last event at 680 s (tests/high-load.yaml:40, 76, 83). wrb-distribution-steps1-12 runs ~78 minutes but is manual-dispatch only. The simulator's re-entrant `start()` makes it unsuitable for long multi-publisher runs.

**Correction.** "No longevity test" is false across both repos. CN CITR runs a daily single-day longevity test (1440-minute allocation) and a multi-day longevity test (default 7200 minutes, manual dispatch per build tag), each with `NUM_OF_BLOCK_NODES: 3` built from hiero-block-node, at CN defaults BLOCKS + FILE_AND_GRPC (CN:.github/workflows/833-call-single-day-longevity-test.yaml:108; 835-call-multi-day-longevity-test.yaml:103, 54-55). Not verified: that the solo-generated block-nodes.json makes every CN stream to the three BNs.

**Mechanisms that only show up over hours.** CN `streamResetPeriod=24h` with 30 m jitter (BlockNodeConnectionConfig.java:63-64); BN `penaltyResetIntervalSeconds=3600`; `idleConnectionTimeoutMinutes=120` (ServerConfig.java:47); growth of manager tracking sets (`blocksToResend`, `persistedAheadOfAck`, handler flow state on churn); file-recent to file-historic rollover under continuous ingest.

**Residual gap.** The long runs are single-cluster with no bandwidth shaping; BN pass/fail rests on log-error scraping and the CN buffer metric; no continuous protocol-invariant assertions (ack watermark advancing on every BN, gap-free ranges, bounded tracking structures, which are not exported as gauges); fault injection limited to SDLT's static netem (cn-tests-11); no variant shortens `streamResetPeriod`.

**Recommendation.** Add BN-side invariant checks, tracking-structure gauges and periodic BN/connection fault injection to the existing SDLT/MDLT runs rather than standing up a new environment. Run one variant with `streamResetPeriod=5m` on half the CNs.

**How to test.** 72 h on 7cn-3bn with basic-load, a random fault every 10 minutes from {BN restart, CN restart, 30 s partition, latency spike}; alert on any BN whose latest acknowledged block does not advance for 60 s.

---

#### bn-tests-12 — Ten publish-protocol tests are disabled and the test plan is stale

*Repo: BN. Severity: low (reported medium). Status: partially-confirmed.*

**Inventory (confirmed, exactly ten).**

- Three unit tests with reason "active-queue guard removed to allow backfill recovery — re-enable with @todo(#1841)": LiveStreamPublisherManagerTest.java:2231, :2334; PublisherManagerRegressionTest.java:251.
- Six suite tests in PositiveMultiplePublishersTests.java: :85, :299, :441 (behind/backfill, "needs to be rewritten"), :508 ("produces a false positive"), :746, :848 ("hangs after duplicate block").
- One API-suite test, `e2eDuplicateBlockPublisherObserversOnComplete` (BN:tools-and-tests/suites/src/main/java/org/hiero/block/suites/e2e/BlockNodeAPITests.java:766). Its comment says the server RSTs the connection before END_STREAM is flushed in `PublisherHandler.shutdown()`: an acknowledged, unfixed product race, not a test problem.

**Test plan.** BN:docs/test-plan/stream-publisher/stream-publisher-e2e-test-plan.md marks TC-HP-005 "Verify Block Node Behind" and TC-HP-006 "Verify Publisher EndStream" as implemented (:59-60) and describes behind as "an EndOfStream with the BEHIND code" followed by connection close (:327-331); the protocol now uses a separate BehindPublisher message on an open stream. TC-FV-001 and TC-E-001..005 are marked not implemented though some have API-suite equivalents. Last changed 2025-10-03. k6 has no publish scenario (BN:tools-and-tests/k6/src).

**Correction: the ack guard is present.** The three unit tests were disabled on 2026-03-27 (325b4a72, #2419) when the active-queue guard was removed. An equivalent clamp was added on 2026-05-05 (1a4ff3ba, #2699) and adjusted on 2026-09-03 (47b30d40, #3544): `correctForResendAndStreaming` holds the ack one below the minimum of `queueByBlockMap.firstKey()`, `activeResendBlocks.firstKey()` and `blocksToResend.first()` (LiveStreamPublisherManager.java:715-728, applied at :617). Its own comment notes it "cannot account for pre-existing gaps earlier than the last known persisted block". The resend half is pinned by enabled tests (LiveStreamPublisherManagerTest.java:2414, :2477, :2524, :1571; PublisherManagerRegressionTest.java:341). The `queueByBlockMap` half has no direct enabled assertion; the disabled tests would be that assertion, their `@Disabled` reason is now stale, and the one at :2231 looks re-enableable as written (not run). The `@todo(#1841)` at :590 sits above `checkForStalledHandlers`, not on the ack conditional.

**Impact.** A regression that removed only the `queueByBlockMap` term of the clamp would likely pass unit tests. No enabled E2E coverage of multi-publisher failover or the BehindPublisher / TOO_FAR_BEHIND flow (bn-tests-3). A reader of the plan believes both are covered.

**Recommendation.** Triage each disabled test: re-enable, rewrite or delete with a recorded reason. Restate the ack invariant precisely (ack(N) implies all blocks up to N are verified and persisted on this node, including under backfill) and pin it with enabled tests. Fix the EndStream-before-RST race. Regenerate the test plan from the actual suites.

Tracking: BN#1841, BN#1663/#1664/#1665/#1943, BN#1478, BN#3996/#3995, BN#3484.

---

#### gap-cn-wrb-precutover-stream-13 — WRB fault scenarios are untested

*Repo: both. Severity: low (reported medium). Status: partially-confirmed.*

**Correction: coverage is broader than one suite.** Beyond `WrbStreamingSuite` (one node, simulator, 20 blocks, `jumpstart.blockNum=1`, persistence off, field-presence assertions; CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/suites/blocknode/WrbStreamingSuite.java:37-141):

- The three-stage Solo cutover script streams WRBs from four CNs to a real BN in stage 2 (resources/0.79.1: liveWrite true, flag true, FILE_AND_GRPC), with an RSA bootstrap roster so the BN verifies WRB proofs; it checks vote-gated WRB streaming and BN catch-up, then freeze-upgrades into BLOCKS (solo-three-stage-block-stream-cutover.sh:889-890, 1790-1838, 2216-2230). Wired into CI at CN:.github/workflows/103-user-solo-tests-adhoc.yaml:408-503.
- `StreamValidationOp` validates the BN-side WRB stream in multi-node HAPI runs (`BlockNumberSequenceValidator`, `WrbRecordFileValidator`, `BlockContentsValidator`, `requireBlockNodeReceived`; StreamValidationOp.java:121-124, 345-368).
- `hapiTestPreCutover`, `hapiTestCutover` (with `TssCutoverTest`) and the pre-cutover profile run with the flag true (build.gradle.kts:257, 269, 323-330).
- Stage 1 (0.79.0 properties) emits no WRBs but has no BN by design; not a script defect.

**Remaining gaps.** No test withholds RSA signatures for a WRB (open-forever WRB). No test keeps the BN away past buffer pruning with WRBs and then recovers. No test covers a freeze where record and block-stream numbers differ (genesis-in-BOTH test networks have equal numbers). No test asserts on the BN that WRB N links to native block N+1; the script only checks `nextExpectedBlock` advances. The script waits for BN catch-up before the stage 3 restart (comment at :1424-1431), avoiding the known loss-on-restart behaviour instead of testing it.

**Recommendation.** Multi-node WRB tests against the real BN for: signature shortfall on one block; BN outage beyond 150 blocks and recovery; freeze with a WRB open; a network whose preview and record numbers differ; a cutover test asserting WRB N -> native N+1 hash linkage on the BN.

Tracking: CN#24383, CN#23185, CN#28298 (the cutover panel is flaky, weakening this coverage), CN#26498.

---

#### gap-x-multi-ack-observer-mode-8 — Multi-ack end-to-end coverage is narrow

*Repo: both. Severity: low (reported medium). Status: partially-confirmed.*

**What exists.** Two E2E tests. `multipleCnsWithMultiAck`: 3 CNs x 3 real BNs, priorities rotated so each BN is exactly one CN's primary, `minAcksRequiredPerBlock=3`. `mutliAckWithRollingBlockNodes`: 4 x 4, `minAcks=2`, BLOCKS+GRPC (CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/suites/blocknode/BlockNodeSuite.java:119-330). Both override `blockNodeStatusTimeout` (10 s vs 1 s), `basicNodeCoolDownSeconds` (1 vs 15), `maxObserverIdleSeconds` (10 vs 30); the second also `ackedBlocksToRetain` (125 vs 10). Oracles are node-0 comms-log lines. The under-quorum phase asserts "PendingAck: 10" and recovers within about a minute; back pressure engaging and releasing is not asserted. `BlockNodeBackPressureSuite` uses one BN per CN, so back pressure is exercised only without multi-ack. `allP0NodesStreamingHappyPath` (all priority 0) is shared-primary-like but with `minAcks=1`.

**Correction.** Unit coverage of observer logic is extensive: `BlockNodeObservingConnectionTest` (EndOfStream codes, old and non-updating acks, unaccepted responses, idle), ~25 observer tests in `BlockNodeConnectionManagerTest`, observer cool-down tests in `BlockNodeTest`; BN `PublisherHandlerAcknowledgeOnlyTest` and manager tests. The gap is integration only.

**Gaps.** No E2E multi-ack with a shared primary, a lagging or backfilled observed BN, quorum loss held through back pressure and recovery, alias endpoints, or fan-in beyond 4. AcknowledgeOnly appears nowhere in BN tools-and-tests (simulator or suites), and the CN's BN simulator does not model it.

**Impact.** Multi-ack is off by default (`minAcksRequiredPerBlock=1`), so observers are not created unless that changes; CN#28398 proposes a default of 3, at which point these paths run on mainnet for the first time.

**Recommendation.** Default-timer multi-ack scenarios: shared-primary topology (highest-yield single experiment); quorum loss through back pressure and recovery in BLOCKS+GRPC; observed BN lagging or wiped; observer EndOfStream storms; 30-publisher fan-in with a majority passive. Add AcknowledgeOnly publishers to the BN simulator and e2e suites; assert on what the BN stored.

---

#### gap-x-quiescence-idle-windows-10 — No test combines quiescence, or any long no-block window, with publish streaming

*Repo: both. Severity: low (reported medium). Status: partially-confirmed.*

**What exists.** The one CN quiescence suite, `QuiesceThenMixedOpsRestartTest`, is `@Disabled` (:44) and has no `@HapiBlockNode` setup. No file under the CN blocknode suites, the CN's BN simulator, BN tools-and-tests/suites or the BN simulator mentions quiescence. BN idle tests cover only the subscriber idle-session limit. `BlockStreamManagerImplTest` injects mocked `QuiescenceController` / `QuiescedHeartbeat`. Production code does couple the features (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/BlockStreamManagerImpl.java:157-172, 225).

**Corrections.** The observer idle rule is exercised (BlockNodeSuite overrides `maxObserverIdleSeconds=10`), but only under continuous block flow. The "BN idle reaper" and "synchronized reconnects every two hours" consequences belong to other findings and were not verified here.

**Impact.** `quiescence.enabled` defaults to false (QuiescenceConfig.java:17), so the interaction is unreachable unless an operator turns it on; exposure is mainly testnet, previewnet and private networks.

**Recommendation and test.** A block-node suite with `quiescence.enabled=true` against the real BN: quiesce, hold for longer than the BN idle timeout (configured down for the test), wake with one transaction, assert ack and subscriber delivery of that block within a bound. Variants: kill or black-hole the ACCEPT holder during the pause; `minAcksRequiredPerBlock > 1`. Soak: three CNs, two BNs, one transaction every 10 minutes for 6 hours; assert every block is acked within 10 s of its proof and no connection is closed for idleness.

---

#### gap-cn-iss-fatal-path-7 — ISS + block-node coverage is simulator-only; reused block numbers are untested on the BN

*Repo: both. Severity: low (reported medium). Status: partially-confirmed.*

**Correction: an ISS test with a BN exists.** `IssStagingUploadRoundTripTest` (tag ISS_GRPC, task `hapiTestIssGrpc`, CN:hedera-node/test-clients/build.gradle.kts:169) runs 4 subprocess nodes in BLOCKS + GRPC against a simulated BN, forces a self-ISS on one node, and asserts "Block stream fatal shutdown complete", buffer-sourced capture, "Staged ISS round" and "Triage block staging complete" (CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/suites/misc/IssStagingUploadRoundTripTest.java:69, 95-193). So the `Hedera.newPlatformStatus` ordering and GRPC-mode staging are covered end to end. `IssHandlingTest` itself has no BN. On the BN side: `testMultiPublisherBadBlockProof` and `testMultiPublisherDuplicateBlock` e2e, StallDetection unit tests for a silent ACCEPT winner (LiveStreamPublisherManagerTest.java:3568-3939), a header-only-then-sever e2e (BlockNodeApiRegressionTest.java:138-200).

**Residual gap (by keyword search, not exhaustive).**

1. The CN ISS test uses the simulator with acks withheld, has no FILE_AND_GRPC variant with a BN, and asserts nothing about the diverged node's publish stream closing or what the BN received from it.
2. No real-BN test combines a diverged CN with healthy CNs.
3. No BN test asserts the outcome when a publisher re-sends an already-persisted or lower block number with different content (fork/rollback), nor a bound on ack latency when a never-verifiable publisher repeatedly wins header races.

**Recommendation.** (1) Extend the ISS test to assert the publish stream closes and what the BN stored, in each writer mode; (2) a BN multi-publisher test with one never-proving publisher, asserting bounded ack latency; (3) a BN test where publishers restart from an earlier block with different content, asserting an explicit, documented outcome.

Tracking: BN#1663, BN#1478, BN#3436, CN#24506.

---

#### gap-x-ops-readiness-signals-5 — "Blocks Persisted/s" panels count failed notifications; there is no persistence-failure metric

*Repo: BN. Severity: low (reported medium). Status: partially-confirmed.*

**What the code does.** `sendBlockPersisted` increments `messaging_block_persisted_notifications` unconditionally; `succeeded` appears only in a DEBUG log (BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/BlockMessagingFacilityImpl.java:571-581). Same for `sendBlockVerification` (:552-565). The counter is also inflated when healthy: `sendBlockPersisted` is called by the recent, historic, cloud-archive and cloud-expanded providers, for every source including backfill. The panels "Blocks Persisted/s (per node)" (full-history-metrics.json:621) and the "persisted" series of "Block Pipeline Rate/s" (block-node-server.json:435; performance-metrics.json:545) plot `rate(blocknode_messaging_block_persisted_notifications_total)`. Files-recent has written / read / deleted / deleted_failed / latency metrics, no write-failure counter (BlockFileRecentPlugin.java:88-109); a failed write is a WARNING plus a `succeeded=false` notification. The publisher manager's PERSISTENCE_FAILED end-all logs nothing above DEBUG, and `endOfStreamsSent` has no code label (PublisherHandler.java:770, `@todo(1415)`).

**Correction.** The panel does not look healthy during an outage: each failure ends every handler, so the next failed notification needs a CN to reconnect, restream and re-verify. The rate collapses to a low non-zero value.

**Honest signals today.** `files_recent_blocks_written_total` going flat (on the same dashboard, :2234), the acknowledged gauge stalling, `publisher_block_endofstream_sent` rising, the WARNING logs. `blocknode_backfill_persistence_failures_total` covers backfill only. The `app_state_status` claim was not checked.

**Recommendation.** Add a result label (or separate failure counters) to the persisted and verification notification counters; add `persistence_failures_total` per provider; point the panels at the success series. Page on any persistence failure.

**How to test.** Remount the live volume read-only on a BN under load; assert the persisted-rate panel drops to zero and a failure series rises within one scrape.

---

#### gap-x-ops-readiness-signals-9 — CN metrics cannot distinguish "config or watcher gone" from "all block nodes unreachable"

*Repo: CN. Severity: low (reported medium). Status: partially-confirmed.*

**What the code does.** If the watcher thread is interrupted, the watch service is closed, or `WatchKey.reset()` returns false, `BlockNodeConfigService` logs one WARN and calls `shutdown()`, which nulls `latestConfigRef` and closes the `WatchService` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeConfigService.java:346-360, 149-169). `start()` is called only from `BlockNodeConnectionManager.start()` (:272); nothing restarts the watcher. `isConfigUpdated()` then sees null config with a non-null active config, logs INFO "All block node configurations removed" and terminates every node (BlockNodeConnectionManager.java:719-729). Streaming stops until the node restarts, although block-nodes.json is still on disk. No gauge exists for configured-node count, config version or watcher liveness. The three connection gauges are written only at the top of `updateConnectionIfNeeded()` (:551-560); the monitor loop catches `Exception`, not `Error` (:508-525), so a dead monitor thread would leave them stale.

**Corrections.** Detection is not silent in FILE_AND_GRPC: `recordBackPressureActionStage()` (state 1) is not gated on back pressure being enabled (BlockBufferService.java:1209-1214, 1232-1238), and the documented H rule is `backPressureState != 0`; `buffer_saturation` crosses the H threshold of 30 at roughly 45 unacked blocks. Only the `activeConnIp == 0` rule is rated L (BlockNodeStreamingMetrics.md:228). The trigger is rare and its reachability via a config-map remount is unproven: `reset()` returns false only when the watched directory becomes inaccessible.

**Impact.** Root-cause diagnosability, plus the more material fact that watcher death irreversibly discards a still-valid configuration with no self-heal.

**Recommendation.** Do not null the configuration when the watcher dies; restart the watcher (or fall back to polling) and keep the last good config. Export `blockNodesConfigured`, `configLastLoadedEpoch` and `watcherAlive`; update connection gauges on state change and export a monitor-loop heartbeat age; raise "zero active streaming connections while streaming is enabled" above L.

**How to test.** Remove and recreate the config directory under a running CN; assert streaming continues or resumes without a restart and that a metric distinguishes this from stopping all block nodes.

---

#### gap-x-ops-readiness-signals-10 — Several stall modes have a cheap derived signal that no panel or documented rule uses

*Repo: both. Severity: low (reported medium). Status: partially-confirmed.*

None of these expressions was executed. Neither repo ships alert rules at all (gap-x-ops-readiness-signals-1), so the accurate statement is that the dashboards and the recommended-alert doc omit these signals.

| Signal | Basis in code | Caveat |
|---|---|---|
| (a) BN aggregate flow-control latch: sustained `rate(publisher_flow_control_aggregate_pauses) ~ 100/s` | Incremented once per 10 ms refresh while the aggregate budget is exceeded; DEBUG log; early return without refresh (LiveStreamPublisherManager.java:1423-1441; `scheduleAtFixedRate` at :1341-1344). `clearMessageBudget()` sets budgets to 0 (PublisherHandler.java:286-288), so with >= 10 handlers the next refresh again sees >= 1000 consumed | Only on the stream-publisher plugin dashboard, as `sum(rate())` without `by (instance)` (stream-publisher.json:960); full-history plots only individual pauses (:1237) |
| (b) CN unacked prune: `buffer_oldestBlock > buffer_latestBlockAcked + 1` | `numBlocksPruned` merges acked and unacked prunes; a closed unacked prune is TRACE (BlockBufferService.java:969-994) | Heuristic, not exact: clears once the watermark passes the oldest block; can be true before the first ack; `oldestBlock` is -1 when the buffer is empty (:995). Only reachable with back pressure off |
| (c) Over-high watermark: `buffer_latestBlockAcked > buffer_latestBlockOpened` | Watermark is `Math.max` with no clamp, exported unclamped (:615, :639) | |
| (d) Buffer hole: `rate(buffer_numBlocksMissing_total) > 0` | `getBlockState` records a miss when the block is null and <= lastProduced (:445) | Has a panel; absent from the alert recommendations |
| (e) CN stream not progressing: `buffer_latestBlockOpened - connSend_streamingBlockNumber` growing while `activeStreamingConnectionCount == 1` | Gauges exist and are plotted raw (BlockNodeStreamingConnection.java:709; BlockNodeConnectionManager.java:551) | No difference expression shipped |

**Recommendation.** Until first-class gauges exist, ship these as rules and as stat panels with thresholds on the overview dashboards. Split `numBlocksPruned` into acked and unacked counters and log unacked prunes at WARN with the range (see also x-liveness-13 below).

**How to test.** For each expression, a staging injection that should make it true (11 simulator publishers at full rate; BN stopped for 6 minutes in FILE_AND_GRPC; simulator acking `Long.MAX_VALUE-1`) and an assertion that the rule fires and clears.

---

### Low severity, unverified

These were reported by an auditor and not independently checked. Locations are the auditor's. Each is stated as claimed; treat the specifics as leads.

**Spec and documentation drift**

- **cn-connection-manager-10** (CN) — *Design docs and Javadoc describe retry and failover behaviour the code does not implement.* `BlockNodeConnectionManager.md` (:38-39, :137-184) still defines `RetryState`, `BlockNodeConnectionTask` and "jittered delay (1s, 2s, 4s, ...)"; the code uses fixed 15 s / 30 s cool-downs. The class Javadoc lists "exponential backoff" (BlockNodeConnectionManager.java:46-56). The stall-check Javadoc says a stalled connection is closed; the method only logs (:857-863; independently confirmed under cn-tests-1). `BlockNode`'s comment on `localActiveStreamingConnectionCount` (:78-83) describes an overlap `isStreamingCandidate()` prevents. The proto says priority SHALL be strictly positive and the CN SHALL connect to all listed block nodes (CN:hapi/hapi/src/main/proto/network/block_node_connections.proto:44-56); the code accepts priority 0 and connects to one (BlockNodeConfiguration.java:104-106). Risk: capacity planning assumes jittered back-off and stall-triggered failover. Fix: rewrite the doc from the monitor-loop implementation; align Javadoc and proto comments.
- **cn-block-buffer-12** (CN) — *Buffer design doc and config Javadoc describe mechanisms that do not exist.* `BlockBufferService.md` refers to `blockStream.buffer.pruneInterval`, TTL-based pruning and saturation "derived from TTL and block period"; the knobs are `workerInterval`, `maxBlocks`, `maxBytes`, `maxInProgressBlocks`. It says persistence occurs only in BLOCKS mode and writes all blocks; the code persists in any mode with streaming enabled and writes only closed unacked blocks (BlockBufferService.java:843-886). `BlockBufferConfig` Javadoc (:19-20) says `workerInterval` governs "pruning and persisting"; the worker never persists. In `block_buffer.proto`, `is_proof_sent` is never set and `is_acknowledged` is always false given the write filter. Risk: an operator sizes the outage budget assuming a TTL and periodic persistence; the durability point is the last state save. Fix: rewrite doc and Javadoc; remove the dead proto fields.
- **bn-messaging-verify-persist-ack-14** (BN) — *Docs and code disagree on persistence and ordering.* (1) `BlockFileRecentPlugin` class Javadoc (:55-85) describes an "unverified" temp directory, move-on-verify, start-up cleanup and back-pressure as a `BlockItemHandler`; the class is a `BlockNotificationHandler` writing directly to the live path (consistent with bn-messaging-verify-persist-ack-11). (2) `VerificationOutbox` (:10-17) and `ActiveSessionsBuffer` (:40-43) document that a success send waits when messaging has no room; sends never wait. (3) The proto says the BN "SHALL send exactly one BlockAcknowledgement for each successful block" (:273-277) and the design doc requires strict contiguity; the implementation sends cumulative high-watermark acks plus extras on SKIP_AND_ACK and AcknowledgeOnly, and its comment (LiveStreamPublisherManager.java:724-727) admits the clamp cannot account for pre-existing gaps. Fix: rewrite to the intended contract and add contract tests (ack only after durable write; watermark never crosses a missing block).
- **bn-backfill-recovery-12** (BN) — *`backfill.startBlock`, not `earliestManagedBlock`, bounds the gap scan.* The docs for `BLOCK_NODE_EARLIEST_MANAGED_BLOCK` say older blocks "won't be fetched or stored" (BN:docs/block-node/configuration.md:25); the scan's lower bound is `max(0, backfill.startBlock)`, default 0 (BackfillPlugin.java:393; BackfillConfiguration.java:40). A node configured with only `earliestManagedBlock` backfills from genesis; on a recent-tier node at `blockRetentionThreshold` (96,000) each backfilled historical block is written then evicted in the same handler call (BlockFileRecentPlugin.java:327) yet stays in the add-only stored set. Fix: default the lower bound to `earliestManagedBlock`; reject `startBlock < earliestManagedBlock` without a durable historical store. Test: recent tier at threshold, `earliestManagedBlock=M`, default `startBlock`, one full-history peer; assert zero blocks below M are fetched.
- **spec-conformance-12** (BN) — *BN does not enforce several MUST/SHALL rules and adds undocumented behaviours.* (1) `BlockItemSet` structure is checked only for "first item is a header" (PublisherHandler.java:533-538). (2) `BlockEnd.block_number` mismatch is logged at INFO and the block closed anyway (:661-669). (3) EndOfStream is not sent in reply to a publisher EndStream although the proto says exactly once per call (:479-483). (4) "Exactly one BlockAcknowledgement per successful block" (:276-277) vs cumulative, broadcast, repeated acks. (5) `Code.TIMEOUT` is documented as an inter-item delay but produced only by block-count stall detection (LiveStreamPublisherManager.java:836-864). (6) Duplicates within `duplicateBlockSkipWindow` get SkipBlock + ack instead of the documented DUPLICATE_BLOCK (:1115-1122); SkipBlock is documented as naming an unverified block (:391-394). (7) An invalid EndStream is dropped (todo 2536). (8) BehindPublisher reports lastPersisted even when later blocks are in flight (:1208-1220), so a rewound publisher re-offers blocks that are each skipped. Risk: the spec cannot serve as the reference for a second implementation or a formal model. Fix: decide per item, enforce structural MUSTs with INVALID_REQUEST, document SKIP_AND_ACK, the stall rule and cumulative acks normatively. Test: a conformance suite with one negative test per MUST/SHALL.
- **spec-conformance-13** (CN) — *CN deviates from the documented publisher rules.* (1) Resume point: the doc says continue from the earliest unacknowledged block (BN:docs/design/communication-protocol/publish-block-stream.md:73-118); the CN starts at the BN's `next_expected_block` if the reading is under `wantedBlockExpirationMillis` (2000 ms) old, else at the latest produced block (BlockNode.java:560-575). (2) More than `maxBehindPublishersAllowed=3` BehindPublishers in 30 s closes with `EndStream(RESET)` where the spec expects TOO_FAR_BEHIND with a range (BlockNodeStreamingConnection.java:442-494). (3) EndStream is sent only on some close paths. (4) Fixed cool-downs with no jitter, so CNs ejected together return together (BlockNode.java:607-660). (5) Only serverStatus is consulted before connecting. Scenario: a BN restart ends all publisher streams; every CN re-probes and reconnects in the same second at the same `next_expected_block` (N-1 immediate SkipBlocks). Fix: jitter and real back-off per BN; align doc and code on the resume rule. Test: restart one BN serving 10+ CNs and record reconnect timestamps, SkipBlock counts and time to first ack.
- **x-lifecycle-upgrade-15** (both) — *Operator docs and failure taxonomy have drifted.* BN:docs/block-node/operations/version-compatibility.md says `blockStream.streamMode` defaults to BOTH; the config default is BLOCKS. The publisher maps `UNSUPPORTED_HAPI_VERSION` (LiveStreamPublisherManager.java:547-553) but nothing produces it and the header's version fields are compared with nothing (confirmed under bn-tests-11). zero-downtime-upgrade.md says no blocks are missed, which holds only with a secondary BN and configured backfill. Fix: generate documented defaults from the config records; implement or remove the version check; state the prerequisites at the top of the upgrade page.
- **gap-x-multi-ack-observer-mode-9** (both) — *Periodic AcknowledgeOnly is largely redundant; the observer close message is usually rejected as invalid.* The observer sends `AcknowledgeOnly(lastBlockNumberProduced)` every block period (BlockNodeObservingConnection.java:279-340); the BN broadcasts every new ack to all handlers regardless, so the request yields nothing when the BN is behind and a duplicate otherwise. The design doc says the BN "normally sends at least one Acknowledgement for each AcknowledgeOnly" (publish-block-stream.md:338-378); the code sends none when N is above its latest (PublisherHandler.java:484-521). On close, the observer's EndStream carries earliest = buffer earliest and latest = quorum watermark, which fails `latest >= earliest` whenever the quorum is short (same validation as cn-streaming-connection-4), producing an "invalid EndStream" INFO line per observer close. The immediate ack reads block number and root hash from two separate atomics, so the hash can be empty. Fix: send AcknowledgeOnly on connect and when the last closed block is unacked after a delay; have the BN answer with its tip; send valid or no range values; align the doc.
- **gap-bn-optional-plugins-ack-path-8** (both) — *`nextExpectedBlock` is not restored at start.* `ApplicationStateFacilityPlugin.nextExpectedBlock` is a volatile initialised to -1 and never persisted (:163-167). `initializeBlockNumbers` sets `nextUnstreamedBlockNumber` from stored blocks but does not call `publishExpectedBlock` (LiveStreamPublisherManager.java:904-932); the only callers are a successful CAS and `endAllHandlersAndClearTracking` (:676-677). After every restart `serverStatus.nextExpectedBlock` is -1 until a header for exactly nextUnstreamed is accepted. The CN treats -1 as in range (BlockNodeConnectionManager.java:1378-1397), so a BN that restarted far behind is not given the out-of-range cool-down from its status; it is discovered by connecting. The field also regresses on each cloud-failure notification. Fix: call `publishExpectedBlock(nextUnstreamedBlockNumber)` at the end of `initializeBlockNumbers`; never publish below lastPersisted+1. Test: restart a BN holding 0..N, call serverStatus before any publisher connects, assert `nextExpectedBlock == N+1`.

**Operability and observability**

- **cn-connection-manager-9 (with x-concurrency-6)** (CN) — *Shutdown does not close the publish stream deterministically.* `shutdown()` shuts down the buffer service (persist, clear, `isStarted=false`) before asking nodes to terminate, and streaming termination is only `closeAtBlockBoundary(SHUTDOWN)` (BlockNodeConnectionManager.java:214-240; BlockNode.java:282-294, 327-330). The worker closes at a boundary only when its block reference is null or after sending BlockEnd for a closed block (BlockNodeStreamingConnection.java:678-696, 911-940). After the buffer is shut down, `closeBlock()` returns early (BlockBufferService.java:417-425), so a block open at shutdown never closes; the worker keeps polling every 10 ms holding the socket with no EndStream, exiting only on an ack jump or when the transport ends. `shutdown()` does not wait for any close, join the monitor thread, or clear the nodes map. It is called from FREEZE_COMPLETE, CATASTROPHIC_FAILURE and normal shutdown; on the re-initialisation path (Hedera.java:1575, e.g. RECONNECT) the JVM continues with a new manager while the old connection, worker thread and BN-side mid-block handler remain. Fix: stop block production, give the active connection bounded time to finish and be acked, send EndStream and close explicitly, join the monitor, then persist and clear. Test: trigger freeze and catastrophic-failure shutdown mid-block; on the BN record whether EndStream arrives and how long the stream stays open.
- **x-liveness-13 (with cn-tests-15)** (CN) — *Dead and misleading liveness knobs.* `blockStream.buffer.actionGracePeriod` (20 s) has no production reader (independently confirmed under cn-tests-1), only the config record and three unit tests. `connectionStallThresholdMillis` feeds a check that only logs. In the default writer mode the removal of a closed, unacknowledged block is logged at TRACE (BlockBufferService.java:971). `maxBytes` defaults to 15g of items on the JVM heap, more than a heap may spare (the 150-block limit bounds it at 20 MB x 150 = 3 GB). `testProactiveBlockBufferAction` sets `blockNode.forcedSwitchRescheduleDelay=30s`, a key that exists nowhere (BlockNodeSimSuite.java:164-165). Scenario: during a BN outage in default mode an operator sees no CN warnings, assumes blocks are held, and finds the window was dropped from memory. Fix: remove or implement `actionGracePeriod`; make the stall check act or rename it; log unacked prunes at WARN with a counter and alert; size `maxBytes` relative to heap and validate at startup; delete the dead test property.
- **cn-block-production-12** (CN) — *No visibility into proof backlog; `BlockBufferService` silently discards writes when not started.* The only proof-completion metric is `block.numIndirectProofs`. Pending-proof count, oldest pending age, per-block signature latency and blocks dropped in the proof path are not exported. "Unhandled exception while signing block" (the block is lost), the freeze timeout and signing cancellations are WARN or lower (BlockStreamManagerImpl.java:368-370, 1146-1182; Hedera.java:1829-1866). `openBlock` / `addItem` / `closeBlock` return with no log or metric when the service is not started or the block is missing or closed (BlockBufferService.java:347-350, 384-396). Fix: gauges for pending-proof depth, oldest pending age, time-to-proof; counters for dropped blocks, freeze timeouts and discarded writes; raise the lost-block and freeze-timeout logs to ERROR.
- **cn-transport-12** (CN) — *Transport metrics have no per-block-node dimension, no bytes on wire, no ack age.* All connection metrics are node-wide; the only hint of which BN is active is `conn_activeConnIp` (an IPv4 packed into a long). `requestBytes` records uncompressed protobuf size (BlockNodePublisherConnection.java:605). `requestLatency` is a running average of time to enqueue. No oldest-unacked-age gauge, no time-blocked-on-flow-control, no per-BN close-reason or timeout counts, no TLS / certificate-expiry signal. Fix: a block-node label, a bytes-on-wire counter, an oldest-unacked-age gauge, a histogram for send latency, flow-control wait counters; log the negotiated grpc-encoding per connection. Test: degrade one of three BNs with netem and ask an operator to identify it from dashboards alone.
- **x-performance-7** (both) — *zstd is the configured default but nothing verifies it is negotiated.* `blockNode.grpcCompressionType` defaults to ZSTD and is passed to PBJ only as the encoding name (BlockNodeClientFactory.java:116). Neither repo registers a zstd compressor in application code. In PBJ 0.14.0 the client silently falls back to identity when the named compressor is not registered and the server rejects an unknown grpc-encoding; 0.16.x was not available to read. Compression is stateless per gRPC message, so small live batches compress worse than a stream-level context would. Fix: a startup assertion on both sides that the codec is registered; log negotiated encoding; export compressed bytes; consider a per-connection context or shared dictionary. Test: capture HTTP/2 headers and assert `grpc-encoding: zstd` with the compressed flag set; a BN lacking the codec must fail clearly.
- **cn-tests-14** (CN) — *The BN communication suite runs only in XTS and the matrix, not in merge-gating checks.* `hapiTestBlockNodeCommunication` (tag BLOCK_NODE) is referenced by the XTS HAPI workflow (CN:.github/workflows/827-call-execute-xts-hapi.yaml:68-73) and by 906 via 874; the MATS workflow (810) does not list it, and the default tag expression excludes BLOCK_NODE (build.gradle.kts:150). Most shared-network HAPI tasks do stream to one real BN at priority 0 under FILE_AND_GRPC, so the happy path runs on PRs; fail-over, back-pressure and multi-BN scenarios do not. Fix: run the simulator-based subset (`BlockNodeSimSuite`, no Docker) on every PR touching `hedera-app/.../blocks` or the block-node protobuf pin.
- **bn-publisher-handler-13** (BN) — *Publisher metrics cannot attribute problems to a publisher, a code or a stuck state.* All handler metrics are unlabelled (todo 1415; PublisherHandler.java:1261-1364). `publisher_block_endofstream_sent` and `publisher_block_endstream_received` have no code label. `publisher_receive_latency_ns` is a counter of summed nanoseconds. No metric for time parked in flow control, mid-block abandons, blocks or bytes buffered in `queueByBlockMap`, ack write latency, or the forwarder's current block age. `handleEndStream` calls `blockIsEnding` and `ShutdownResult` calls it again via `checkMidBlockAndShutdown`, giving a duplicate INFO line per mid-block EndStream (:761-772, 922-932). Overlaps gap-x-ops-readiness-signals-2 and -3 (both verified). Fix: bounded-cardinality publisher label, code labels, oldest in-flight block age, buffered blocks/bytes gauges, ack-write histogram; alert on "handlers > 0 and ack watermark not advancing for N block periods".
- **bn-backfill-recovery-14** (BN) — *Recovery state is not observable.* `pendingBackfillBlocks` is incremented per dispatched block and decremented only on a BACKFILL persisted or failed-verification notification (BackfillPlugin.java:767; BackfillRunner.java:334); blocks that time out in the awaiter are never decremented, so the gauge and RUNNING status drift upward. No metric for distance behind peers or CNs, age of the oldest unfilled live-tail block, or per-peer health and back-off. A missing sources file is INFO (:168); a failed scheduler creation leaves a TODO about marking the plugin unhealthy (:312). The download plugin has two counters and a TODO (CloudStorageDownloadPlugin.java:258). serverStatus exposes only first/last/nextExpected (ServerStatusServicePlugin.java:97). Scenario: a wedged BN looks like one busily backfilling; one with backfill unconfigured looks idle and healthy. Fix: gauges for blocks behind best peer, time since head advanced, per-peer failures; fix the pending counter on timeout; a degraded health state and a recovery-state field in serverStatus.
- **bn-server-runtime-12** (BN) — *LFH profile sets `-XX:+ZGenerational` without `-XX:+UseZGC`; heap dumps go to container `/tmp`.* The LFH override runs `-Xms192G -Xmx192G -XX:+ZGenerational` (BN:charts/block-node-server/values-overrides/lfh-values.yaml:13). `ZGenerational` modifies ZGC and does not select it; nothing else adds `-XX:+UseZGC`, so the collector is default G1 on a 192 GB heap. On the Temurin 25 runtime (Dockerfile:13) the flag is obsolete; whether JDK 25 warns or rejects it was not confirmed. Base and RFH profiles enable `HeapDumpOnOutOfMemoryError` with `HeapDumpPath=/tmp/dump.hprof`: a 10-96 GiB file on the container's writable layer. Scenario: long G1 pauses during which no acks are sent and flow-control refresh is late; on OOM the dump fills ephemeral storage and the kubelet evicts the pod. Fix: state the collector explicitly, drop the obsolete flag, start each profile's `JAVA_OPTS` on the shipped JDK in CI, point heap dumps at a sized volume, export GC pause metrics.
- **gap-x-quiescence-idle-windows-8** (BN) — *The BN cannot signal "no publishers".* `producer.publisherUnavailabilityTimeout` (300 s, PublisherConfig.java:47) schedules a one-shot `PUBLISHER_UNAVAILABILITY_TIMEOUT` notification when the handler map becomes empty (LiveStreamPublisherManager.java:264-276, 940-946, 1728-1755). No plugin overrides `handlePublisherStatusUpdate` (SPI default no-op, BlockNotificationHandler.java:61), so it changes nothing. It is armed only when the map is empty, which does not happen when connections die without the handler being told. No "time since last block completed" or "time since last publisher frame" gauge. Scenario: all CNs partitioned, network quiesced, or network frozen: the BN reports healthy and emits nothing that distinguishes them. Fix: remove the knob or give it an effect (gauges, publisher liveness in serverStatus, a trigger for greedy backfill or the bucket poller), based on received frames. Test: drop packets from all publishers for 10 minutes; assert some metric or health field changed.
- **gap-x-quiescence-idle-windows-9** (both) — *The quiet window is added to block latency metrics at every wake.* Because the open block straddles a quiet window, every latency that starts at the block header ends hours later: BN `receiveBlockTimeLatencyNs` is incremented by BlockEnd time minus header-received time (PublisherHandler.java:572, :670); the CN records header-produced-to-ack, header-sent-to-ack and header-sent-to-BlockEnd-sent for that block (BlockNodeStreamingConnection.java:249-270, 874-881). The CN's high-latency switch is unaffected (measured from proof-sent). Scenario: after a 6 h quiet window the first block adds ~2.16e13 ns to the BN counter and a 6 h sample to CN averages. Fix: exclude quiesced time or measure from the last item sent; cap or separately bucket on the BN.
- **gap-bn-optional-plugins-ack-path-9** (BN) — *Application-state files: no fsync, write failures are WARNING-only, inconsistent corrupt-file handling.* `replaceFile` writes a temp file and renames it (ATOMIC_MOVE with a non-atomic fallback) without forcing file or directory (ApplicationStateFacilityPlugin.java:612-638). `persistTssData`, `persistNodeAddressBookHistory` and `persistBlockRanges` catch `IOException` and log WARNING; the in-memory value stays installed and the notification is still sent (:650-665, 691-724). On load: an unreadable `tss-bootstrap-roster.json` is ignored with a WARNING; an invalid `block-ranges.json` is ignored whole; an unreadable `rsa-bootstrap-roster.json` throws `IllegalStateException` and aborts start-up (:263-269, 324-332). `block-ranges.json` writes an "available" list that is never read back. Defaults: files under `/opt/hiero/block-node/application-state/`, `updateScanInterval=500` ms. Scenario: the volume is full; a TSS update is installed in memory and lost at restart. Separately, a torn RSA file after power loss prevents start-up. Fix: fsync temp file and parent directory; a counter and degraded health on persist failure; treat the three files consistently.
- **gap-x-ops-readiness-signals-8** (BN) — *Alert table puts fixed-duration thresholds on cumulative nanosecond counters; latency panels average over the whole dashboard range.* `publisher_receive_latency_ns`, `hashing_block_time`, `verification_block_time` and `files_recent_persistence_time_latency_ns` are `LongCounter`s accumulating elapsed time across all blocks (StreamPublisherPlugin.java:82; ProofVerificationMetrics.java:45; HashingMetrics.java:26). The doc says alert "If value exceeds 20s" (2 s for hashing) (BN:docs/block-node/metrics.md:444); applied literally the rule becomes permanently true. Panels compute `increase(sum[$__range]) / increase(count[$__range])` (performance-metrics.json), so a five-minute stall in a 6 h window moves the line by about 1%. No histograms or max gauges, so tail latency toward the CN's timers cannot be seen. Fix: publish histograms (or documented `rate(sum[1m])/rate(count[1m])`), fix the doc, use `$__rate_interval`.
- **gap-x-ops-readiness-signals-11** (BN) — *Dashboards and scrape config are opt-in and assume labels the default scrape does not set.* ServiceMonitor and dashboard ConfigMaps render only with `kubepromstack.enabled` (default false; confirmed under gap-x-ops-readiness-signals-1). The production guide relies on Grafana Alloy remote-write configured outside this repo (BN:docs/block-node/operations/production-guide/steady-state-operations.md:33). Dashboards filter on `environment` and `instance`; fleet panels aggregate by `environment`. A question to confirm, not a confirmed defect: if `environment` is absent or differs per operator, "blocks behind the leader" is computed within one node and always reads zero. Fix: document required labels and scrape interval as part of the chart contract, ship the Alloy snippet, add a "this node versus network tip" panel with a network-wide reference.

**Test gaps**

- **cn-tests-13** (CN) — *TLS is tested only against the simulator with a pinned self-signed certificate.* `BlockNodeTlsSuite` (:56-290) has six simulator cases (TLS on publish only, both APIs, status only, one of two BNs, wrong fingerprint, unpinned self-signed). For real containers the harness writes the same port for streaming and service and no TLS block (BlockNodeNetwork.java, REAL branch). No test with a CA-issued chain, an expired or rotated certificate on a long-lived stream, a TLS-terminating proxy in front of a real BN, or mutual TLS. The per-node Helidon options are covered by parse tests only (consistent with cn-transport-5). Fix: a real-BN-behind-TLS-proxy test with certificate rotation during a stream and an end-to-end hot reload of block-nodes.json; document fingerprint rotation.
- **bn-backfill-recovery-13** (both) — *CN-bucket recovery cannot be exercised end to end from these repos, and its source selection is narrow.* The BN reads `{prefix}/{nodeId}/block/AAAA/BBBB/CCCC/DDDD/EEE.blk.zstd` and assumes single-PUT objects (BlockKeys.java:23). No producer of that layout was found in the CN repo: the CN file writer emits `<n>.blk.gz` with `.mf` markers locally (FileBlockItemWriter.java:63, :155), so the uploader is an external component whose format, lag and atomicity are a contract held only in a BN doc paragraph (configuration.md:520). (The cn-tests-2 verifier independently found no CN-side uploader for regular blocks.) On the BN: node folders come only from the TSS roster (address-book fallback is a TODO), so the plugin is idle on a node without TSS roster data; two random folders are probed per 10 s poll (BucketPoller.java:118, :207); the whole range is read from the one folder that held the probe block and a single missing object ends the pull (:293); only the tail after the last stored block is recovered. Fix: a shared, versioned bucket-layout spec with a conformance test running the real uploader against the real downloader; address-book fallback; health-ordered probing; per-block fallback across folders; fill internal holes. Test: real uploader plus download plugin with 30% of node folders lagging by 100 blocks and 1% of objects missing; measure time to recover a 500-block deficit.