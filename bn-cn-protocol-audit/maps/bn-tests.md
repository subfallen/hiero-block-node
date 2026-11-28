# BN test coverage map: the publish protocol (CN -> BN)

Scope: what the block-node repo tests, and does not test, about `BlockStreamPublishService.publishBlockStream`.
BN HEAD 232ca055, CN HEAD 5c0d5a8c. Citations are `BN:path:line` / `CN:path:line`.
Path shorthands used below:

- `SP/` = `block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`
- `SPT/` = `block-node/stream-publisher/src/test/java/org/hiero/block/node/stream/publisher/`
- `SU/` = `tools-and-tests/suites/src/main/java/org/hiero/block/suites/`
- `SIM/` = `tools-and-tests/simulator/src/main/java/org/hiero/block/simulator/`
- `SOLO/` = `tools-and-tests/scripts/solo-e2e-test/`
- `CNS/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`

---

## 1. What is under test (production behaviour the tests must cover)

### 1.1 Components

| Component | Responsibility | Where |
|---|---|---|
| `PublisherHandler` | One per publisher stream. Parses each `PublishStreamRequestUnparsed`, asks the manager for a `BlockAction`, queues item sets, sends responses, shuts itself down. | BN:SP/PublisherHandler.java:84 |
| `LiveStreamPublisherManager` | Arbitrates which handler wins each block, forwards queued batches to messaging in block order, turns persisted/verification notifications into acks / resends / end-of-streams, runs flow control. | BN:SP/LiveStreamPublisherManager.java:77 |
| `MessagingForwarderTask` | Single virtual-thread loop that drains `queueByBlockMap` in block order into `BlockMessagingFacility.sendBlockItems`. | BN:SP/LiveStreamPublisherManager.java:1504-1639 |
| Flow-control refresh | `scheduleAtFixedRate` task resetting per-handler budgets, applying penalties. | BN:SP/LiveStreamPublisherManager.java:1341-1484 |

### 1.2 Handler request dispatch (`onNext`)

`onNext` first parks while `messageBudget <= 0` (BN:SP/PublisherHandler.java:233-236), then decrements, then dispatches (BN:SP/PublisherHandler.java:416-441):

| Request | Path | Result |
|---|---|---|
| `BlockItems`, empty list | :422 | `EndOfStream(INVALID_REQUEST)` + shutdown |
| `BlockItems`, first item is header | :538-574 | parse header; if mid-block on another number call `blockIsEnding(old)`; then `getActionForBlock` |
| `BlockItems`, no header, no current block | :575-585 | silently dropped (`blockItemSetsDropped` metric) |
| `BlockItems`, unparseable header | :546-551 | `EndOfStream(INVALID_REQUEST)` |
| `EndOfBlock` | :648-692 | adds to `unacknowledgedStreamedBlocks`, `manager.endOfBlock`, returns `ACCEPT` (reset state) or `RESEND(n)` |
| `EndStream` | :617-645, :723-753 | all codes -> shutdown without response; `TOO_FAR_BEHIND` with `latest > lastPersisted` also fires `notifyTooFarBehind` (:936-942) |
| `AcknowledgeOnly` | :484-523 | cancels any in-progress block, flips handler to PASSIVE, immediate ack if `requested <= lastPersisted` |
| oneof unset | :436-439 | `EndOfStream(ERROR)` |

Action -> response mapping (BN:SP/PublisherHandler.java:597-613):

| `BlockAction` | Response | Stream |
|---|---|---|
| `ACCEPT` | none; item set queued, cumulative bytes checked against `server.maxMessageSizeBytes` (default 131_072_000, BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:40); over -> `EndOfStream(INVALID_REQUEST)` (:818-824) | open |
| `SKIP` | `SkipBlock(n)` | open |
| `SKIP_AND_ACK` | `SkipBlock(n)` then `BlockAcknowledgement(lastPersisted)` | open |
| `SEND_BEHIND` | `BehindPublisher(lastPersisted)` + `NextExpectedPublisherBlockNotification` | open |
| `END_DUPLICATE` | `EndOfStream(DUPLICATE_BLOCK)` | closed |
| `END_ERROR` / `RESEND` for a header | `EndOfStream(ERROR)` | closed |

### 1.3 Manager decision for a new header (`getActionForHeader`, BN:SP/LiveStreamPublisherManager.java:1099-1130)

```mermaid
flowchart TD
  H[header N] --> R{N in blocksToResend?}
  R -- yes, CAS remove wins --> A1[ACCEPT, activeResendBlocks.put]
  R -- yes, lost race --> S1[SKIP]
  R -- no --> P{N <= lastPersisted?}
  P -- yes, within duplicateBlockSkipWindow=5 --> SA[SKIP_AND_ACK]
  P -- yes, outside window --> D[END_DUPLICATE]
  P -- no --> U{N vs nextUnstreamed}
  U -- N < next --> S2[SKIP, or ACCEPT below earliestManagedBlock on first block]
  U -- N == next, CAS next->N+1 wins --> A2[ACCEPT]
  U -- N == next, CAS lost --> S3[SKIP or SEND_BEHIND]
  U -- N > next --> B[SEND_BEHIND]
```

### 1.4 Handler lifecycle

```mermaid
stateDiagram-v2
  [*] --> ACTIVE : addHandler (awaitReset, cancel unavailability timer)
  ACTIVE --> PASSIVE : AcknowledgeOnly
  PASSIVE --> ACTIVE : BlockItems / EndOfBlock / EndStream
  ACTIVE --> ENDING : EndOfStream sent, isActive=false (scheduleShutdown)
  ENDING --> CLOSED : next onNext -> checkMidBlockAndShutdown(delay)
  ACTIVE --> CLOSED : onError / onComplete / clientEndStreamReceived / send failure / EndStream request
  PASSIVE --> CLOSED : same
  CLOSED --> [*] : removeHandler, replies.onComplete, replies.closeConnection
```

Shutdown detail: `checkMidBlockAndShutdown` (BN:SP/PublisherHandler.java:390-413) calls `blockIsEnding` if mid-block, sets budget to `Long.MIN_VALUE`, and either shuts down inline or after `SHUTDOWN_DELAY_TIME` = 10 ms (BN:SP/PublisherHandler.java:96, :404). `shutdown()` runs `removeHandler`, `replies.onComplete`, `replies.closeConnection` (:959-969).

### 1.5 Notification handling

| Trigger | Behaviour | Where |
|---|---|---|
| `PersistedNotification` success, N > lastPersisted | stall check; drop N from `blocksToResend`; prune stale resend entries; `ack = correctForResendAndStreaming(N)` clamps below the lowest in-flight queue / active resend / scheduled resend; ack broadcast to **all** handlers via `parallelStream` on the messaging thread; `nextUnstreamed` advanced | BN:SP/LiveStreamPublisherManager.java:586-647, :715-728 |
| `PersistedNotification` failure, source PUBLISHER | `endAllHandlersAndClearTracking(PERSISTENCE_FAILED)`: every handler ended, all queues/proofs/resends cleared, `nextUnstreamed = N` | :649-650, :673-700 |
| `VerificationNotification` failure, `lastPersisted < N < nextUnstreamed`, source PUBLISHER | `BAD_BLOCK_PROOF`: resend + end supplier only. Parse/missing-item types and `CANCELLED`: resend, streams stay open. `MISSING_VERIFICATION_DATA`, `UNKNOWN_ERROR`, `UNRECOGNIZED_PROOF_TYPE`, `UNSUPPORTED_HAPI_VERSION`, `UNSUPPORTED_ITEM_TYPE`: end **all** streams with `ERROR`, no resend. `CANCELLED_INCOMPLETE`: nothing | :478-561 |
| Stall detection (on every `endOfBlock` and every persisted) | ACCEPT holder of block N ended with `EndOfStream(TIMEOUT)` and N scheduled for resend when another block M completes with `M > N + MaxFutureBlocksBeforeStalled` | :836-888 |
| No publishers for `publisherUnavailabilityTimeout` | `PublisherStatusUpdateNotification` | :940-947, :1728+ |

Stall detection is block-count based only. There is no wall-clock timer on an ACCEPT holder: with a single connected publisher (or when every other publisher is skipped behind it) nothing ever completes a later block, so a silent holder is never timed out.

### 1.6 Config knobs (`producer.*`, BN:SP/PublisherConfig.java:48-62)

| Knob | Default | Bounds | Used for |
|---|---|---|---|
| `batchForwardLimit` | Long.MAX_VALUE | min 100_000 | batches per forwarder task before it exits and is relaunched |
| `publisherUnavailabilityTimeout` | 300 (s) | min 0 | no-publisher notification |
| `MaxFutureBlocksBeforeStalled` | 3 | 3-50 | stall threshold K |
| `staleResendPruneBuffer` | 100 | 0-200 | drop resend entries older than `persisted - buffer` |
| `perHandlerMessageBudget` | 100 | 10-100_000 | `onNext` calls per refresh interval per handler |
| `totalMessageBudgetPerInterval` | 1000 | min 10 | aggregate budget; exceeded -> every positive budget zeroed for an interval |
| `flowControlRefreshIntervalNanos` | 10_000_000 (10 ms) | 0.1-100 ms | refresh cadence |
| `consecutiveFullBudgetIntervalsForPenalty` | 15 | min 10 | intervals of full consumption before a penalty |
| `penaltyDurationSeconds` | 30 | 2-600 | penalty pause = 30 s x penaltyCount |
| `penaltyResetIntervalSeconds` | 3600 | 600-86400 | tumbling reset of penalty counts |
| `duplicateBlockSkipWindow` | 5 | 1-10 | SKIP_AND_ACK vs DUPLICATE_BLOCK |
| `port` | null | - | dedicated listener |

### 1.7 Threading

- Handler `onNext`: one PBJ/Helidon delivery thread per stream; budget exhaustion parks that thread (BN:SP/PublisherHandler.java:233-236).
- Forwarder: one virtual thread, restarted from `closeBlock`, `addHandler`, and the refresh tick (BN:SP/LiveStreamPublisherManager.java:1261-1299, :1374-1381).
- Scheduled executor: `availableProcessors/2` clamped to [2,12] virtual threads (:215-224) for refresh, delayed shutdowns, unavailability timer.
- Acks: sent on the messaging notification thread through a common-pool `parallelStream`, each `replies.onNext` synchronous (:628-632).
- Reset gate: `resetIsActive` busy-wait with 10 us parks (:255-262) in `addHandler`, `getActionForBlock`, and the forwarder.

---

## 2. Test inventory

### 2.1 Unit tests (`block-node/stream-publisher/src/test`, 10 files, ~11.6k lines)

Harness facts that bound what these can prove:

- All handlers are driven from the single test thread. The manager is built on `BlockingExecutor` / `ScheduledBlockingExecutor` with manually pumped queues (BN:SPT/LiveStreamPublisherManagerTest.java:172-176), so forwarder and timers run only when the test says so.
- Responses go to `TestResponsePipeline`, which never blocks and never throws (BN:block-node/app/src/testFixtures/java/org/hiero/block/node/app/fixtures/pipeline/TestResponsePipeline.java:29). Send failures are mocked per test.
- `GrpcPluginTestBase` calls `serviceInterface.open(...)` in-process (BN:block-node/app/src/testFixtures/java/org/hiero/block/node/app/fixtures/plugintest/GrpcPluginTestBase.java:173). No HTTP/2, no sockets, no flow-control windows, no compression.
- Concurrency primitives appear only in `LiveStreamPublisherManagerRecoveryTest` (forwarder/refresh restart races, :146-149) and two single-thread park tests in `PublisherHandlerFlowControlTest` (:106, :127). No test runs two handlers' `onNext` concurrently.

| File | Scenarios |
|---|---|
| `PublisherHandlerTest` (3084 lines) | constructor nulls; correlation-id logging; per-action response + metrics for ACCEPT / SKIP / RESEND / DUPLICATE / BEHIND / ERROR; behind notifies next-expected; invalid request then valid request; premature header (new header mid-block, same and different number); broken / null header; null / empty items; unset oneof; `EndStream` for each code incl. invalid earliest/latest; `TOO_FAR_BEHIND` with and without notification; send failures for skip / end / behind / resend; `onError`, `onComplete`, `clientEndStreamReceived`; ack send + failure; `handleFailedVerification` supplier vs non-supplier; `EndOfBlock` accept / resend / unexpected action / not streaming / number mismatch; cumulative byte ceiling (over, at, reset on new header) |
| `PublisherHandlerAcknowledgeOnlyTest` | ACTIVE/PASSIVE gauge transitions and close accounting; immediate ack when at/below latest, none when ahead; root hash carried; mid-block cancellation |
| `PublisherHandlerFlowControlTest` | budget initial value, clear, CAS semantics, shutdown sentinel not overwritten, decrement per `onNext`, park at zero and resume, pause metric once per episode |
| `PublisherHandlerShutdownTest` | shutdown step ordering; every step still runs when earlier ones throw |
| `LiveStreamPublisherManagerTest` (4261 lines) | `getActionForBlock` for every branch incl. skip window edges; next-expected-block propagation; pre-`earliestManagedBlock` acceptance and no-resend rules; startup seeding from stored ranges; forwarder metrics/restart; verification failure matrix by `FailureType` and by source; persisted handling incl. non-advancing, null, failed persistence, resend clamping (single and two concurrent resends); `blockIsEnding` for complete/incomplete block and premature-header variants; oversize disconnect schedules resend; unavailability timer; add/remove handler; stall detection (threshold, multiple stalled, already-disconnected, resend holder stuck, legit resend not reclaimed); ack root hash retention and `AcknowledgeOnly` against backfilled ranges |
| `LiveStreamPublisherManagerFlowControlTest` | penalty after N full intervals, streak reset, second penalty doubles, aggregate limit zeroes budgets without streak update, partial budget refill, shutdown handler skipped |
| `LiveStreamPublisherManagerRecoveryTest` | forwarder replaced when completed/failed/cancelled, not when running, launch failure retried, none after shutdown, racing callers launch one; refresh task rescheduled after failure |
| `PublisherManagerRegressionTest` | backfill advances `nextUnstreamed`; backfill unblocks stalled ACCEPT winner; forwarder advances past stalled block; stale resend entry pruned; resent block forwarded whole after mid-block drop; stale proof discarded; lone proof not forwarded |
| `StreamPublisherPluginTest` | method registration; null/empty/unset requests; valid block; correlation-id truncation; resend after incomplete stream + reconnect; pre-`earliestManagedBlock` chains (8 cases); failed-verification responses (`@RepeatedTest(250)` for resend, parameterised by failure type); watermark seeding |
| `StreamPublisherPluginRegressionTest` | forwarder advances past stalled block after backfill |

Disabled unit tests (all `@todo(#1841)`, "active-queue guard removed to allow backfill recovery"):
`testNoAcknowledgementForBlocksGreaterOrEqualToLowestActive` (BN:SPT/LiveStreamPublisherManagerTest.java:2231), `testHandlePersistedDoesNotSetLatestKnownBlockNumberWhenLowerThanLowestActive` (:2334), `testTimeoutDetectionAndBlockResendTriggeredForSkipPublishers` (BN:SPT/PublisherManagerRegressionTest.java:251).

### 2.2 In-process API e2e (`@Tag("api")`, real `BlockNodeApp`, PBJ gRPC client over loopback, plaintext, no compression)

Run on every PR via `runAPISuites` (BN:.github/workflows/e2e-tests.yaml:55).

| Test | Scenario |
|---|---|
| `BlockNodeAPITests.e2eBlockStreamsBaseScenarios` (BN:SU/e2e/BlockNodeAPITests.java:232) | publish genesis -> ack; duplicate within window -> SkipBlock + ack; status; getBlock; subscribe |
| `duplicateBlockSkipWindowAppliesWithinWindowAndEndsOutsideWindow` (:476) | 20 blocks; distance 0 -> skip+ack; distance 19 -> `EndOfStream(DUPLICATE_BLOCK)` |
| `swappedPublisherConnection` (:571) | incomplete block, `EndStream`, new connection sends the whole block |
| `e2eSocketClosureTest` (:673) | outside-window duplicate closes the socket; next `onNext` throws |
| `e2eDuplicateBlockPublisherObserversOnComplete` (:766) | **@Disabled**: "server RSTs the connection before END_STREAM is flushed" |
| `BlockNodeApiRegressionTest.publisherResendFillsBlockGapLeftBySeveredConnection` (BN:SU/e2e/BlockNodeApiRegressionTest.java:139) | publisher 1 sends header of block 3 and severs; publisher 2 gets RESEND(3) after block 4 |
| `stallDetectedResendMustPersistStalledBlockAndAcknowledgeInOrder` (:255) | publisher 1 silent on block 2; publisher 2 completes 3-6; stall fires; publisher 2 resends 2 |
| `BlockNodeCloudStorageTests` | upload after publish; duplicate produces one object |

### 2.3 Container e2e with the simulator (`runSuites`, every PR, BN:.github/workflows/e2e-tests.yaml:87)

`PositiveMultiplePublishersTests` (BN:SU/publisher/positive/PositiveMultiplePublishersTests.java), class timeout 60 s:

| Test | State | What it asserts |
|---|---|---|
| `testAcknowledgements` (:581) | on | simulator saw an acknowledgement |
| `testMultiPublisherAcknowledgements` (:597) | on | slow (5 s/block) publisher receives the acks the fast one received |
| `testMultiPublisherSkip` (:645) | on | either of two simulators saw one `skip_block` |
| `testMultiPublisherDuplicateBlock` (:680) | on | second simulator starting at 0 after block 8 sees `duplicate_block` |
| `testMultiPublisherBadBlockProof` (:705) | on | invalid-hash simulator sees `bad_block_proof`; an idle second stream sees nothing |
| `publisherShouldResumeAfterError` (:782) | on | one parameter set only (start at block 4 -> `skip_block`) |
| `testAutonomousBackfill` (:151) | on | delete blocks, restart BN, backfill from peer |
| `testBackfillOnDemand` (:85) | **disabled** | "cannot send too-far-behind alone" |
| `testBackfillOnDemandAndAutonomousBackfill` (:299) | **disabled** | same |
| `publisherShouldSendTooFarBehindAfterBehind` (:441) | **disabled** | "needs a full rewrite" |
| `shouldSwitchToFasterPublisherWhenCaughtUp` (:508) | **disabled** | "produces a false positive" |
| `shouldPreferCurrentBlockPublisher` (:746) | **disabled** | "plugin is being rewritten" |
| `shouldResumeFromNewPublisherAfterPrimaryDisconnects` (:848) | **disabled** | "hangs after duplicate block" |

Also `VerificationCommonTests` (ack seen; invalid hash -> `bad_block_proof`, fixed `Thread.sleep`), `PositiveEndpointBehaviourTests`, `PositiveDataPersistenceTests`, `MetricsCommonTests`, `MemoryRegressionTests` (nano profile 1 CPU / 192 MiB does not OOM under one default simulator).

Assertions here are substring matches on `PublishStreamResponse.toString()` kept in a 10-entry deque (`lastKnownStatusesCapacity` default 10). None of them checks stored block content, contiguity, or that no block was lost.

### 2.4 Simulator capabilities (`tools-and-tests/simulator`)

Modes: `PUBLISHER_CLIENT` (default), `PUBLISHER_SERVER` (fake BN that acks any batch ending in a proof, BN:SIM/grpc/impl/PublishStreamServerObserver.java:52-73), `CONSUMER`.

Publisher knobs:

| Knob | Default | Effect |
|---|---|---|
| `blockStream.streamingMode` | MILLIS_PER_BLOCK | or CONSTANT_RATE |
| `blockStream.millisecondsPerBlock` | 1000 | pacing |
| `blockStream.blockItemsBatchSize` | 1000 | items per request (count, not bytes) |
| `blockStream.midBlockFailType` / `midBlockFailOffset` | NONE / 0 | ABRUPT or EOS after N blocks (BN:SIM/grpc/impl/PublishStreamGrpcClientImpl.java:195-214) |
| `blockStream.endStreamMode` / `endStreamFrequency` / earliest / latest | NONE / 0 | send `EndStream(code)` every N blocks, reconnect |
| `generator.invalidBlockHash` | false | every proof invalid |
| `generator.startBlockNumber` / `endBlockNumber` | 0 / -1 | range |
| `generator.min/maxEventsPerBlock`, `min/maxTransactionsPerEvent` | 1/10, 1/10 | block size |
| `unorderedStream.*` | disabled | out-of-order sequences |
| `grpc.serverAddress` / `grpc.port` | localhost / 40840 | single target |

Fault knobs used by an enabled suite: only `generator.invalidBlockHash`. `midBlockFailType` and `unorderedStream` are used by no suite; `endStreamMode` only by disabled tests.

### 2.5 k6 (`tools-and-tests/k6`)

`smoke/bn-query-validation.js`, `smoke/bn-stream-validation.js` (subscribe), `average-load/bn-server-status*.js`. Nothing publishes. Publish load comes only from the Solo network the runner starts.

### 2.6 Solo scripts with a real CN (`SOLO/`)

CN properties forced by the harness (BN:SOLO/scripts/lib/cn-application-properties.sh:112-124): `blockStream.streamMode=BOTH`, `blockStream.writerMode=FILE_AND_GRPC`, `blockNode.connectionStallThresholdMillis=5000` (CN default 500).

Test definitions and whether a schedule runs them (BN:.github/workflows/solo-e2e-scheduler.yml:177-202):

| Definition | What it does | Daily | Weekend / RC |
|---|---|---|---|
| `smoke-test` | blocks flow, nodes healthy | single, single-wrb-rsa | most topologies |
| `tss-block-proofs`, `rsa-roster-verification` | proof types verify | yes | yes |
| `basic-load`, `high-load` | NLG CryptoTransfer, cap 5000 TPS for 7 min; asserts messaging queue < 80 %, MN lag | no | single, paired-3 |
| `node-restart-resilience` | restart BN pod once, assert healthy and blocks increasing | no | single only |
| `full-history-backfill` | wipe BN1, raise `earliestManagedBlock` above head, backfill while live | 2cn-2bn-backfill | same |
| `archive-backfill`, `plugin-profiles`, `wrb-*` | storage / profile / wrapped-record validation | some | yes |
| `latency-cn-to-bn`, `latency-cn-to-cn`, `latency-bn-to-bn`, `latency-all-three`, `latency-stress`, `latency-severe` | Chaos Mesh NetworkChaos delay/jitter/loss | **no** | **no** |
| `chaos-foundation-smoke` | 50 ms latency plumbing check | **no** | **no** |

Runner event types: `load-start/stop`, `restart`, `node-down/up`, `scale-down/up`, `clear-block-storage`, `deploy-block-node`, `reconfigure-cn-streaming`, `inject-latency`, `clear-latency`, `snapshot-block-heights`, `command`, `sleep`, `port-forward`, `print-metrics`, `network-status` (BN:SOLO/scripts/solo-test-runner.sh:822-909). The only network fault primitive is latency/jitter/loss; there is no partition, bandwidth cap, disk fill, CPU stress, or pod-kill-at-a-protocol-point primitive.

Topologies: `single`, `paired-3`, `3cn-1bn`, `fan-out-3cn-2bn`, `7cn-3bn-distributed`, backfill/archive/WRB variants. Largest is 7 CN / 3 BN in one kind cluster.

### 2.7 Node-operator upgrade workflow

`e2e-node-operator.yaml`: install base version, push blocks 0-2 from fixtures with `BlockNodeE2EClient`, `helm upgrade` to snapshot, verify, push 3-4, reset. "No consensus node" (BN:.github/workflows/e2e-node-operator.yaml:6). The node is idle during the upgrade.

### 2.8 Test plan document

`docs/test-plan/stream-publisher/stream-publisher-e2e-test-plan.md` (last changed 2025-10-03). 12 cases; marks TC-HP-005 "Verify Block Node Behind" and TC-HP-006 "Verify Publisher EndStream" as implemented and describes behind as "EndOfStream with the BEHIND code" (:327-332). Behind is now a separate `BehindPublisher` message that keeps the stream open, and the matching e2e tests are disabled. TC-FV-001 and TC-E-001..005 (broken header, premature header, no items, server error, abrupt disconnect) are marked not implemented.

---

## 3. Simulator vs real CN client

| Aspect | Real CN (`CNS/`) | BN simulator | Consequence for tests |
|---|---|---|---|
| Transport | TLS optional, PBJ Helidon client, ZSTD gRPC compression by default (CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:89; CN:CNS/BlockNodeClientFactory.java:118-122) | grpc-java, `usePlaintext()`, no compression, no deadline, no keepalive (BN:SIM/grpc/impl/PublishStreamGrpcClientImpl.java:97-99) | compressed-request path is only exercised by Solo runs |
| Response handling | async per response; each type has its own handler (CN:CNS/BlockNodeStreamingConnection.java:204-494) | one `AtomicReference` slot, polled only between batches, and only for resend/skip (BN:SIM/grpc/impl/PublishStreamGrpcClientImpl.java:119-126) | `BehindPublisher` is never acted on while the stream stays enabled; a second response overwrites the first |
| Ack semantics | ack above current block -> jump to ack+1 (CN:CNS/BlockNodeStreamingConnection.java:302-319); acks prune the buffer and drive backpressure | records ack number to startup data only (BN:SIM/grpc/impl/PublishStreamObserver.java:68-70); also records skip / resend / behind numbers as "last acked" (:71-82) | jump-ahead and missing-ack behaviour not reproducible |
| `SkipBlock` | only honoured if it names the block currently streaming (CN:CNS/BlockNodeStreamingConnection.java:383-401) | always jumps generator to skip+1 (BN:SIM/mode/impl/PublishClientManager.java:135-139) | stale-skip handling untested |
| `ResendBlock` | serves from a bounded buffer; missing -> `EndStream(TOO_FAR_BEHIND)` or `ERROR` (CN:CNS/BlockNodeStreamingConnection.java:410-433) | regenerates any block from genesis (BN:SIM/generator/CraftBlockStreamManager.java:230-254) | "publisher no longer has the block" never occurs |
| `BehindPublisher` | 5 s ignore period, 3 per 30 s limit then `EndStream(RESET)`, else restart at N+1 or `TOO_FAR_BEHIND` (CN:CNS/BlockNodeStreamingConnection.java:442-494) | `handleNodeBehind` resets to N (not N+1) and is reachable only after the stream is disabled (BN:SIM/mode/impl/PublishClientManager.java:98-108) | long-outage rejoin path cannot be driven |
| `EndOfStream` | 5 per 30 s limit; transient codes no cool-down; others 15 s / 30 s node cool-down, 10 s global; fail over to another BN by priority (CN:CNS/BlockNodeStreamingConnection.java:327-377; CN:CNS/CloseReason.java:30-44) | immediate reconnect to the same node at `blockNumber + 1`, no backoff (BN:SIM/mode/impl/PublishClientManager.java:90-96) | reconnect storms and cool-down interplay not modelled |
| Transport error | close with `CONNECTION_ERROR`, cool-down, reconnect (CN:CNS/BlockNodeStreamingConnection.java:1088-1131) | `streamEnabled=false`, stops for good (BN:SIM/grpc/impl/PublishStreamObserver.java:125-130) | no recovery after BN restart |
| Closing | sends `EndStream(code)` on most closes; 24 h periodic reset (`streamResetPeriod`) | `onCompleted()` only unless `endStreamMode` set (BN:SIM/grpc/impl/PublishStreamGrpcClientImpl.java:160-162) | |
| Mid-block failure | TCP reset, blackhole, process death | ABRUPT = exception, then `finally` runs `onCompleted()` + `channel.shutdown()` (BN:SIM/mode/impl/PublisherClientModeHandler.java:111-113), i.e. a graceful half-close; EOS = `onError` -> RST_STREAM | silent half-open stall cannot be produced |
| Request sizing | byte-bounded requests, per-request op timeout 2 s + 250 us/KB, max 30 s, 3 timeouts per 60 s closes | fixed 1000 items per request, no `isReady` check (grpc-java buffers without bound) | client-side slow-send behaviour absent |
| Block end | sends `BlockEnd` after proof | sends `EndOfBlock` even when the loop broke because the stream was disabled (BN:SIM/grpc/impl/PublishStreamGrpcClientImpl.java:140-150) | |
| Passive mode | `BlockNodeObservingConnection` sends `AcknowledgeOnly` periodically | not implemented (no reference in `SIM/`) | passive publishers only unit-tested |
| Multi-BN | priority groups, failover, high-latency switching (30 s x 5) | one address | |
| Block content | every CN produces byte-identical blocks | each simulator generates its own random blocks for the same number | cross-publisher resend of "the same" block is not the same bytes |
| Control flow | worker loop | `handleResponse` -> `start()` recursion: each skip / resend / behind nests another `millisPerBlockStreaming` frame (BN:SIM/mode/impl/PublisherClientModeHandler.java:134-140; BN:SIM/mode/impl/PublishClientManager.java:129-139) | long multi-publisher runs grow the stack |

---

## 4. Coverage matrix by failure class

Legend: U = unit (deterministic, in-process), A = in-process API e2e, S = simulator container e2e, K = Solo with real CN, scheduled; (K) = Solo definition exists but no schedule runs it.

| Failure class | Coverage | Notes |
|---|---|---|
| Two publishers race the same header | U (sequential calls), S (`testMultiPublisherSkip`, one substring) | no concurrent-thread test of the CAS paths; no content/contiguity assertion |
| N >= 3 publishers, churn | none | max two handlers in unit setup; K topologies put 3 CNs on one BN but assert only height |
| Misbehaving publisher: bad header, empty set, unset oneof, oversize block | U, some A | |
| Byzantine: valid-looking header for N then silence | U, A (stall test) | only when another publisher completes N+4; single-publisher silence untested and unhandled |
| Byzantine: wrong block content with valid framing, `EndOfBlock` number mismatch, item set for another block mid-stream | U for mismatch logging only | manager accepts mismatched `EndOfBlock` (BN:SP/PublisherHandler.java:661-672) |
| Byzantine: flood of small messages | U (budget/penalty arithmetic) | no socket-level test; penalty vs CN send timeout untested |
| Slow publisher | S (5 s/block second simulator) | slow *reader* of responses untested |
| Mid-block disconnect | U, A (`publisherResendFills...`, `swappedPublisherConnection`) | simulator knob unused; TCP blackhole untested |
| Bad proof | U, S | every-block-invalid only; intermittent invalid untested |
| Verification backlog / `CANCELLED` | U | |
| Persistence failure / disk full | U (`testHandlePersistedNotificationFailedPersistence`) | no e2e; no recovery-after-space-returns test |
| BN restart mid-block | none | `node-restart-resilience` restarts at an arbitrary time on `single`, weekend only |
| BN restart, CN buffer still covers gap | K weekend (single) | |
| Long outage, CN buffer no longer covers gap (Behind -> TOO_FAR_BEHIND -> backfill) | U per step | all three e2e tests disabled; Solo backfill test bypasses it by raising `earliestManagedBlock` |
| WAN latency / loss | (K) | six definitions, none scheduled; `latency-severe` tolerates a dead BN1 stream |
| Partition / asymmetric reachability | none | no runner primitive |
| Soak (hours-days), 24 h stream reset | none | longest scheduled run is `high-load` ~11 min |
| Large blocks (MBs, up to CN `maxBlockSizeBytes` 20 MiB) | U ceiling arithmetic only | simulator default <= 10 events x 10 txs; high-load is many small transfers |
| `streamMode=BLOCKS` + `writerMode=GRPC` (CN backpressure live) | none | harness pins BOTH / FILE_AND_GRPC |
| TLS | none | every client disables TLS |
| gRPC compression (ZSTD) | K only | |
| Upgrade with traffic / version skew | none | upgrade workflow has no CN; Solo matrix uses one CN version per run |
| `AcknowledgeOnly` passive publishers | U | |

---

## 5. Invariants the tests should be pinning (and whether they do)

| Invariant | Pinned by |
|---|---|
| Ack(N) implies every block <= N is verified and persisted | U for known-gap clamping; two guard tests disabled under #1841; no e2e reads storage back for contiguity |
| A block is forwarded to messaging from exactly one handler, whole, in order | U regression tests (single-threaded) |
| Every accepted-then-abandoned block is eventually resent or backfilled | U, 2 A tests |
| `EndOfStream` reaches the publisher before the connection closes | the only e2e test of it is disabled |
| One slow or dead publisher cannot delay acks to others | none |
| Publisher traffic within protocol limits is never penalised | none (penalty thresholds only unit-tested with synthetic budgets) |
