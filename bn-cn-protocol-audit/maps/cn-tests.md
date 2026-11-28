# CN-side test coverage of the CN -> BN publish protocol

Scope: what the consensus-node repo (HEAD 5c0d5a8c) actually tests about the block-stream publish protocol, how the
test harness works, where the simulator diverges from the real block node (BN repo HEAD 232ca055), and what is not
tested. Everything below was read from source; nothing was executed.

Path abbreviations used in citations:

- `CN:app-test/` = `CN:hedera-node/hedera-app/src/test/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:app-main/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:tc/` = `CN:hedera-node/test-clients/src/main/java/com/hedera/services/bdd/`
- `CN:cfg/` = `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`
- `CN:wf/` = `CN:.github/workflows/`
- `BN:pub/` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`

---

## 1. Test layers at a glance

| Layer | Where | Transport realism | BN realism | Runs in |
|---|---|---|---|---|
| Unit ("...Test") | `CN:app-test/*` (41 files, ~23.5k lines) | none: `GrpcCall`, `BlockStreamPublishBytesClient`, `BlockNodeClientFactory`, executors are Mockito mocks | none | unit test job |
| "Component"/"Integration" unit tests | `BlockNodeStreamingConnectionComponentTest`, `BlockBufferRestartIntegrationTest`, `GrpcBlockItemWriterBufferIntegrationTest` | still mocks: `mock(BlockStreamPublishBytesClient.class)`, `mock(GrpcCall.class)` (`CN:app-test/BlockNodeStreamingConnectionComponentTest.java:139-177`); real worker thread + real `BlockState` | none | unit test job |
| HAPI suites, simulator | `CN:tc/suites/blocknode/{BlockNodeSimSuite,BlockNodeTlsSuite,WrbStreamingSuite}.java`, plus `suites/misc/Iss{GrpcBufferStaging,StagingUploadRoundTrip}Test` | real PBJ/Helidon HTTP/2 over loopback | `SimulatedBlockNodeServer` (in test JVM) | Gradle `hapiTestBlockNodeCommunication` (tag `BLOCK_NODE`), `hapiTestIssGrpc` |
| HAPI suites, real BN | `CN:tc/suites/blocknode/{BlockNodeSuite,BlockNodeBackPressureSuite,BlockNodeSoftwareUpgradeSuite,NodeDeathReconnectBlockNodeSuite}.java` | real HTTP/2, host <-> Docker bridge | `ghcr.io/hiero-ledger/hiero-block-node:<block-node-version>` container | same task |
| Shared-network HAPI tasks | every subprocess HAPI task whose effective writer is not `FILE` | loopback/Docker | one REAL BN, priority 0 for every CN (`CN:tc/junit/SharedNetworkLauncherSessionListener.java:392-437`) | most `hapiTest*` tasks |
| Solo/K8s regression | `CN:wf/821-call-block-node-regression.yaml`, `826-call-solo-three-stage-cutover.yaml` | in-cluster | real BN chart | XTS / dispatch |
| Performance / longevity | `CN:wf/831`, `833`, `835`, `875` | in-cluster; 833 adds static `tc netem` delay | 3 real BNs (`NUM_OF_BLOCK_NODES: 3`) with non-default config | dispatch/cron |
| Version matrix | `CN:wf/906-cron-block-node-matrix.yaml` (plan: `CN:wf/docs/bn-matrix-plan.md`) | as 821 + BN comms suite | selectable BN image | `workflow_dispatch` only |

CI wiring facts:

- Tag -> task: `"hapiTestBlockNodeCommunication" to "BLOCK_NODE"` (`CN:hedera-node/test-clients/build.gradle.kts:170`).
- The BN comms task is excluded from stream and log validation: `prCheckWithoutStreamAndLogValidation` contains
  `hapiTestBlockNodeCommunication` (`build.gradle.kts:400-406`, comment at `:699`).
- It is invoked from the XTS workflow only (`CN:wf/827-call-execute-xts-hapi.yaml:68-73`) and from the 906 matrix via
  `874-call-execute-hapi-suite.yaml`; it is not in the MATS workflow (`810-call-execute-mats-hapi.yaml` has no match).
- BN image version comes from `block-node-version=v0.47.0` in `CN:wf/support/citr/.citr-env`, overridable by env
  `BLOCK_NODE_VERSION` (`build.gradle.kts:104-135`, `CN:tc/junit/hedera/containers/BlockNodeContainer.java`
  `requiredBlockNodeVersion()`). The protobufs CN compiles against stay pinned to the same key
  (`CN:hiero-dependency-versions/build.gradle.kts:25-37,162`).

---

## 2. Harness components

### 2.1 Declarative topology: `@HapiBlockNode`

`CN:tc/HapiBlockNode.java`: `networkSize` (default 4), `blockNodeConfigs[]` (`nodeId`, `mode`, `highLatency`, `tls`,
`catchUpFromPeers`), `subProcessNodeConfigs[]` (`nodeId`, `blockNodeIds[]`, `blockNodePriorities[]`,
`applicationPropertiesOverrides[]`). Modes (`CN:tc/junit/hedera/BlockNodeMode.java`): `REAL`, `SIMULATOR`,
`LOCAL_NODE` (localhost:40840), `NONE`.

### 2.2 `BlockNodeNetwork` (`CN:tc/junit/hedera/BlockNodeNetwork.java`)

- Starts simulators in-JVM and real containers on a background platform thread; picks free ports first so CNs can be
  configured before containers are up.
- Writes each CN's `data/config/block-nodes.json` (`configureBlockNodeConnectionInformation`). For REAL nodes it writes
  `streamingPort == servicePort` and no TLS; for simulators it writes separate streaming/service ports and optional
  pinned-fingerprint TLS (`tlsConfigFor`).
- `catchUpFromPeers`: a simulator is given a supplier returning the highest `lastVerifiedBlockNumber` of the other
  simulators (`highestPeerVerifiedBlock`). This is the only model of BN-to-BN backfill in the harness.
- Readiness for containers: poll `serverStatus` through `BlockNodeSubscribeClient` for up to 30 s per container; a
  timeout only logs a warning (`awaitGrpcReadiness`).

### 2.3 `BlockNodeContainer` (real BN)

`CN:tc/junit/hedera/containers/BlockNodeContainer.java`:

- Image `ghcr.io/hiero-ledger/hiero-block-node:<version>`, one fixed exposed port mapped to container 40840.
- Plugins downloaded from Maven Central: `facility-messaging, health, block-verification, blocks-file-recent,
  blocks-file-historic, block-access-service, server-status, stream-publisher, stream-subscriber,
  roster-bootstrap-rsa, roster-bootstrap-tss` (+ optional `facility-app-state`). No `backfill`, no `cloud-storage-*`.
- All BN config is default (no env overrides other than `VERSION`, `JAVA_TOOL_OPTIONS`), so publisher flow control
  and limits are the BN defaults (section 4).
- "pause"/"resume" are `docker stop` / `docker start` of the same container (`pause()` uses `stopContainerCmd`), so the
  BN gets SIGTERM and its filesystem state survives. `persistState=false` does `container.stop()` and a brand-new
  container on restart (all blocks lost; only the bind-mounted `application-state` dir is re-created empty by
  `prepareStateDir`).

### 2.4 `BlockNodeController` + `BlockNodeOp` verbs

`CN:tc/junit/hedera/simulator/BlockNodeController.java`, `CN:tc/spec/utilops/BlockNodeOp.java` (`BlockNodeAction`
enum at :312-349). Complete list of fault/assert levers available to a spec:

| Verb | Simulator | Real container |
|---|---|---|
| `shutDownImmediately()` (`persistState` default true) | `server.stop()`; remembers ports/spec and, if persisting, `lastVerifiedBlockNumber` only | `docker stop` (state kept) or `stop()` (state dropped) |
| `startImmediately()` | new `SimulatedBlockNodeServer` on same ports; received-block set is empty; lastVerified restored via supplier | `docker start` + 1 s sleep, or new container |
| `sendEndOfStreamImmediately(code, block)` / `setEndOfStreamResponse` | yes | no |
| `sendSkipBlockImmediately`, `sendResendBlockImmediately`, `sendNodeBehindPublisherImmediately` | yes (broadcast to all active streams) | no |
| `updateSendingBlockAcknowledgements(bool)` | yes (drops acks, keeps reading) | no |
| `highLatency=true` (static, per test) | sleeps 1500 ms per active stream before each ack, inside the global write lock, on the request-delivery thread | no |
| `getLastVerifiedBlock`, `getReceivedBlockNumbers`, `assertBlockReceived`, record-file item accessors | yes | no |

There is no lever for: packet loss, latency on the data path, bandwidth limits, half-open connections, black-holing,
one-directional partitions, slow reading (other than the `highLatency` side effect), DNS changes, or TLS certificate
rotation. Assertions on real-BN tests are CN log scrapes only (`assertBlockNodeCommsLogContainsTimeframe`,
`awaitBlockNodeCommsLogContainsText`, `assertBlockNodeCommsLogDoesNotContainText`) plus platform status waits.

---

## 3. `SimulatedBlockNodeServer` behaviour

File: `CN:tc/junit/hedera/simulator/SimulatedBlockNodeServer.java`.

Two Helidon `WebServer`s (publish and status) with `PbjConfig.maxMessageSizeBytes = 4_194_304` and 32 KiB socket
buffers (`:81-82,182-202`). One global `ReentrantReadWriteLock`; every `onNext` takes the write lock for the whole
request (`:551-737`).

State: `lastVerifiedBlockNumber` (init -1), `endedBlocks`, `blocksWithHeadersOnly`, `streamingBlocks`
(block -> owning pipeline), `activeStreams`, `storedBlockItems` (max 10 000 blocks), `endOfStreamConfig` (one-shot),
`sendingAcksEnabled`.

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Idle: header N, N - lastVerified > 1 / send BehindPublisher(lastVerified), drop request
    Idle --> Idle: header N, N in endedBlocks / send Ack(N) only
    Idle --> Idle: header N, other stream owns N / send SkipBlock(N)
    Idle --> Streaming: header N accepted / streamingBlocks[N]=this
    Streaming --> Streaming: items / stored unvalidated
    Streaming --> Streaming: same header again / ignored
    Streaming --> Idle: EndOfBlock(N) from owner / endedBlocks+=N, lastVerified=max, Ack(N) to ALL streams
    Streaming --> Idle: onError / ResendBlock(N) to one random other stream
    Idle --> Idle: any request while endOfStreamConfig set / send EndOfStream(code, block), request dropped
    Idle --> Idle: EndStream from CN / stream removed from tracking
```

Per-request logic (`:551-737`):

1. If a one-shot `EndOfStreamConfig` is set, send that `EndOfStream` and return. The reply pipeline is never
   completed by the simulator; the CN must close.
2. `EndStream` from CN: remove stream; codes and `earliest/latest` block numbers are not inspected.
3. `BlockItems`: for each header apply the rules in the diagram (`:568-645`). Proofs are only logged (`:646-675`);
   no hash, signature, ordering, or size validation.
4. `EndOfBlock`: only from the owning stream; marks the block "verified" and broadcasts `BlockAcknowledgement` with
   `block_number` only (no `block_root_hash`) to every active stream (`:684-732,1253-1283`).
5. `AcknowledgeOnly` requests are not handled at all (no branch).
6. `onSubscribe` requests `Long.MAX_VALUE` (`:754-756`): the simulator never applies read-side back pressure.

Status service (`:503-520`): `firstAvailableBlock = lastAvailableBlock = lastVerified`,
`nextExpectedBlock = lastVerified + 1` (or -1 when nothing verified).

---

## 4. Simulator vs real BN publisher: divergences that matter

Real BN defaults are from `BN:pub/PublisherConfig.java:45-58` (`@ConfigData("producer")`) and
`BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:40-50`.

| Aspect | Real BN (`PublisherHandler` / `LiveStreamPublisherManager`) | Simulator | Consequence for tests |
|---|---|---|---|
| When an ack is sent | After verification and persistence (`handlePersisted`, `BN:pub/LiveStreamPublisherManager.java:586`); carries `block_root_hash` | Immediately on `EndOfBlock`; no root hash | Ack latency, verification failure and persistence failure paths are never organic in sim tests |
| Proof / content validation | `BAD_BLOCK_PROOF` EndOfStream or resend on failed verification (`:478-553`) | none | CN can stream garbage to the simulator and pass |
| Read-side flow control | Per-handler budget 100 msgs / 10 ms, aggregate 1000 msgs / 10 ms; handler thread parks when budget is 0 (`BN:pub/PublisherHandler.java:228-241`); 15 consecutive exhausted intervals -> penalty pause 30 s x penaltyCount (`LiveStreamPublisherManager.java:1394-1480`) | `request(Long.MAX_VALUE)`, never pauses | CN send-timeout / TCP back-pressure behaviour under BN throttling is not exercised |
| Duplicate header (block <= lastPersisted) | within `duplicateBlockSkipWindow`=5: `SkipBlock` + Ack(latest); older: `EndOfStream(DUPLICATE_BLOCK)` (`:1112-1122`) | Ack(N) only, never Skip, never DUPLICATE_BLOCK | The real duplicate handling is only reachable with a real BN and a lagging CN; no test creates that |
| Header ahead of next expected | `BehindPublisher(lastPersisted)` and a `NextExpectedPublisherBlockNotification` to backfill (`PublisherHandler.java:1189-1198`) | `BehindPublisher(lastVerified)`; "catch up" is an instantaneous jump of `lastVerified` to a peer's value | Real catch-up timing (backfill) is not modelled; the test container has no backfill plugin |
| Two publishers race for a block | first header CAS wins ACCEPT, others SKIP (`resolveActionForHeader`) | same idea (`streamingBlocks`) | roughly equivalent |
| Publisher stalls mid-block | stall detection relative to later completed blocks (`checkForStalledHandlers`, `MaxFutureBlocksBeforeStalled`=3), `ResendBlock` to another publisher on `endOfBlock` | `ResendBlock` only on `onError` of the owning stream | Different trigger; CN `handleResendBlock` is reached only by injection in sim tests |
| Per-block size ceiling | cumulative bytes > `server.maxMessageSizeBytes` (default 131_072_000) -> `EndOfStream(INVALID_REQUEST)` (`PublisherHandler.java:818-824`) | none; but a single gRPC message > 4 MiB is rejected by PBJ | Simulator rejects messages the real BN (125 MB) and CN hard limit (`blockNode.defaultMessageHardLimitBytes`=131_072_000, `CN:cfg/BlockNodeConnectionConfig.java`) allow; its comment "Default values of the actual block node" (`:80-81`) is stale |
| `AcknowledgeOnly` | cancels in-progress block, immediate ack if `<= latest` (`PublisherHandler.java:484-524`) | ignored | Observer connections against a simulator only get acks via the broadcast |
| `EndStream` from CN | validated (`isEndStreamRequestValid`), RESET/TIMEOUT/ERROR/TOO_FAR_BEHIND handled separately | ignored | CN's `earliest/latest` numbers in `EndStream` are never checked by any test |
| After sending `EndOfStream` | handler shut down, stream completed after `shutdownDelayMillis`=500 | stream left open | "BN closes first" ordering only happens with a real BN |
| Graceful shutdown | `EndOfStream(SUCCESS)` to every publisher then `onComplete` (`LiveStreamPublisherManager.java:397-408`) | sockets closed | covered only implicitly in real-container tests |
| Restart | block store and `lastPersisted` survive (if state kept) | received set wiped; only `lastVerified` optionally kept | contiguity assertions after a sim restart only cover blocks since restart |
| Status API | plugin `server-status`, `nextExpectedBlock` from `applicationState.updateExpectedBlock` (-1 below `earliestManagedBlock`) | `lastVerified+1` | selection logic `isBlockNodeWithinRange` (`CN:app-main/BlockNodeConnectionManager.java:1357-1407`) sees simpler values |

---

## 5. CN defaults the tests should be read against

`CN:cfg/BlockStreamConfig.java`: `streamMode=BLOCKS`, `writerMode=FILE_AND_GRPC`, `blockPeriod=2s`,
`maxBlockSizeBytes=20971520`.

`CN:cfg/BlockBufferConfig.java` (`blockStream.buffer.*`): `maxBlocks=150`, `maxBytes=15g`, `workerInterval=1s`,
`actionStageThreshold=50.0`, `actionGracePeriod=20s` (not read by any production code; only set in
`CN:app-test/BlockBufferServiceTest.java:1408,2272,2377`), `recoveryThreshold=85.0`,
`isBufferPersistenceEnabled=true`, `ackedBlocksToRetain=10`, `maxInProgressBlocks=5`, `minAcksRequiredPerBlock=1`,
`disconnectedBlockNodeAckExpirationSeconds=60`.

`CN:cfg/BlockNodeConnectionConfig.java` (`blockNode.*`): `maxEndOfStreamsAllowed=5` per `endOfStreamTimeFrame=30s`;
`maxBehindPublishersAllowed=3` per `behindPublisherTimeFrame=30s`, `behindPublisherIgnorePeriod=5s`;
`streamResetPeriod=24h` +/- `streamResetPeriodJitter=30m`; `highLatencyThreshold=30s`,
`highLatencyEventsBeforeSwitching=5`; `grpcOverallTimeout=30s`; `connectionWorkerSleepDuration=10ms`;
`maxRequestDelay=100ms`; `connectionManagementTimeout=3s`; `blockNodeStatusTimeout=1s`;
`defaultMessageHardLimitBytes=131072000` (soft limit default 2 MiB, `CN:app-main/config/BlockNodeConfiguration.java:17`);
`connectionMonitorCheckIntervalMillis=200`; `connectionStallThresholdMillis=500`; `globalCoolDownSeconds=10`,
`basicNodeCoolDownSeconds=15`, `extendedNodeCoolDownSeconds=30`; `wantedBlockExpirationMillis=2000`;
`operationTimeout.{baseMillis=2000, microsPerKilobyte=250, maxMillis=30000, maxTimeoutsPerWindow=3,
timeoutWindowDuration=60s}`; `grpcCompressionType=ZSTD`; `maxObserverIdleSeconds=30`;
`idealObserversCoolDownSeconds=30`.

Behavioural facts that determine what a test can observe:

- Back pressure exists only when `streamMode==BLOCKS && writerMode==GRPC`
  (`CN:app-main/BlockStreamingBase.java:78-81`). With the default `FILE_AND_GRPC` a full buffer prunes unacknowledged
  blocks instead (`CN:app-main/BlockBufferService.java:962-975`).
- High-latency detection runs only when an ack arrives (`CN:app-main/BlockNodeStreamingConnection.java:204-234`).
- The stall check only logs a warning (`CN:app-main/BlockNodeConnectionManager.java:864-885`).
- A BN whose `nextExpectedBlock` is older than the CN's earliest buffered block is not selected and is cooled down
  (`BlockNodeConnectionManager.java:1386-1396`).
- Send timeout: 3 timeouts within 60 s close the connection with `CloseReason.TIMEOUT`
  (`CN:app-main/BlockNodePublisherConnection.java:700-770`); before that the worker resets to the start of the block
  and re-sends it on the same stream (`BlockNodeStreamingConnection.java:885-890,1155-1168`).
- Buffer persistence happens only from `WriteStateToDiskListener`
  (`CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/state/listeners/WriteStateToDiskListener.java:61`).

---

## 6. Unit test inventory (`CN:app-test/`)

All collaborators are mocked unless stated. Scenario names are the test method names with the `test` prefix dropped.

**`BlockNodeStreamingConnectionTest` (1627 lines)** - response handling and worker loop against a mocked `GrpcCall`:

- Acks: not streaming; older/newer/equal to streaming and producing block; high latency -> switch
  (`BLOCK_NODE_HIGH_LATENCY`, sends `EndStream.TIMEOUT`).
- EndOfStream: each code (parameterised: `TIMEOUT, DUPLICATE_BLOCK, BAD_BLOCK_PROOF, INVALID_REQUEST` -> transient
  close; others -> `END_STREAM_RECEIVED`); rate limit exceeded -> `TOO_MANY_END_STREAM_RESPONSES`.
- BehindPublisher: block exists; not in buffer -> `TOO_FAR_BEHIND`; in-range-but-missing -> `ERROR`;
  `Long.MAX_VALUE` -> block 0; rate limit -> `RESET`; ignore-period cases.
- SkipBlock: same as streaming block; older block ignored.
- ResendBlock: exists; missing -> `TOO_FAR_BEHIND` / `ERROR`.
- Unknown response; response after close.
- Worker: initial block selection, no block, no items, block jump, soft-limit packing, two consecutive items between
  soft and hard limit, huge items, node too far behind.

**`BlockNodeStreamingConnectionComponentTest` (1884 lines)** - real worker thread + real `BlockState`, mocked gRPC:
worker lifecycle; max message size from protocol config; multi-item request exceeding soft limit (incl. many small
items, one too-big item); single item exceeding hard limit (fatal close); multiple blocks; close at block boundary
with/without active block; interrupt during send / during `onComplete`; `sendRequests_tooManyTimeouts` (3 simulated
10 s stalls -> `CloseReason.TIMEOUT`, `:1497-1600`).

**`BlockNodePublisherConnectionTest` (1258 lines)** - `initialize` (success, exists, timeout, interrupt, execution
exception); state transitions and downgrade; `close` in every state incl. races, `onComplete` timeout, executor
shutdown; `sendRequest` (not active, pipeline null, error while active/not active, timeout first failure, execution
exception); `onError` in each state incl. `GrpcException`; `onComplete` with/without close in progress;
`clientEndStreamReceived`; `onSubscribe`.

**`BlockNodeObservingConnectionTest`** - ack handling (updating, non-updating, old); worker start; `AcknowledgeOnly`
loop (no blocks, no new blocks, send failures, multiple requests); idle detection (`IDLE_RECEIVE`).

**`BlockNodeServiceConnectionTest`** - status client create/close incl. concurrent miss; `initialize`
timeout/interrupt/error; `getBlockNodeStatus` success/not active/timeout/interrupt/error.

**`BlockNodeConnectionManagerTest` (3912 lines, heavy reflection: 65 `MethodHandle`/reflection uses)** - predicates
(`isActiveConnectionAutoReset`, `isHigherPriorityNodeAvailable`, `isBufferUnhealthy` x7, `isConfigUpdated` x4,
`isMissingActiveConnection`); notifications; `findAvailableNode` x9; status fetch tasks x10;
`getNextPriorityBlockNode` x4; `isBlockNodeWithinRange` x5; `selectNewBlockNode` x8 (global cool-down with/without
force, no candidates, fail-over to lower priority on initialize failure, higher priority required, wanted block from
status); `updateConnectionIfNeeded` for each single change mask; start/shutdown; monitor back-off on failed check;
observer management x20 (min/ideal counts, pruning, cool-down between attempts).

**`BlockNodeTest` (1196 lines)** - per-node registry: multiple connections, history limits, close/terminate,
cool-down types (basic/extended/none, service failure, out-of-range), candidate predicates, wanted block expiry.

**`BlockNodeStatsTest`** - EndOfStream and BehindPublisher windows, high-latency consecutive counting, ignore period,
proof timestamp pruning.

**`BlockBufferServiceTest` (3884 lines)** - ack bookkeeping (mixed, out-of-order, duplicate origin, multi-ack,
disconnected-node ack expiry x5); open/close/add; pruning and `ackedBlocksToRetain` x4; back pressure
(`testBufferBackpressure`, prune-instead with `FILE_AND_GRPC`, none when not BLOCKS); `checkBuffer` transition matrix
(3x3 stages + recovery); disk load/persist (incl. invalid block on disk, restore failure, concurrent persist);
`maxBytes` parsing and byte-based saturation; too many in-progress blocks; all "streaming disabled" no-ops.

**`BlockBufferRestartIntegrationTest`** - persist/restore across a simulated restart; start-up with a full buffer
requires an ack; BN catch-up after restart. Uses a mocked connection manager and scheduled executor.

**`BlockBufferIOTest`, `BlockStateTest`, `BlockItemTypeFromBytesTest`** - on-disk format, unknown-field rejection,
block item typing, delay checks.

**`PublishStreamRequestBytesWireCompatTest`, `BlockBytesWireCompatTest`** - CN's hand-rolled `*Bytes` request types
serialise identically to the generated upstream protobufs and the oneof arms match.

**`BlockNodeClientFactoryTest`, `config/*Test`, `BlockNodeConfigServiceTest`** - plaintext/TLS per API, pinned
SHA-384 trust manager, Helidon HTTP/gRPC option parsing (ping, flow-control timeout, window sizes are parsed, not
exercised), `block-nodes.json` load/parse failures, duplicate entries, file-watcher create/update/delete/errors.

**`GrpcBlockItemWriterTest`, `FileAndGrpcBlockItemWriterTest`, `FileBlockItemWriterTest`,
`GrpcBlockItemWriterBufferIntegrationTest`** - writer plumbing and ISS artifact flush.

**Logging/metrics/obs tests** - `*LoggingTest`, `BlockStreamMetricsExportTest`, `obs/*`, `ConnectionIdTest`,
`StreamingConnectionStatisticsTest`, `CommonFailureTypeTest`, `BlockStreamingUtilsTest`.

Style notes: no property-based, model-based, or randomised interleaving tests (no jqwik/jcstress/`@RepeatedTest`);
39 `Thread.sleep` calls; concurrency is tested by one case (`testConcurrentPersistDoesNotLoseBlocks`). No unit test
starts a real HTTP/2 server.

---

## 7. HAPI suite inventory

All in `CN:tc/suites/blocknode/`. "CN x BN" = consensus nodes x block nodes. Unless a row lists overrides, the task's
defaults apply (stream mode BLOCKS, writer `FILE_AND_GRPC`).

### `BlockNodeSuite` (real BN)

| # | Test | Topology | Overrides | What is asserted |
|---|---|---|---|---|
| 1 | `node0StreamingHappyPath` | 1 x 1 | - | 20 blocks; ~25 "bad" log lines absent on node 0; `END_OF_BLOCK` sent; no SkipBlock |
| 2 | `allP0NodesStreamingHappyPath` | 4 x 4, all priority 0 | `blockNodeStatusTimeout=10s`, `basicNodeCoolDownSeconds=1` | 5 blocks; same absence list on node 0 |
| 3 | `multipleCnsWithMultiAck` | 3 x 3, rotated priorities | + `minAcksRequiredPerBlock=3`, `maxObserverIdleSeconds=10` | 20 blocks; `ACKNOWLEDGE_ONLY` request seen |
| 4 | `mutliAckWithRollingBlockNodes` | 4 x 4, rotated priorities | `minAcksRequiredPerBlock=2`, `maxBlocks=150`, `ackedBlocksToRetain=125`, `writerMode=GRPC`, `tss.forceMockSignatures=false` | six phases: stop BN0, BN1, BN2 (expect `PendingAck: 10`), restart BN2 then BN1, BN0; `PendingAck: 0` after each recovery; node 0 logs only |

### `BlockNodeSimSuite` (simulator, 1 CN)

| # | Test | BNs | Overrides | Scenario |
|---|---|---|---|---|
| 1 | `node0StreamingBlockNodeConnectionDropsTrickle` | 4 (pri 0-3, 1-3 `catchUpFromPeers`) | `maxBlocks=75`, `ackedBlocksToRetain=35` | kill pri 0, 1, 2 in turn -> fail-over each within the log window; restart pri 1 -> `HIGHER_PRIORITY_FOUND` switch at block boundary; kill pri 1 again |
| 2 | `testProactiveBlockBufferAction` | 2 | `maxBlocks=30`, `forcedSwitchRescheduleDelay=30s` | acks disabled on BN0 -> "ByBlockCount: 50.0%" -> `buffer-unhealthy` switch to BN1 -> saturation back to 0 % |
| 3 | `testBlockBufferDurability` | 1 | `maxBlocks=60`, persistence on, `streamResetPeriod=20s` | BN down until action stage, BN up, saturation back to 0 %. Comment at `:243-245` states the restart + persisted saturated buffer flow is not tested because the node stalls in CHECKING |
| 4 | `publisherHandshakeResponses` | 1 | `maxEndOfStreamsAllowed=50`, cool-downs 0/1/1 | inject ResendBlock, BehindPublisher, SkipBlock, then EndOfStream with DUPLICATE_BLOCK, BAD_BLOCK_PROOF, PERSISTENCE_FAILED, TIMEOUT, INVALID_REQUEST, ERROR, SUCCESS; final contiguity check on the simulator's received set |
| 5 | `publisherHandshakeTooFarBehind` | 1 | `maxBlocks=15`, cool-downs 0/1/1 | BehindPublisher(0) and ResendBlock(0) after pruning -> `EndStream(TOO_FAR_BEHIND)` |
| 6 | `publisherHandshakeRapidReconnectStress` | 2 | cool-downs 0/1/1 | 30 cycles stop/start BN0 one block apart; progress + contiguity since last restart |
| 7 | `publisherHandshakeHighLatencySwitch` | 2 (BN0 `highLatency`) | `highLatencyThreshold=1s`, `highLatencyEventsBeforeSwitching=3`, cool-downs 0/1/1 | switch to BN1 after 3 slow acks |

### `BlockNodeBackPressureSuite` (real BN)

| # | Test | Topology | Overrides | Scenario |
|---|---|---|---|---|
| 1 | `noBackPressureWhenBlocksAndFileAndGrpc` | 1 x 1 | `maxBlocks=15` | BN down, 20 more blocks produced, "Block buffer has become unhealthy", no back pressure. BN is never restarted |
| 2 | `testBlockBufferBackPressure` | 1 x 1 | `maxBlocks=15`, `writerMode=GRPC` | BN down -> back pressure -> platform CHECKING -> BN up -> recovery -> ACTIVE |
| 3 | `backPressureAllNodesCheckingScenario` | 4 x 4, one dedicated BN per CN | `maxBlocks=5`, `writerMode=GRPC` | BN0 down -> node 0 CHECKING -> up -> ACTIVE; BN0+BN1 down -> all nodes CHECKING/BEHIND -> up -> all ACTIVE |
| 4 | `aggressivePruneHealthyPathDoesNotEngageBackpressure` | 1 x 1 | `maxBlocks=50`, `ackedBlocksToRetain=3`, `writerMode=GRPC` | no back pressure in 15 blocks |

### Others

- `BlockNodeSoftwareUpgradeSuite.multiUpgradeGrpcWriterTss` (4 x 1 real, `writerMode=GRPC`, persistence on, real TSS):
  three consecutive CN "fake upgrades" (config version bump); after each, node 0 reselects the BN and receives an ack.
  The BN version and the protobufs do not change.
- `NodeDeathReconnectBlockNodeSuite`: (1) 4 x 1 real, default config: stop node 2, traffic, restart, wait ACTIVE, no
  `ERROR` in node 0 hgcaa log; (2) 2 x 1 real, `maxBlocks=15`, `writerMode=GRPC`, cutover on, persistence on: stop
  all CNs, restart, expect `END_OF_BLOCK` sent within 20 s and no ERROR.
- `BlockNodeTlsSuite` (simulator, self-signed cert, SHA-384 pin): publish-only TLS; all-API TLS; status-only TLS;
  TLS on one of two BNs with fail-over to plaintext; mismatched fingerprint rejected and fail-over; unpinned TLS
  rejects self-signed cert.
- `WrbStreamingSuite` (simulator, `streamMode=BOTH`): record-file items are streamed when
  `streamWrappedRecordBlocks=true`, absent when false.
- `suites/misc/IssGrpcBufferStagingTest`, `IssStagingUploadRoundTripTest` (tag `ISS_GRPC`, simulator with acks
  disabled): ISS artifact capture from the buffer.

### Message flow actually exercised end to end by the suites

```mermaid
sequenceDiagram
    participant CN as CN (subprocess)
    participant BN as BN (sim or container)
    CN->>BN: serverStatus (service port)
    BN-->>CN: nextExpectedBlock
    CN->>BN: publishBlockStream: BlockItems(header..), BlockItems(..proof), EndOfBlock(N)
    BN-->>CN: BlockAcknowledgement(N)
    Note over CN,BN: Fault paths exercised
    BN--xCN: process stop (FIN/RST, or EndOfStream SUCCESS from a real BN)
    CN->>BN: reconnect after cool-down, resume at nextExpectedBlock
    BN-->>CN: injected EndOfStream / Skip / Resend / Behind (simulator only)
    Note over CN,BN: Never exercised
    BN--xCN: silent packet drop, half-open socket, loss, throttled reads, real verification failure
```

---

## 8. Performance and longevity workflows

- `CN:wf/831`, `833`, `835`, `875`: Solo on a K8s cluster, `NUM_OF_BLOCK_NODES: 3`, BN image built from the BN repo
  ref, chart values `CN:wf/support/citr/block-node-values.yaml`: 8 CPU / 54 Gi, plugins include `backfill`, peers as
  backfill sources, `SERVER_MAX_MESSAGE_SIZE_BYTES=300000000` (2.3x the BN default), 48-52 G heap.
- `blockNodeClean.sh` deletes `*.blk*` files older than 59 minutes from the BN live directory every hour during
  831/832 runs, i.e. the BN's recent store is mutated underneath it.
- 833 (single-day longevity) has `enable-chaos` (default true): static `tc netem` on every CN and BN pod towards the
  other pods: from BN `delay 42ms reorder 0.1% 25%`, from CN `delay 21ms 5ms distribution normal reorder 0.1% 25%`,
  on a 10 gbit HTB class (`:110-112,738-786`). No loss, no rate limit, no partition, no change over time.
- No workflow kills, pauses, or partitions a BN during load.

---

## 9. Coverage matrix: CN failure path -> strongest test that reaches it

| CN path (production location) | Unit (mock) | Sim HAPI | Real-BN HAPI |
|---|---|---|---|
| Clean BN stop -> `onError`/`onComplete` -> `CONNECTION_ERROR` -> reselect | yes | yes (Sim 1, 6) | yes (Suite 4, BackPressure 2-3) |
| EndOfStream each code | yes | injected (Sim 4) | only `SUCCESS` implicitly on container stop |
| `TOO_MANY_END_STREAM_RESPONSES` (5 / 30 s -> extended cool-down 30 s) | yes | no (test raises limit to 50) | no |
| BehindPublisher in range / too far | yes | injected (Sim 4, 5) | not asserted |
| `maxBehindPublishersAllowed` -> `EndStream.RESET` | yes | no | no |
| SkipBlock | yes | injected, outcome not asserted | possible in Suite 2, not asserted |
| ResendBlock | yes | injected | no |
| High latency switch | yes | yes with 1 s threshold (Sim 7) | no |
| Ack never arrives, socket healthy -> buffer action stage -> switch | predicate only | yes with `maxBlocks=30` (Sim 2) | no |
| Send timeout -> same-stream block retry -> `TIMEOUT` close | yes (mocked stall) | no | no |
| Stalled worker heartbeat (`connectionStallThresholdMillis`) | n/a (log only) | no | no |
| Soft/hard message limits, oversize item fatal close | yes | no (sim limit 4 MiB) | no |
| Back pressure engage/release (`writerMode=GRPC`) | yes | no | yes (BackPressure 2-3) |
| Prune unacked blocks (`FILE_AND_GRPC`) and later BN recovery | prune only | no | prune only (BackPressure 1); recovery not tested |
| Buffer persistence across CN restart | yes | partial (Sim 3, restart path skipped) | yes (Upgrade, NodeDeath 2) |
| Multi-ack / observers | yes | no | yes (Suite 3-4) |
| Priority fail-over and fail-back | yes | yes (Sim 1) | no |
| `PERIODIC_RESET` (24 h +/- 30 m) | predicate | config set to 20 s in Sim 3 but not asserted | no |
| `block-nodes.json` hot reload (`CONFIG_UPDATE`) | yes | no | no |
| TLS | config/factory | yes (6 cases, pinned self-signed) | no |
| HTTP/2 ping / flow-control options | parse only | no | no |
| CN <-> BN version skew | wire-compat of request types | no | 906 dispatch-only matrix |
| BN-side flow control / penalty pause | n/a | n/a | defaults active, never triggered deliberately |
| > 4 CNs per BN, > 4 BNs per CN | n/a | no | no |
