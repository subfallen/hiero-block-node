# X-SECURITY: security and denial-of-service surface of the CN -> BN publish protocol

Scope: who may open a publish stream, what an untrusted publisher can do to a BN (and through the BN to
honest CNs), and what an untrusted / compromised BN (or an on-path attacker) can do to a CN.
BN HEAD 232ca055, CN HEAD 5c0d5a8c. Citations are `BN:path:line` / `CN:path:line`.

Path abbreviations used below:

- `BN:pub/` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`
- `BN:app/` = `BN:block-node/app/src/main/java/org/hiero/block/node/app/`
- `BN:cfg/` = `BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/`
- `BN:ver/` = `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/`
- `CN:str/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:cfgd/` = `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`

Caveat on third-party code: the PBJ gRPC server behaviour (`PbjProtocolHandler`, `GrpcCompression`) was read from the
PBJ **0.14.0** sources jar in the local Gradle cache. The BN build pins PBJ **0.16.4**
(`BN:settings.gradle.kts:6`), whose sources were not available locally. Claims that depend on PBJ internals are marked
**[PBJ 0.14.0]** and should be re-confirmed against 0.16.4.

---

## 1. Trust model as implemented (not as documented)

| Question | Answer in code | Evidence |
|---|---|---|
| Who may open `publishBlockStream`? | Anyone who can reach the TCP port. No identity is extracted or checked. | `StreamPublisherPlugin.open` creates a handler for every stream, `BN:pub/StreamPublisherPlugin.java:145-168,210-213`; `LiveStreamPublisherManager.addHandler` has no admission test, `BN:pub/LiveStreamPublisherManager.java:227-248` |
| TLS / mTLS on the BN | None in process. `WebServerConfig` is built with HTTP/2 + PBJ protocol configs only; no `tls(...)`. | `BN:app/ServiceBuilderImpl.java:346-416`; ops doc states h2c on every port, `BN:docs/block-node/operations/network-ports-and-protocols.md:17,31` |
| IP allowlist | None in the application. Helm exposes `loadBalancer.loadBalancerSourceRanges: []` ("leave empty to allow all"), service type `ClusterIP` by default, LB disabled by default. | `BN:charts/block-node-server/values.yaml:45-64` |
| Per-client throttling on publish | Explicitly exempt. `StreamPublisherPlugin implements ThrottleExempt`; the GCRA / per-remote-address throttle (`ThrottledServiceInterface`) is not applied. | `BN:pub/StreamPublisherPlugin.java:47-51`; `BN:app/ServiceBuilderImpl.java:135-156` |
| Known publishers | The BN derives a `knownPublishers` endpoint set from the address book, but it is read only by the health `statusz` handler. It is never consulted on stream open. | `BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:147,341,576-594`; `BN:block-node/health/src/main/java/org/hiero/block/node/health/InboundStatusHandler.java:42-45` |
| Documented stance | "There is no built-in authentication mechanism, and there are no plans to add any... trust is in the data, not in the node." TLS upstream on the publish port is "Not currently supported". | `BN:docs/block-node/faq/operator-faq.md:116-145` |
| How does the CN authenticate the BN? | Optional per-endpoint TLS in `block-nodes.json` (`streaming_tls`, `service_tls`). Absent => plaintext (`BlockNodeTlsConfiguration.DISABLED`). When enabled: platform trust store + hostname, or a pinned SHA-384 leaf fingerprint (then hostname check is disabled). Server auth only; the CN never presents a client certificate or any credential. | `CN:str/config/BlockNodeTlsConfiguration.java:22-33,90-103,150-160`; `CN:str/BlockNodeClientFactory.java:82-103`; `CN:hapi/hapi/src/main/proto/network/block_node_connections.proto:116,136,148` |
| Does the CN verify what a BN tells it? | No. `BlockAcknowledgement.block_root_hash` is never read on the CN; the acknowledged number is not bounded by what the CN produced or sent. | `CN:str/BlockNodeStreamingConnection.java:204-207,278-320`; `CN:str/BlockBufferService.java:531-550,614-643` (no `blockRootHash` reference anywhere under `CN:str/`) |

The "trust is in the data" argument covers **integrity of stored blocks** (a block is persisted only after proof
verification, `BN:block-node/blocks-file-recent/.../BlockFileRecentPlugin.java:314-320`). It does not cover
**liveness**: every control decision the BN makes before the proof arrives (slot assignment, skip, behind, resend,
end-of-stream to *other* publishers, flow-control budgets, memory allocation) is driven by unauthenticated input.

---

## 2. BN ingress pipeline and where limits apply

```mermaid
sequenceDiagram
    participant P as Publisher (any TCP peer)
    participant H as Helidon HTTP/2 conn thread
    participant PBJ as PbjProtocolHandler
    participant PH as PublisherHandler (1 per stream)
    participant M as LiveStreamPublisherManager
    participant F as MessagingForwarderTask (1 virtual thread)
    participant R as Block-items ring (facility-messaging)
    participant V as Verification session
    participant S as Subscriber sessions (live)
    participant ST as blocks-file-recent

    P->>H: HEADERS (POST /...BlockStreamPublishService/publishBlockStream)
    H->>PBJ: init() -> service.open()
    PBJ->>M: addHandler() (no admission check)
    P->>H: DATA: 5-byte gRPC prefix (flag, length)
    Note over PBJ: length <= server.maxMessageSizeBytes (125 MB)<br/>then `new byte[length]` immediately [PBJ 0.14.0]
    P->>H: DATA: message bytes
    PBJ->>PH: onNext(parsed PublishStreamRequestUnparsed) on the conn thread
    Note over PH: while (messageBudget <= 0) parkNanos(10 ms)  -- parks the HTTP/2 connection thread
    PH->>M: getActionForBlock(header.number)
    M-->>PH: ACCEPT / SKIP / SKIP_AND_ACK / SEND_BEHIND / END_DUPLICATE / END_ERROR
    PH->>M: registerQueueForBlock (ACCEPT + header) ; queue.offer(itemSet)
    F->>R: sendBlockItems(batch) for the lowest in-flight block only
    R->>V: handleBlockItemsReceived (hash as items arrive)
    R->>S: handleBlockItemsReceived (forwarded BEFORE verification)
    V-->>M: VerificationNotification(success | failureType)
    V-->>ST: on success only -> write block -> PersistedNotification
    ST-->>M: handlePersisted -> acks fan out to every handler
```

### 2.1 Limits that exist (with defaults)

| Limit | Default | Where | What it actually bounds |
|---|---|---|---|
| `server.maxMessageSizeBytes` | 131,072,000 (125 MB), min 1 MiB, max 1.5 GiB | `BN:cfg/ServerConfig.java:40` | Max single gRPC message **and** (reused) max cumulative bytes per block per handler (`PublisherHandler.maxTotalBlockBytes`, `BN:pub/PublisherHandler.java:185,816-824`) |
| `server.maxTcpConnections` | 1000 | `BN:cfg/ServerConfig.java:45` | TCP connections per listener; not per peer |
| `server.http2.maxConcurrentStreams` | 100 | `BN:cfg/WebServerHttp2Config.java` | Streams per connection => up to 100 publisher handlers per TCP connection |
| `server.http2.initialWindowSize` / `maxFrameSize` | 8,388,608 / 8,388,608 | same | HTTP/2 flow-control window per stream |
| `server.http2.maxRapidResets` / `rapidResetCheckPeriod` | 50 / 10 s | same | Rapid-reset protection |
| `server.idleConnectionTimeoutMinutes` | 120 | `BN:cfg/ServerConfig.java:47` | Helidon idle reaper |
| `producer.perHandlerMessageBudget` | 100 messages per interval | `BN:pub/PublisherConfig.java:53` | `onNext` calls per handler per refresh interval. Counts messages, not bytes. |
| `producer.totalMessageBudgetPerInterval` | 1000 | `BN:pub/PublisherConfig.java:54` | Aggregate across all handlers (see 4.2: latches) |
| `producer.flowControlRefreshIntervalNanos` | 10,000,000 (10 ms) | `BN:pub/PublisherConfig.java:55` | Refresh cadence |
| `producer.consecutiveFullBudgetIntervalsForPenalty` | 15 | `BN:pub/PublisherConfig.java:56` | 15 consecutive exhausted intervals (150 ms) => penalty |
| `producer.penaltyDurationSeconds` | 30 (x penalty count) | `BN:pub/PublisherConfig.java:57` | Handler parked for 30 s, 60 s, 90 s ... |
| `producer.penaltyResetIntervalSeconds` | 3600 | `BN:pub/PublisherConfig.java:58` | Tumbling reset of penalty counts |
| `producer.MaxFutureBlocksBeforeStalled` | 3 (min 3, max 50) | `BN:pub/PublisherConfig.java:51` | Stall detection distance, in **completed blocks**, not time |
| `producer.duplicateBlockSkipWindow` | 5 | `BN:pub/PublisherConfig.java:59` | SKIP_AND_ACK vs END_DUPLICATE |
| `producer.staleResendPruneBuffer` | 100 | `BN:pub/PublisherConfig.java:52` | Resend entries older than this are dropped |
| `producer.publisherUnavailabilityTimeout` | 300 s | `BN:pub/PublisherConfig.java:50` | Only fires when **zero** handlers are connected |
| `producer.batchForwardLimit` | Long.MAX_VALUE | `BN:pub/PublisherConfig.java:49` | Forwarder task lifetime |
| correlation-id header | truncated to 64 chars | `BN:pub/StreamPublisherPlugin.java:56,222-236` | Log-line growth |
| JVM heap (helm) | `-Xms10G -Xmx10G`, container limit 15 Gi | `BN:charts/block-node-server/values.yaml:101-104,208` | |

### 2.2 Limits that do not exist

- No authentication, no authorisation, no publisher identity, no per-peer connection or handler cap.
- No wall-clock timeout on a block slot. `checkForStalledHandlers` is called from exactly two places:
  `endOfBlock` (`BN:pub/LiveStreamPublisherManager.java:342`) and successful `handlePersisted` (`:592`). If no block
  completes and nothing is persisted, a claimed slot is held for as long as the TCP connection lives.
- No bound on how far `nextUnstreamedBlockNumber` can be advanced by header-only claims
  (`resolveActionForHeader`, `BN:pub/LiveStreamPublisherManager.java:1220-1228`).
- No byte-rate limit. The budget is in `onNext` calls; one call may carry 125 MB.
- No global cap on bytes queued in `queueByBlockMap` across blocks/handlers (per block per handler: 125 MB).
- No reputation / ban after `EndOfStream`; a peer that was ended with TIMEOUT / BAD_BLOCK_PROOF / ERROR may
  reconnect immediately. Penalty state (`HandlerFlowState`) is keyed by handler id and discarded on removal
  (`BN:pub/LiveStreamPublisherManager.java:267`).
- No bound on decompressed size of a gzip-compressed message: `GzipGrpcTransformer.decompress` reads into an
  unbounded `ByteArrayOutputStream` and the size check is applied to the compressed length only **[PBJ 0.14.0]**.

---

## 3. BN per-header decision (the slot state machine)

State held by the manager (`BN:pub/LiveStreamPublisherManager.java:99-171`):
`lastPersistedBlockNumber` (= latest acked), `nextUnstreamedBlockNumber`, `queueByBlockMap` (block -> deque),
`activeStreamHandlerByBlock` (block -> handler that won ACCEPT), `blocksToResend`, `activeResendBlocks`,
`blockProofs`, `endBlocksReceived`, `lastForwardedBlockNumber`.

`getActionForHeader(n)` (`:1099-1130`):

```mermaid
stateDiagram-v2
    [*] --> Resend: n in blocksToResend
    Resend --> ACCEPT: this caller removed it (first wins)
    Resend --> SKIP: someone else removed it
    [*] --> Dup: n <= lastPersisted
    Dup --> SKIP_AND_ACK: lastPersisted - n <= 5
    Dup --> END_DUPLICATE: otherwise (EndOfStream DUPLICATE_BLOCK, handler shut down)
    [*] --> SKIP: lastPersisted < n < nextUnstreamed (someone else holds / held the slot)
    [*] --> Claim: n == nextUnstreamed
    Claim --> ACCEPT: CAS nextUnstreamed n -> n+1 succeeded (slot owned, no proof of anything required)
    Claim --> SKIP: lost CAS
    [*] --> SEND_BEHIND: n > nextUnstreamed (BehindPublisher(lastPersisted) + notifyBehindPublisher)
```

Slot release paths:

| Trigger | Code | Effect |
|---|---|---|
| Owner sends `EndOfBlock` | `endOfBlock`, `:327-351` | `endBlocksReceived.add`, slot leaves `activeStreamHandlerByBlock`; forwarder emits proof batch |
| Owner sends a different header / `AcknowledgeOnly` / `EndStream`, or its stream errors/completes mid-block | `blockIsEnding`, `:354-370` | queue removed; resend scheduled iff `lastPersisted < n < nextUnstreamed` |
| Another handler completes block `m > n + 3` | `checkForStalledHandlers`, `:848-854` | owner gets `EndOfStream(TIMEOUT)`, queue dropped, `scheduleResend(n)` |
| Block `n` persisted from another source (backfill) | `:843-847` | owner gets `EndOfStream(TIMEOUT)`, no resend |
| Verification failure / persistence failure | `handleVerification` `:478-491`, `handlePersisted` `:649-650` | see 4.1 |
| **Time passing** | none | nothing |

`nextUnstreamedBlockNumber` is published to application state on every change (`publishExpectedBlock`, `:1168-1170`)
and surfaces to any caller of `serverStatus` as `nextExpectedBlock`
(`BN:block-node/server-status/.../ServerStatusServicePlugin.java:103-117,334-347`). CNs use that value to choose a
BN (`CN:str/BlockNodeConnectionManager.java:406-436`).

---

## 4. What an unauthenticated publisher can make the BN do

### 4.1 Verification-failure policy maps publisher-controlled bytes to "end every publisher"

`resolveFailureAction` (`BN:pub/LiveStreamPublisherManager.java:535-561`):

| Failure type | Resend? | Stream scope | Code sent |
|---|---|---|---|
| `BAD_BLOCK_PROOF` | yes | END_SUPPLIER (only the handler with the block in `unacknowledgedStreamedBlocks`) | `BAD_BLOCK_PROOF` |
| `UNABLE_TO_PARSE`, `MISSING_MANDATORY_FIELD`, `MISSING_MANDATORY_ITEM`, `UNSUPPORTED_STREAM_FORMAT` | yes | none | - |
| `MISSING_VERIFICATION_DATA`, `UNKNOWN_ERROR`, `UNRECOGNIZED_PROOF_TYPE`, `UNSUPPORTED_HAPI_VERSION`, `UNSUPPORTED_ITEM_TYPE` | no | **END_ALL**: `endAllHandlersAndClearTracking` | `ERROR` to every handler |
| `CANCELLED` | yes | none | - |
| `CANCELLED_INCOMPLETE` | no | none | - |

How a publisher produces an END_ALL type, without a valid proof and without finishing the block (the hasher processes
items as they arrive and throws on the first failing item, `BN:ver/hasher/BlockHasher.java:190-196`):

- a `BlockItem` with no field set -> `UNKNOWN_ERROR` (`BN:ver/hasher/BlockHasher.java:337-339`)
- a `redacted_item` or `filtered_single_item` -> `UNSUPPORTED_ITEM_TYPE` (`:317`)
- an unknown field number below 20, or >= 20 with `field % 20` in {1, 2, 16, 17, 18} -> `UNSUPPORTED_ITEM_TYPE`
  (`:346-381`)
- a `SignedRecordFileProof` block with no `RECORD_FILE` item -> `MISSING_VERIFICATION_DATA`
  (`BN:ver/verifier/RecordFileSignedPayload.java:159`)

`handleVerification` acts when `!success && source == PUBLISHER && lastPersisted < n < nextUnstreamed`
(`BN:pub/LiveStreamPublisherManager.java:484-489`), which is true for any slot the sender itself just claimed.

`endAllHandlersAndClearTracking` (`:673-700`): sets `nextUnstreamed = n`, sends `EndOfStream(code)` to **all**
handlers in parallel and shuts them down, clears `blocksToResend`, `activeResendBlocks`, `blockProofs`,
`queueByBlockMap`, `endBlocksReceived`.

CN reaction to `EndOfStream(ERROR)`: `close(END_STREAM_RECEIVED)` => BASIC cool-down 15 s for that BN
(`CN:str/BlockNodeStreamingConnection.java:365-376`, `CN:str/CloseReason.java:39`,
`CN:cfgd/BlockNodeConnectionConfig.java` `basicNodeCoolDownSeconds=15`); more than 5 in 30 s => EXTENDED 30 s
(`maxEndOfStreamsAllowed=5`, `endOfStreamTimeFrame=30s`, `extendedNodeCoolDownSeconds=30`). While the CNs cool down,
the attacker has no competition for the next slot.

### 4.2 Flow control: aggregate budget is a latch

`refreshFlowControl` (`BN:pub/LiveStreamPublisherManager.java:1394-1484`), every 10 ms:

1. `consumed(h) = clamp(perHandlerBudget - budget(h), 0, perHandlerBudget)`; `totalConsumed = sum`.
2. If `totalConsumed >= totalBudget (1000)`: set every positive budget to 0 and **return without refilling**.
3. Otherwise refill each handler to 100 (or -1 if penalised).

After step 2 every handler has budget <= 0, so on the next tick each contributes `consumed = 100`. With `n` handlers
`totalConsumed = 100 n`. The aggregate limit can only trip when `100 n >= 1000`, i.e. `n >= 10`, and for any such `n`
it trips again on every subsequent tick. Budgets are never refilled again. A handler that receives one more message
enters `while (messageBudget.get() <= 0) parkNanos(...)` (`BN:pub/PublisherHandler.java:233-236`) on the Helidon
connection thread and never leaves; because that thread is also the one that would deliver `RST_STREAM` /
end-of-stream / socket close to the handler (`PbjProtocolHandler.data/rstStream` **[PBJ 0.14.0]**), the handler is
never removed from `handlers`, so `n` cannot fall. Handlers in penalty (-1) and in shutdown delay (`Long.MIN_VALUE`)
also count as 100 consumed. New handlers start at 100 (`PublisherHandler.java:186`) and are zeroed at the next tick.

The existing unit test only asserts that the aggregate path clears budgets and increments the metric; there is no test
that budgets recover (`BN:block-node/stream-publisher/src/test/java/.../LiveStreamPublisherManagerFlowControlTest.java:180-212`).

Trip condition: any 10 ms window in which the handlers' combined `onNext` count reaches 1000 (for example 10 handlers
each delivering 100 messages). Messages that are dropped (`first item is not BlockHeader`,
`PublisherHandler.java:575-584`) still count.

### 4.3 Memory

| Vector | Mechanism | Bound |
|---|---|---|
| gRPC length prefix | `entityBytes = new byte[(int) length]` as soon as the 4-byte length is read, before any payload **[PBJ 0.14.0]** | `maxMessageSizeBytes` (125 MB) per stream; 100 streams/conn; 1000 conns |
| gzip | decompressed size unbounded **[PBJ 0.14.0]** | none |
| Per-slot queue | `currentBlockQueue.offer(itemSet)` until cumulative > 125 MB (`PublisherHandler.java:816-830`) | 125 MB per claimed slot; number of claimable slots unbounded (section 3). Only the lowest in-flight block is drained by the forwarder (`MessagingForwarderTask.determineCurrentBlockNumber`, `LiveStreamPublisherManager.java:1609-1630`); the others sit on heap. |
| Verification session | `accumulatedBlockItems.addAll(...)` (`BN:ver/hasher/BlockHasher.java:190`) | holds the forwarded block until the session ends |
| Bad-block dump | `.blk` up to block size per `(blockNumber, failureType)`; `verification.dumpEnabled` default `false`, retention 7 days | `BN:ver/VerificationConfig.java`, `BN:ver/BadBlockDumper.java` |

### 4.4 Other state reachable from an unauthenticated stream

- Live subscribers receive publisher items before verification
  (`BN:block-node/stream-subscriber/.../BlockStreamSubscriberSession.java:1062-1073`; stated in
  `BN:docs/block-node/operations/network-ports-and-protocols.md` Notes). Whoever holds the lowest slot writes into
  every live subscriber's stream.
- `EndStream{TOO_FAR_BEHIND, latest_block_number = X}` with `X > lastPersisted` =>
  `NewestBlockKnownToNetworkNotification(X)` (`PublisherHandler.java:936-942`) => backfill schedules a LIVE_TAIL gap
  `[lastPersisted+1, X]` when backfill sources are configured
  (`BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:686-706`).
- `AcknowledgeOnly` gives any peer the BN's ack stream (information only) (`PublisherHandler.java:484-523`).
- Health/statusz HTTP (port 40983) returns known publishers, inbound partners and backfill source endpoints as JSON
  (`BN:block-node/health/.../InboundStatusHandler.java:40-50`); read-only. Metrics on 16007.

---

## 5. What a BN (or an on-path attacker on a plaintext link) can make a CN do

CN response dispatch: `BlockNodeStreamingConnection.onNext`, `CN:str/BlockNodeStreamingConnection.java:520-567`.

| BN message | CN handling | Bound / check | Abuse |
|---|---|---|---|
| `BlockAcknowledgement{n, hash}` | `acknowledgeBlocks(n, true)` -> `BlockBufferService.acknowledgeBlock(n, endpoint)`; with `minAcksRequiredPerBlock == 1` (default) goes straight to `highestAckedBlockNumber = max(cur, n)` | none: `n` is not compared with last produced / last sent; `hash` unused | One ack with a huge `n` permanently (monotonic max) marks every present and future block acked: pruning keeps only `ackedBlocksToRetain = 10` blocks, saturation never rises, `acknowledgedThroughFuture(freezeBlock)` completes (`CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/Hedera.java:1894`). Also sets `streamingBlockNumber = n + 1` on that connection (`:302-319`). |
| `EndOfStream{status, block_number}` | `acknowledgeBlocks(block_number, false)` then close; rate limit 5 per 30 s per BN -> EXTENDED cool-down | same lack of validation on `block_number` | Same forged-ack effect via EndOfStream |
| `SkipBlock{n}` | if `n == streamingBlockNumber` advance by one | no rate limit | BN can skip the CN through every block without storing any |
| `ResendBlock{n}` | `streamingBlockNumber.set(n)` if still buffered, else close (TOO_FAR_BEHIND / ERROR) | no rate limit, no "already acked by you" check | Endless re-streaming of the same block |
| `BehindPublisher{n}` | rate limited: ignore period 5 s, 3 per 30 s -> close with BASIC cool-down | yes | bounded |
| slow reads | `sendRequest` timeout = 2000 ms + 250 us/KB, cap 30 s; 3 timeouts per 60 s window closes (`operationTimeout.*`) | yes | bounded, but a BN reading just under the timeout is not detected by this path |
| never acking | high-latency evaluation runs only **when an ack arrives** (`:204-233`); otherwise the only detector is buffer saturation reaching `actionStageThreshold = 50%` of `maxBlocks = 150` (75 unacked blocks, about 150 s at 2 s blocks) plus `actionGracePeriod = 20 s` | indirect | A BN can hold a CN for minutes per engagement |

Consequence of unacked blocks depends on writer mode (`CN:str/BlockStreamingBase.java:79-82`):

- `blockStream.streamMode=BLOCKS` **and** `writerMode=GRPC`: back pressure is enabled; when the buffer saturates,
  `ensureNewBlocksPermitted()` blocks the handle thread (`CN:str/BlockBufferService.java:722-746`, called from
  `HandleWorkflow.java:319`) until space is reclaimed. No timeout.
- `writerMode=FILE_AND_GRPC` (the default, `CN:cfgd/BlockStreamConfig.java`): no back pressure; unacknowledged blocks
  are pruned from the buffer once it is over `maxBlocks`/`maxBytes` (`CN:str/BlockBufferService.java:958-982`). The
  block remains on local disk but is no longer streamable; BNs must obtain it another way.

---

## 6. Threading facts that matter for DoS reasoning

- One Helidon virtual thread per TCP connection drives all HTTP/2 frames of that connection and calls
  `PublisherHandler.onNext` synchronously **[PBJ 0.14.0]**. Parking in `onNext` therefore stalls every stream on the
  connection and all control frames.
- `handlePersisted` sends acks to all handlers via `parallelStream()` on the messaging notification thread and waits
  for all of them (`BN:pub/LiveStreamPublisherManager.java:628-632`); `replies.onNext` is a blocking socket write.
- A single `MessagingForwarderTask` virtual thread drains exactly one block at a time (`:1504-1639`).
- Flow-control refresh runs on the manager's scheduled executor (2 to 12 virtual threads, `:215-224`).
- CN: one worker thread per streaming connection (`bn-conn-worker-*`), responses arrive on the PBJ client thread;
  `connectionWorkerSleepDuration = 10 ms`, `maxRequestDelay = 100 ms`.

---

## 7. Invariants the code relies on that an adversary can break

1. "A handler that wins ACCEPT will finish the block or disconnect" - false for a silent peer; only another block
   completing releases the slot.
2. "At most a few handlers send at full rate at once" - the aggregate budget assumes this; once violated the limiter
   never recovers.
3. "A verification failure of type X is a Block Node fault" - several X are selectable by the bytes the publisher
   sends.
4. "An acknowledgement means the block is durably stored on that BN" (CN) - not checked in any way.
5. "`nextExpectedBlock` from `serverStatus` reflects BN progress" (CN selection) - it reflects header claims.
6. "Publishers are consensus nodes" - nothing enforces it; `knownPublishers` exists but is unused for admission.

---

## 8. Exploitability summary (public network, independently operated BNs)

| # | Attack | Attacker | Cost | Effect on one BN | Network effect if applied to every BN a CN lists |
|---|---|---|---|---|---|
| A | Poisoned item -> END_ALL (4.1) | anyone reaching publish port | 1 connection, ~100 bytes per round | every CN stream ended with ERROR each round; CNs cool down 15-30 s | no acks anywhere: GRPC mode => handle threads block; FILE_AND_GRPC => BN-side gaps |
| B | Aggregate budget latch (4.2) | anyone | 10 TCP connections (one stream each, so the handlers run on separate connection threads), 100 tiny messages each within one 10 ms tick | publish ingestion frozen until process restart | same |
| C | Slot squatting (3) | anyone | K streams sending one header each | no block completes; honest CNs get SKIP; no acks | same |
| D | Length-prefix / queue memory (4.3) | anyone | few KB | OOM / GC collapse | same |
| E | Forged ack (5) | BN operator, or on-path when plaintext | 1 message | n/a | CNs attached to that BN silently stop retaining blocks; freeze-ack wait satisfied falsely |
| F | Resend/skip/no-ack stalling (5) | BN operator | none | n/a | minutes of delay per CN per engagement |

Deployments that restrict the publish port to CN source addresses at L3/L4 remove A-D for outsiders but not for a
compromised or misbehaving CN host, and not E-F.
