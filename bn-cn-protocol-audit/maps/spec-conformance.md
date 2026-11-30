# Spec vs implementation conformance map: `publishBlockStream` (CN -> BN)

Scope: the wire spec (`block_stream_publish_service.proto`, `shared_message_types.proto`, `node_service.proto`), the
BN protocol design doc (`docs/design/communication-protocol/publish-block-stream.md`), the CN design docs
(`hedera-node/docs/design/app/blocks/*.md`), checked against production code on both sides.

Citations: `BN:` = hiero-block-node @ 232ca055, `CN:` = hiero-consensus-node @ 5c0d5a8c.
Short names used below:

| Short | Path |
|---|---|
| PH | BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java |
| LSPM | BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java |
| PC | BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherConfig.java |
| SPP | BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/StreamPublisherPlugin.java |
| PROTO | BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto |
| DOC | BN:docs/design/communication-protocol/publish-block-stream.md |
| SC | CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java |
| PUB | CN:.../streaming/BlockNodePublisherConnection.java |
| OBS | CN:.../streaming/BlockNodeObservingConnection.java |
| MGR | CN:.../streaming/BlockNodeConnectionManager.java |
| BBS | CN:.../streaming/BlockBufferService.java |
| BNC | CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java |

Not consulted: HIP-1056 / HIP-1081 / HIP-1137 text (no network fetch was made in this pass). Everything below is
from the two local repos. PBJ's `GrpcCall`/Helidon HTTP/2 internals are library code and were not read.

---

## 1. Where each side gets the protocol definition

- BN owns the proto. `PROTO` at HEAD is byte-identical to tag `v0.47.0` for the whole `block-node/api` directory
  (`git diff v0.47.0 HEAD -- protobuf-sources/src/main/proto/block-node/api` is empty).
- CN consumes the Maven artifact `org.hiero.block-node:protobuf-sources`, version read from
  `CN:.github/workflows/support/citr/.citr-env:8` (`block-node-version=v0.47.0`) by
  `CN:hiero-dependency-versions/build.gradle.kts:25-37,162`, and compiles it with PBJ in
  `CN:hapi/hapi/build.gradle.kts:21-36` (excluding `proof_service.proto`).
  So today there is **no schema drift** for the publish service. The pin is a CI env file, not a protocol version.
- CN does not send `PublishStreamRequest`. It sends a wire-compatible private mirror,
  `PublishStreamRequestBytes` (`CN:hapi/hapi/src/main/proto/blocks/publish_stream_request_bytes.proto`), whose
  `block_items` are `repeated bytes` (pre-serialized `BlockItem`s). Field numbers 1-4 of the oneof are hand-mirrored;
  the file itself says they "MUST stay name-for-name and number-for-number identical". Nothing enforces this at build
  time. `EndStreamBytes` and `AcknowledgeOnlyBytes` are redeclared; `BlockEnd` and `EndStream.Code` are reused.
- BN parses requests as `PublishStreamRequestUnparsed` (items stay as bytes) (`SPP:150-170`).
- There is **no version or capability exchange on the publish stream**. `BlockNodeService.serverStatusDetail`
  exposes `BlockNodeVersions.stream_proto_version` (node_service.proto), but the CN only ever calls `serverStatus`
  (`CN:.../streaming/BlockNodeServiceConnection.java:443`) and reads only `next_expected_block` (`:326-331`).

## 2. Transport facts

| Item | CN | BN |
|---|---|---|
| RPC | one bidi stream per connection, `publishBlockStream` | `Pipelines.bidiStreaming()` -> one `PublisherHandler` per stream (`SPP:162-169`, `LSPM:227-248`) |
| Identity | header `hiero-correlation-id` only (`CN:.../BlockNodeClientFactory.java:29,189-203`); optional TLS with server-cert SHA-384 pin (`block_node_connections.proto` `BlockNodeTlsConfig`); no client certificate | correlation id is only logged, truncated (`SPP:157-158,214-229`). No publisher authentication or node-id binding in the stream-publisher plugin. PROTO:527 says mTLS "SHOULD" be used |
| Compression | `blockNode.grpcCompressionType` default `ZSTD` (BNC) | whatever PBJ negotiates |
| Max message | soft 2 MiB default (`CN:.../config/BlockNodeConfiguration.java:17`), hard `blockNode.defaultMessageHardLimitBytes` = 131 072 000 | `server.maxMessageSizeBytes` = 131 072 000 (`BN:block-node/app-config/.../ServerConfig.java`), used both as per-message parse limit (`SPP:154,165`) **and as cumulative per-block byte ceiling** (`PH:185,816-824`) |
| Threads | 1 platform daemon worker thread per connection `bn-conn-worker-*` (`SC:149-155`), each send runs on a fresh virtual thread from `Executors::newVirtualThreadPerTaskExecutor` (`CN:.../blocks/BlockStreamModule.java:79-82`) and is awaited with a timeout (`PUB:561-568`); responses arrive on the PBJ client thread (`SC:520`) | one PBJ/Helidon thread per stream calls `onNext` (`PH:228`); one virtual-thread `MessagingForwarderTask` (`LSPM:1326-1334,1504`); a virtual scheduled pool of 2..12 threads (`LSPM:215-224`); acks are sent from the messaging notification thread via `parallelStream` (`LSPM:628-632`) |

## 3. Message-by-message conformance

### 3.1 Requests (CN -> BN)

| Spec element | Spec says | CN does | BN does | Mismatch |
|---|---|---|---|---|
| `block_items` (BlockItemSet) | >=1 item; one block per set; header first; proof last (PROTO:12-31, shared_message_types.proto:12-25) | Batches items of one block; flushes on proof/closed block, soft limit, or `maxRequestDelay` 100 ms (`SC:700-852`). Header is always item 0 of the first batch of a block | Empty set -> `EndOfStream(INVALID_REQUEST)` (`PH:422-423`). Only checks whether the **first** item is a header (`PH:533-538`). No check for header in the middle, proof not last, or items of two blocks. A non-header batch while no block is open is silently dropped (`PH:575-584`) | Structural MUSTs are unenforced on BN; violations surface later as verification failures |
| First header on a stream | DOC:58-108: next -> accept; lower -> `DUPLICATE_BLOCK`; higher -> `BehindPublisher` | Start block = BN's `serverStatus.next_expected_block` if fetched < `wantedBlockExpirationMillis` (2000 ms) ago, else latest produced block (`CN:.../BlockNode.java:560-575`, `SC:129-135,1175-1184`) | `getActionForHeader` (`LSPM:1099-1130`): in `blocksToResend` -> ACCEPT (first) / SKIP; `<= lastPersisted` -> `SKIP_AND_ACK` if within `duplicateBlockSkipWindow` (5) else `END_DUPLICATE`; `< nextUnstreamed` -> SKIP; `== nextUnstreamed` -> ACCEPT (CAS) ; `>` -> SEND_BEHIND | DOC says publisher resumes "from its earliest available un-acknowledged block" (DOC:115-118). CN does not; it trusts `next_expected_block` (= BN `nextUnstreamedBlockNumber`, i.e. skips blocks in flight from other publishers). `SKIP_AND_ACK` is not in the spec |
| Header for a different block while mid-block | drop partial block, treat as new (DOC:449-458) | happens after ResendBlock/BehindPublisher/ack-jump redirect | `blockIsEnding(old)` + reset, old block scheduled for resend if still needed (`PH:558-566`, `LSPM:354-370`) | conforms |
| Header for the **same** block while mid-block | unspecified | happens on send-timeout retry: `resetForBlockStart(true)` then re-send from item 0 on the same stream (`SC:1071-1077,1155-1168`) | no `blockIsEnding`; a new queue silently replaces the old one (`PH:558`, `PH:810-815`, `LSPM:306-319`); already-forwarded items of the first attempt stay forwarded; verification supersedes the session on the new header (`BN:block-node/block-verification/.../session/BlockSessionHandler.java` `processPublisherLiveItems`) | Underspecified; works only because downstream tolerates a restarted block |
| `end_of_block` (BlockEnd) | number MUST match header (shared_message_types.proto:36-43) | sent as its own request after last batch (`SC:859-904`) | No open block -> logged, ignored (`PH:652-659`). Number mismatch -> **logged at INFO, current block closed anyway** (`PH:661-669`). **No check that a BlockProof was received** before marking the block ended (`PH:671-673`, `LSPM:327-351`) | MUST not enforced; proof-less end-of-block wedges the forwarder (see 6.3) |
| `acknowledge_only` | passive mode; immediate ack iff `N <= latest acked`; never SKIP/DUPLICATE; cancels in-progress block (PROTO:59-109, DOC:338-378) | Observer connections send `AcknowledgeOnly(lastBlockNumberProduced)` at most once per `blockStream.blockPeriod` while unacked blocks exist (`OBS` `sendAckRequest`) | `handleAcknowledgeOnly` (`PH:484-523`): cancels partial block, immediate ack of **latest** acked block if `N <= latest`, else nothing | conforms. Note CN asks for a block that is usually not yet complete, so the immediate branch is rare; the observer mostly lives off broadcast acks |
| `end_stream` (EndStream) | exactly once per call; earliest/latest MUST be set unless ERROR; `latest` = last **acknowledged** block (PROTO:111-153) | Sent only when `close(..., endStreamCode != null)` (`PUB:321-327,468-508`). Not sent after receiving `EndOfStream`, on `onError`, or on unexpected `onComplete`. `earliest` = `BBS.getEarliestAvailableBlockNumber()` (init `Long.MIN_VALUE`, `BBS:77`), `latest` = `BBS.getHighestAckedBlockNumber()` (init `Long.MIN_VALUE`, `BBS:88`) | `isEndStreamRequestValid`: non-ERROR needs `earliest >= 0 && latest >= earliest` (`PH:703-720`); invalid -> shutdown without acting on the code (`PH:633-643`). Valid: mid-block partial is dropped and scheduled for resend; `TOO_FAR_BEHIND` -> `notifyTooFarBehind(latest)` iff `latest > lastPersisted` (`PH:936-942`). **BN never answers an EndStream with EndOfStream** (ShutdownResult, `PH:1208-1220`) | (a) CN with no ack yet sends `latest = Long.MIN_VALUE` -> BN treats the EndStream as invalid and skips the TOO_FAR_BEHIND backfill hint. (b) "EndOfStream SHALL be sent exactly once per call" (PROTO:391-394) is not honoured on this path |
| `EndStream.Code.RESET` | routine reset, strictly between blocks (DOC:109-118) | periodic reset `streamResetPeriod` 24 h minus jitter up to 30 m (`SC:179-197`), block-boundary close (`SC:685-693,933-939`). Also used when the BehindPublisher limit is exceeded (`SC:468`) | drop + shutdown | CN uses RESET where the spec expects TOO_FAR_BEHIND |
| `EndStream.Code.TIMEOUT` | BN did not ack in time | high-latency switch: ack latency > `highLatencyThreshold` 30 s for `highLatencyEventsBeforeSwitching` 5 consecutive acks (`SC:209-233`); observer idle > `maxObserverIdleSeconds` 30 (`OBS` `isIdle`) | logged, shutdown | conforms |
| `EndStream.Code.ERROR` | internal error | hard-limit item (`SC:734-759`), send exception (`SC:1109,1131`), too many send timeouts (`PUB:765`), requested block missing but not below earliest (`SC:430,491`) | logged, shutdown | conforms |
| `EndStream.Code.TOO_FAR_BEHIND` | BN must catch up elsewhere | requested block < earliest buffered (`SC:426-428,487-489,1199-1205`) | `notifyTooFarBehind` -> `NewestBlockKnownToNetworkNotification` (`LSPM:381-387`) | conforms when numbers are valid |

### 3.2 Responses (BN -> CN)

| Spec element | Spec says | BN does | CN does | Mismatch |
|---|---|---|---|---|
| `BlockAcknowledgement.block_number` | "exactly one per successful block" (PROTO:276-277) and "all blocks <= N acknowledged" (PROTO:283-286) | Cumulative only. Broadcast to **every** handler when `PersistedNotification(success)` raises the watermark (`LSPM:586-634`), clamped below the lowest in-flight queue / pending resend (`LSPM:715-728`). Also sent on `SKIP_AND_ACK` (`PH:1125-1133`) and immediate `AcknowledgeOnly` (`PH:512`). Any source counts, including backfill | `BBS.acknowledgeBlock(n, endpoint)`: per-BN watermark = max; global high watermark = k-th highest across BNs with `blockBuffer.minAcksRequiredPerBlock` (default **1**) (`BBS:531-605`). If ack > block being streamed or produced, jump to `ack+1` (`SC:302-319`) | The two spec sentences contradict each other; implementation follows the cumulative one. BN's watermark does not prove a gap-free prefix (see 6.1) |
| `BlockAcknowledgement.block_root_hash` | best effort; publisher MAY verify (PROTO:290-305) | populated only when the acked block is the notified block (`LSPM:624-626`, `LSPM:280-283`) | **never read** (no reference to `blockRootHash` anywhere under `CN:.../blocks/impl/streaming`) | Ack is by number only; a CN whose block content differs from what the BN stored is acknowledged anyway |
| `SkipBlock` | "MUST match the header most recently sent"; publisher stops current block, resumes at next header; BN owes a later ack or ResendBlock (PROTO:308-335) | sent on SKIP, including mid-block when the queue for the block has disappeared (`LSPM:1173-1182`, `PH:836-842,1093-1106`) | `handleSkipBlock` (`SC:383-401`): only if `skip == streamingBlockNumber`, CAS to `+1`. The worker only re-reads `streamingBlockNumber` at the top of `doWork()` (`SC:681,1174-1197`), so every item already buffered for the skipped block is still sent, followed by its `BlockEnd` (`SC:700-796,911-923`); BN drops those batches (`PH:575-584`) and ignores the BlockEnd (`PH:652-659`) | "MUST stop sending the current block" is only honoured between worker iterations; a fully buffered block is sent in full after a Skip |
| `ResendBlock` | only after a SkipBlock for an unacked block; number SHALL be `last stored + 1`; publisher resumes there or ends stream (PROTO:337-360). DOC:217-224: BN sends it "to all Publishers at the same time" | Piggy-backed: returned **only as the reply to a handler's own `end_of_block`** when `blocksToResend` is non-empty (`LSPM:345-350`, `PH:685`). The lowest pending entry is offered to every handler that completes a block until some handler sends that header. Not tied to a prior SkipBlock to that handler; number is not necessarily `lastPersisted+1`. Idle/passive handlers never receive it | `handleResendBlock` (`SC:410-433`): if block in buffer -> `streamingBlockNumber.set(n)` (unconditional, aborts whatever is mid-flight at the next worker iteration); else close with `TOO_FAR_BEHIND` (if < earliest) or `ERROR` | Delivery rule and number rule differ from spec. A BN with no publisher completing blocks can never request a resend |
| `BehindPublisher.block_number` | last persisted+verified block; publisher restarts at `+1` or sends `EndStream(TOO_FAR_BEHIND)` (PROTO:362-386) | `SEND_BEHIND` when header > `nextUnstreamed` (`LSPM:1127-1129`); number = `lastPersistedBlockNumber` (may be `-1`) (`PH:874-887`); then `notifyBehindPublisher(last+1, offered)` (`PH:1193-1198`, `LSPM:389-394`) | `handleBlockNodeBehind` (`SC:442-494`): the first one in a window is processed, later ones are ignored for `behindPublisherIgnorePeriod` 5 s; more than `maxBehindPublishersAllowed` 3 in `behindPublisherTimeFrame` 30 s -> close with `EndStream(RESET)`; else rewind to `n+1` if buffered, else `TOO_FAR_BEHIND` / `ERROR` | BN replies with `lastPersisted` although blocks up to `nextUnstreamed-1` are already in flight from other publishers, so the rewound CN re-offers blocks that are each answered with SKIP |
| `EndOfStream` (general) | exactly once per call; `block_number` = last persisted+verified (PROTO:388-419) | `sendEndOfStream` fills `block_number = lastPersistedBlockNumber`, `proximate_block_number` best effort (`PH:761-772`). Not sent when the publisher ended the stream, nor when the transport fails | both connection types first record `block_number` as an ack (`SC:341`, `OBS` `handleEndStream`), count it against `maxEndOfStreamsAllowed` 5 per `endOfStreamTimeFrame` 30 s (-> EXTENDED cool-down 30 s), then close | conforms, apart from "exactly once" |
| `Code.SUCCESS` | orderly end | only on plugin shutdown (`LSPM:397-408`) | "non-transient": close + BASIC cool-down 15 s (`SC:371-375`, `CN:.../CloseReason.java`) | fine |
| `Code.INVALID_REQUEST` | malformed request | empty item set, unparseable header, **block exceeds cumulative byte ceiling** (`PH:423,550,818-824`) | "transient": close, **no cool-down** (`SC:366-370`) | the per-block ceiling is not in the spec; CN will retry the same oversize block indefinitely |
| `Code.ERROR` | BN error | handler exception (`PH:251-256`), unexpected action, END_ALL verification classes (`LSPM:547-553`) | non-transient, BASIC cool-down | no code distinguishes "I cannot parse/verify your stream version" from a transient fault |
| `Code.TIMEOUT` | "delay between items was too long" | **not time based**. Sent only by relative stall detection: another block more than `producer.MaxFutureBlocksBeforeStalled` (default 3, min 3) ahead completed, or the same block was persisted from another source (`LSPM:836-888`) | transient, no cool-down | BN has no wall-clock timeout for an ACCEPT holder (DOC:248-256 makes it optional) |
| `Code.DUPLICATE_BLOCK` | item already stored; restart after last persisted | header `<= lastPersisted - 6` (`LSPM:1115-1122`) | transient, no cool-down | window of 5 handled by undocumented SKIP+ACK |
| `Code.BAD_BLOCK_PROOF` | restart before failed block | verification `BAD_BLOCK_PROOF` -> resend scheduled, only the supplying handler is ended (`LSPM:537-543,1826-1835`, `PH:345-360`); the handler is only marked inactive and really closes on its next `onNext`/transport close (`PH:368-387`) | transient, no cool-down | conforms |
| `Code.PERSISTENCE_FAILED` | publisher MUST NOT discard the block until acked by some BN | `PersistedNotification(!succeeded, PUBLISHER)` -> `endAllHandlersAndClearTracking` (`LSPM:648-654,673-700`) | non-transient, BASIC cool-down | the failed block is not remembered as a gap (see 6.1) |
| `Code.UNKNOWN` / unrecognized | defect | never sent | default branch: non-transient | fine |
| unknown oneof arm | unspecified | request with no known arm -> `EndOfStream(ERROR)` (`PH:436-439`) | logged at WARN and ignored (`SC:563-566`); observer ignores everything except ack/EndOfStream | forward-compat behaviour is asymmetric and unspecified |

### 3.3 Sentinels (unspecified in PROTO)

All block numbers are `uint64`; the spec defines no "none" value for the publish messages.

- BN uses `-1` internally (`UNKNOWN_BLOCK_NUMBER`) and puts it straight into `EndOfStream.block_number`,
  `BehindPublisher.block_number` (`PH:764,884`). On the wire that is `2^64-1`; PBJ gives the CN `-1L`.
- CN guards for `Long.MAX_VALUE` (`SC:238,472`), which never occurs. It works by accident: `-1 + 1 = 0`
  (`SC:472`) and `max(current, -1)` is a no-op (`BBS:540`).
- CN sends `Long.MIN_VALUE` for "nothing yet" in `EndStream.earliest/latest` (`PUB:475-482`, `BBS:77,88`).
  BN reads that as negative and rejects the EndStream as invalid (`PH:707`).
- `serverStatus.next_expected_block`: `-1` means "anything" (`BN:block-node/server-status/.../ServerStatusServicePlugin.java:334-347`);
  CN maps `-1` to "start at latest produced block" (`SC:129,1175-1184`) and `< -1` to out of range (`MGR:1378`).

## 4. BN state machine (per stream) and manager state

Handler fields: `currentStreamingBlockNumber`, `currentBlockQueue`, `blockAction`, `isActive`, `shutdownActive`,
`messageBudget`, `unacknowledgedStreamedBlocks` (`PH:111-143`).

```mermaid
stateDiagram-v2
    [*] --> Idle: stream opened (addHandler)
    Idle --> Streaming: header, action ACCEPT (register queue)
    Idle --> Idle: header, SKIP -> SkipBlock
    Idle --> Idle: header, SKIP_AND_ACK -> SkipBlock + Ack(latest)
    Idle --> Idle: header, SEND_BEHIND -> BehindPublisher(lastPersisted)
    Idle --> Idle: non-header batch (dropped) / BlockEnd (ignored) / AcknowledgeOnly
    Idle --> Closing: header, END_DUPLICATE -> EndOfStream(DUPLICATE_BLOCK)
    Streaming --> Streaming: items, queue still registered (ACCEPT)
    Streaming --> Streaming: same-number header (queue replaced)
    Streaming --> Idle: items but queue gone -> SkipBlock
    Streaming --> Idle: BlockEnd -> endOfBlock() = ACCEPT
    Streaming --> Idle: BlockEnd -> endOfBlock() = RESEND -> ResendBlock(lowest pending)
    Streaming --> Idle: AcknowledgeOnly (partial dropped, resend scheduled)
    Streaming --> Streaming: different header (old partial dropped + resend, new evaluated)
    Streaming --> Closing: block bytes > server.maxMessageSizeBytes -> EndOfStream(INVALID_REQUEST)
    Idle --> Closing: EndStream / onComplete / onError / send failure
    Streaming --> Closing: EndStream / transport end (partial dropped + resend)
    Idle --> Draining: BAD_BLOCK_PROOF for own block (EndOfStream sent, isActive=false)
    Streaming --> Closing: stall detected -> EndOfStream(TIMEOUT)
    Draining --> Closing: next onNext or transport close
    Closing --> [*]: after 10 ms delay (SHUTDOWN_DELAY_TIME) replies.onComplete + closeConnection
```

Manager state (`LSPM:99-171`):

- `lastPersistedBlockNumber`: the cumulative ack watermark. Initialised to the **end of the last stored range**
  (`LSPM:905-915`), regardless of earlier gaps.
- `nextUnstreamedBlockNumber`: next block no publisher has started. Published as `serverStatus.next_expected_block`
  (`LSPM:1153-1170`). Advanced by CAS when a header is accepted (`LSPM:1220-1228`) and forced above any persisted
  block, including backfilled ones (`LSPM:646,1133-1144`).
- `queueByBlockMap` (block -> deque of item sets from the ACCEPT winner), `activeStreamHandlerByBlock`,
  `blockProofs`, `endBlocksReceived`, `blocksToResend`, `activeResendBlocks`, `persistedAheadOfAck`.
- Forwarder (`LSPM:1504-1639`): strictly one block at a time. It sticks to `lastForwardedBlockNumber` while that
  queue exists, otherwise takes the lowest key. Items are forwarded as they arrive; the proof item is held back
  and only forwarded once `end_of_block` was recorded. A block whose winner is slow therefore blocks all later
  blocks until stall detection fires.
- Ack rule: `handlePersisted(success, n)` with `n > lastPersisted` acks `min(n, lowestInFlightOrResend - 1)`
  (`LSPM:597-634,715-728`).
- Failure rule: verification failure of a publisher block in `(lastPersisted, nextUnstreamed)` (`LSPM:478-491`):
  `BAD_BLOCK_PROOF` -> resend + end supplier; parse/malformed/`CANCELLED` -> resend, keep streams;
  `MISSING_VERIFICATION_DATA`, `UNKNOWN_ERROR`, `UNRECOGNIZED_PROOF_TYPE`, `UNSUPPORTED_HAPI_VERSION`,
  `UNSUPPORTED_ITEM_TYPE` -> end **all** streams with `ERROR` and clear all tracking (`LSPM:535-561`).
  Persistence failure -> end all with `PERSISTENCE_FAILED`, clear tracking, `nextUnstreamed = failed block`.

BN flow control (`PC`, `PH:228-241`, `LSPM:1394-1484`): every `onNext` consumes one unit of a per-handler budget
(`perHandlerMessageBudget` 100) refilled every `flowControlRefreshIntervalNanos` (10 ms). Aggregate consumption
>= `totalMessageBudgetPerInterval` (1000) withholds all refills for one interval. A handler that exhausts its
budget in `consecutiveFullBudgetIntervalsForPenalty` (15) consecutive intervals is parked for
`penaltyDurationSeconds` (30) x penalty count, counts reset every `penaltyResetIntervalSeconds` (3600).
Parking is `LockSupport.parkNanos` on the PBJ delivery thread, so the only signal the publisher gets is HTTP/2
window exhaustion. Other BN knobs: `publisherUnavailabilityTimeout` 300 s, `staleResendPruneBuffer` 100 blocks,
`duplicateBlockSkipWindow` 5, `batchForwardLimit` Long.MAX, `port` null (shares `server.port` 40840).

## 5. CN state machine (streaming connection)

Connection states: `UNINITIALIZED -> READY -> ACTIVE -> CLOSING -> CLOSED` (`PUB:162-219,309-360`).
Worker loop (`SC:605-1225`), every `connectionWorkerSleepDuration` 10 ms when idle:

1. `switchBlockIfNeeded`: adopt `streamingBlockNumber` (changed by ack-jump, SkipBlock, ResendBlock,
   BehindPublisher, or own advance); if the block is gone and below earliest -> `EndStream(TOO_FAR_BEHIND)`.
2. Drain all currently buffered items of the block into requests (soft limit 2 MiB, hard limit 125 MB).
3. Flush if block closed and exhausted, or `maxRequestDelay` 100 ms elapsed.
4. If block closed and all sent: send `BlockEnd`, then either close at boundary (`EndStream(RESET)`) or CAS to next.

Send timeout = `min(opTimeoutBaseMillis 2000 + (kB+1) * 250 us, opTimeoutMaxMillis 30000)` (`PUB:232-243`).
On timeout the virtual thread is `cancel(true)`ed and the **whole block restarts from item 0 on the same stream**
(`SC:1071-1077`, `SC:884-889`); 3 timeouts in 60 s close the connection with `EndStream(ERROR)` (`PUB:743-766`).

```mermaid
sequenceDiagram
    participant CN
    participant BN
    CN->>BN: (unary) serverStatus
    BN-->>CN: next_expected_block = W
    CN->>BN: open publishBlockStream (hiero-correlation-id)
    CN->>BN: BlockItemSet[Header(W), ...]
    alt W == nextUnstreamed
        Note over BN: ACCEPT, queue registered, forwarder streams items to verification
        CN->>BN: BlockItemSet[..., BlockProof]
        CN->>BN: BlockEnd(W)
        BN-->>CN: (maybe) ResendBlock(R) if blocksToResend not empty
        Note over BN: verify -> persist -> PersistedNotification
        BN-->>CN: BlockAcknowledgement(min(W, lowest gap - 1)) to all handlers
    else W in flight from another publisher
        BN-->>CN: SkipBlock(W)
        Note over CN: streamingBlockNumber = W+1 (already-buffered items of W are still sent and dropped)
    else W <= lastPersisted (within 5)
        BN-->>CN: SkipBlock(W) then BlockAcknowledgement(lastPersisted)
    else W <= lastPersisted - 6
        BN-->>CN: EndOfStream(DUPLICATE_BLOCK, lastPersisted)
    else W > nextUnstreamed
        BN-->>CN: BehindPublisher(lastPersisted)
        Note over CN: rewind to lastPersisted+1, or EndStream(TOO_FAR_BEHIND)
    end
```

CN reaction summary for closes (`CN:.../CloseReason.java`, `CN:.../BlockNode.java:607-660`): cool-downs are fixed,
not exponential (`basicNodeCoolDownSeconds` 15, `extendedNodeCoolDownSeconds` 30, `globalCoolDownSeconds` 10),
although DOC:411-413 and the CN class comments (`MGR:53`, `SC:50`) say "exponential backoff".

## 6. Invariants the code relies on, and where they do not hold

### 6.1 "Ack(N) means the BN durably holds every block <= N"

Relied on by `BBS.acknowledgeBlock` (prunes buffer; `ackedBlocksToRetain` 10) and by PROTO:283-286.
Not guaranteed by the BN:

- `lastPersistedBlockNumber` starts at the end of the last stored range even when earlier ranges have holes
  (`LSPM:905-915`); the code comment at `LSPM:724-726` admits pre-existing gaps are not accounted for.
- After `PersistedNotification(N, failed)`, `endAllHandlersAndClearTracking` clears `blocksToResend`,
  `queueByBlockMap` etc. and records nothing about N (`LSPM:673-700`). If N+1 was already past verification
  (verification orders results, so N itself was verified: `BN:block-node/block-verification/.../session/ResultOrderingManager.java`),
  its `PersistedNotification(N+1, ok)` passes `N+1 > lastPersisted` and `correctForResendAndStreaming` finds no gap,
  so `Ack(N+1)` is broadcast and `lastPersisted = N+1` (`LSPM:597-634`). A CN that reconnects and offers N then gets
  `SKIP_AND_ACK` (`LSPM:1115-1121`). The recent-files plugin persists each verified block independently
  (`BN:block-node/blocks-file-recent/.../BlockFileRecentPlugin.java:314-325,381-416`).
- Any successful persist from any source moves the watermark (`LSPM:586-634` does not look at `blockSource` on
  success), so an out-of-order backfilled block ahead of the live tip also raises it.

### 6.2 "A block that was SKIPped will be acked or re-requested" (PROTO:232-236)

Holds only while some handler completes blocks (ResendBlock is piggy-backed on `end_of_block`) and while the
resend entry is not pruned. Entries are dropped once `staleResendPruneBuffer` (100) blocks behind the newest
persisted block (`LSPM:1062-1086`); until then they clamp every ack (`LSPM:721-727`). CN keeps only
`ackedBlocksToRetain` (10) acked blocks, so a CN asked to resend something older answers
`EndStream(TOO_FAR_BEHIND)` and closes (`SC:426-428`).

### 6.3 "Every ended block has a proof in its queue"

`endOfBlock()` adds the block to `endBlocksReceived` and removes it from `activeStreamHandlerByBlock`
(`LSPM:327-339`) without checking for a proof. The forwarder then loops forever in the first branch
(`LSPM:1527-1577`: queue present, no proof collected), and nothing can evict the queue: stall detection only walks
`activeStreamHandlerByBlock` (`LSPM:837`), `clearObsoleteQueueItems` only looks at blocks `<=` the clamped ack
(`LSPM:617,758-775`), later headers for that block get SKIP (`LSPM:1123-1124`). Later blocks keep being accepted
and queued in memory. Only an END_ALL event or a restart clears it.

### 6.4 "Publishers are honest and distinct"

First header wins ACCEPT (`LSPM:1220-1228`); there is no identity, no per-publisher fairness and no wall-clock
timeout. Stall detection needs some *other* handler to complete a block more than 3 ahead (`LSPM:848-854`).
If the stalled winner is the only publisher, or one party wins every header, nothing times out.

### 6.5 "At most one send is in flight per stream" (CN)

`sendRequest` runs each send on a new virtual thread and, on timeout, interrupts it and immediately starts
re-sending the block from the header (`PUB:561-574`, `SC:1071-1077`). Whether the interrupted write is fully
abandoned depends on PBJ/Helidon; if it completes late it lands after the new header and corrupts the block as
seen by the BN (same-number header does not flush anything on BN, section 3.1).

## 7. Things a replication protocol usually has that this one lacks (design level)

| Capability | Status |
|---|---|
| Version / capability negotiation | none in-stream; `serverStatusDetail` exists but CN does not call it. New block item kinds or HAPI versions are discovered as `UNSUPPORTED_ITEM_TYPE` / `UNSUPPORTED_HAPI_VERSION` verification failures (`BN:block-node/block-verification/.../hasher/BlockHasher.java:317-381`) -> `EndOfStream(ERROR)` to all publishers |
| Resume-from handshake | out of band (`serverStatus.next_expected_block`), racy by design (2 s validity), corrected in-stream by Skip/Behind/Duplicate |
| Publisher identity, epoch / fencing | none. No node id, no session epoch; a stale stream from a restarted CN is indistinguishable from the new one |
| Content-bound ack | optional `block_root_hash`, ignored by CN |
| Per-block / per-batch integrity before the proof | none; a corrupted or reordered batch is only detected after the full block is hashed and the proof checked |
| Heartbeat / liveness | none in the protocol. CN: ack-latency rule (30 s x 5) and worker-stall monitor (`connectionStallThresholdMillis` 500). BN: relative stall only; Helidon idle reaper `idleConnectionTimeoutMinutes` 120 |
| Flow control | implicit only (HTTP/2 window + BN parking the reader thread). No credits, no "slow down" message, no way for the CN to tell a penalty pause from a dead peer |
| Idempotent retransmit | block-level only (restart from header); no item offset, so any hiccup resends the whole block |
| Max block size | BN-only rule (131 072 000 bytes cumulative), not in the spec, answered with `INVALID_REQUEST` |
| Explicit "none" sentinels | undefined (section 3.3) |

## 8. Doc drift worth fixing even if behaviour stays

- PROTO:276-277 "exactly one BlockAcknowledgement for each successful block" vs cumulative acks.
- PROTO:391-394 / PROTO:44-47 "exactly once" for EndOfStream / EndStream vs both implementations.
- PROTO:356-359 ResendBlock number rule and DOC:217-224 broadcast rule vs piggy-back delivery.
- PROTO:479-483 TIMEOUT "delay between items" vs block-count stall detection.
- DOC:58-72 duplicate handling vs `duplicateBlockSkipWindow` SKIP+ACK.
- DOC:115-118 "resume from earliest un-acknowledged block" vs CN's `next_expected_block` start.
- DOC:78,411-413 and CN comments "exponential backoff" vs fixed cool-downs.
- PROTO:520 "Each item in the stream MUST contain one BlockItem" (service comment) vs batching.
- PROTO:524 refers to `BlockStateProof`; message comments refer to `BlockProof`.
- `PC` record component `MaxFutureBlocksBeforeStalled` is the only capitalised config key
  (`producer.MaxFutureBlocksBeforeStalled`).
