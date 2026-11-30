## The protocol from the inside out, part 1: wire protocol and the life of a block

This section describes the publish protocol as the code at BN HEAD 232ca055 and CN HEAD 5c0d5a8c executes it, not as
the proto comments or design docs describe it. Where the two differ, the difference is called out. Finding ids are
mentioned only as pointers; their severity and verification status are given in the findings sections.

Path prefixes used in citations:

| Prefix | Expands to |
|---|---|
| `BN:PUB/` | `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/` |
| `BN:PROTO/` | `BN:protobuf-sources/src/main/proto/block-node/api/` |
| `BN:MSG/` | `BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/` |
| `BN:VER/` | `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/` |
| `BN:REC/` | `BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/` |
| `CN:S/` | `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/` |
| `CN:A/` | `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/` |
| `CN:C/` | `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/` |

Short names: PH = `PublisherHandler`, LSPM = `LiveStreamPublisherManager`, BNSC = `BlockNodeStreamingConnection`,
BNPC = `BlockNodePublisherConnection`, Buf = `BlockBufferService`, Mgr = `BlockNodeConnectionManager`,
BSM = `BlockStreamManagerImpl`. On the BN, `P` = `lastPersistedBlockNumber` (the ack watermark) and
`U` = `nextUnstreamedBlockNumber` (lowest block number not yet granted to any publisher).

Verification note: the publisher plugin (PH, LSPM), the CN streaming classes (BNSC, BNPC, Buf) and the proto were
re-read for this section. Statements about Helidon/PBJ internals, the BN verification and persistence plugins, and
`BlockStreamManagerImpl` line numbers are taken from the auditors' maps and were only spot-checked; they are marked
"(map)" where a line number was not re-checked.

### 1. Transport and service

- One RPC: `BlockStreamPublishService.publishBlockStream(stream PublishStreamRequest) returns (stream PublishStreamResponse)`
  (`BN:PROTO/block_stream_publish_service.proto:519`). The CN does not carry its own copy of this proto; it compiles
  against the BN artifact `org.hiero.block-node:protobuf-sources` (`CN:hiero-dependency-versions/build.gradle.kts:162`).
- One CN streaming connection = one new `PbjGrpcClient` = one TCP connection = one HTTP/2 stream = one bidi call
  (`CN:S/BlockNodePublisherConnection.java:172-180`). A CN has at most one active streaming connection at a time
  (`CN:S/BlockNodeConnectionManager.java:82` (map)); a second exists only while an old one drains to a block boundary.
- There is no in-stream handshake, no version or capability exchange (spec-conformance-3) and no publisher identity.
  The only request header the BN reads is `hiero-correlation-id`, truncated to 64 characters and used for logging
  (`BN:PUB/StreamPublisherPlugin.java:155-156` (map)). The plugin is `ThrottleExempt` and unauthenticated (x-security-1).
- The handshake substitute is out of band: before opening a stream the CN calls the unary `serverStatus` on a
  separate connection and uses `nextExpectedBlock` as the start block if the answer is younger than
  `blockNode.wantedBlockExpirationMillis` = 2000 (`CN:S/BlockNode.java:560-575`). The BN fills `nextExpectedBlock`
  from `U` as published by LSPM, falling back to the value learned from the last `BehindPublisher`, and reports -1
  when neither is set (`BN:block-node/server-status/src/main/java/org/hiero/block/node/server/status/ServerStatusServicePlugin.java:343-348`).
  LSPM publishes `U` only when a CAS on it succeeds or on a full reset (`BN:PUB/LiveStreamPublisherManager.java:1155-1159`, `:677`);
  `initializeBlockNumbers` uses a plain `set` (`:915-932`), so a freshly started BN reports -1 until the first
  header is evaluated (gap-bn-optional-plugins-ack-path-8).
- Message framing limits. CN: a `block_items` request is flushed when the next item would reach the per-node soft
  limit (default 2 MiB) and no item or request may exceed the hard limit (`blockNode.defaultMessageHardLimitBytes`
  = 131,072,000) (`CN:S/BlockNodeStreamingConnection.java:734-792`). BN: `server.maxMessageSizeBytes` = 131,072,000
  is both the PBJ per-message limit and the cumulative per-block ceiling in the handler
  (`BN:PUB/PublisherHandler.java:816-824`). Compression: CN default `blockNode.grpcCompressionType` = ZSTD, per message
  (x-performance-7).
- Numeric sentinel. All block-number fields are `uint64`; both sides are Java/PBJ and carry them as `long`. The BN's
  "none" is -1 (`UNKNOWN_BLOCK_NUMBER`), which crosses the wire as 2^64-1 and is read back as -1. The CN buffer
  getters also return -1 for "unset" (`CN:S/BlockBufferService.java:696-707`). Nothing in the proto defines this
  (spec-conformance-10).

### 2. Requests (CN to BN): every message as implemented

`PublishStreamRequest.request` is a oneof of four kinds (`BN:PROTO/block_stream_publish_service.proto:32-78`).
The BN parses requests as `PublishStreamRequestUnparsed`: block items stay as bytes and only the first item of each
`BlockItemSet` is inspected, to see whether it is a `BlockHeader` (`BN:PUB/PublisherHandler.java:533-545`).

Before any request is dispatched, `PH.onNext` runs the flow-control gate on the Helidon per-stream thread:
`while (messageBudget <= 0) parkNanos(flowControlRefreshIntervalNanos = 10 ms)`, then decrement
(`BN:PUB/PublisherHandler.java:233-241`). The loop has no deadline and no interrupt check. While it parks, nothing
behind it on that stream is read (including `EndStream`), HTTP/2 window updates stop, and the CN's `sendRequest`
eventually blocks (bn-publisher-handler-1, bn-publisher-handler-6).

| Request | Sent by CN when | BN handling as implemented |
|---|---|---|
| `block_items` (`BlockItemSet`) | Worker thread, for the block at `streamingBlockNumber`. Open block: flushed when >= `maxRequestDelay` (100 ms) since the last send or at the 2 MiB soft limit. Closed block: flushed immediately when all items are consumed (`CN:S/BlockNodeStreamingConnection.java:829-852`). The header is the first item of a block's first request; the proof is the last item of its last request. | Empty item list: `EndOfStream(INVALID_REQUEST)` (`BN:PUB/PublisherHandler.java:422-423`). First item is a header: parse it (failure: `INVALID_REQUEST`); if the handler is mid-block on a different number, `blockIsEnding(old)` (queue dropped, resend of the old block scheduled when `P < old < U`) and reset; set current block to `header.number`. First item not a header and no current block: batch silently dropped, metric `publisher_stream_sets_dropped` (`:575-585`). Otherwise `LSPM.getActionForBlock` is called for every batch (`:594-596`); see the arbitration table in section 4. On ACCEPT the batch is byte-counted against the 131,072,000 ceiling and offered to the block's `ConcurrentLinkedDeque` (`:808-833`). No check of item order, item types or presence of a proof. |
| `end_of_block` (`BlockEnd{block_number}`) | Worker thread, as a separate request, once the block is closed in the buffer, all items were sent and nothing is pending (`CN:S/BlockNodeStreamingConnection.java:911-923`, `:859-867`). The CN never ends a block without having sent its proof, because `closeBlock` is called only after the proof item is added. | No current block (after SKIP, BEHIND, RESEND or a reset): logged at INFO and ignored (`BN:PUB/PublisherHandler.java:652-659`). Otherwise the number in the message is compared with the current block only for an INFO log; the current block is the one ended (`:661-672`). `LSPM.endOfBlock(N)`: add N to `endBlocksReceived` if its queue is still mapped, drop N from `activeResendBlocks` and `activeStreamHandlerByBlock`, run stall detection with N as the completed block, and return `RESEND(lowest blocksToResend)` if that set is non-empty, else `ACCEPT(N)` (`BN:PUB/LiveStreamPublisherManager.java:327-351`). ACCEPT: handler state reset, no response. RESEND: `ResendBlock(R)` is sent and state reset. This is the only message that releases the held-back proof to verification (section 5, step 9). The BN does not verify that a proof was received (bn-publisher-handler-2). |
| `end_stream` (`EndStream{end_code, earliest_block_number, latest_block_number}`) | Whichever CN thread calls `close(reason, callOnComplete, endStreamCode)` with a non-null code, while the connection is still ACTIVE and before the CLOSING transition; sent through `sendRequest` with its own timeout; at most once (`CN:S/BlockNodePublisherConnection.java:321-327`, `:468-508`). `earliest` = lowest block in the CN buffer, `latest` = the CN's highest acknowledged block (not the latest produced), both -1 when unset (`:475-483`). Not sent when the CN closes in response to `EndOfStream`, `onError` or `onComplete`. | Validity: `ERROR` is always valid; every other code requires `earliest >= 0 && latest >= earliest` (`BN:PUB/PublisherHandler.java:703-720`). Invalid: INFO log, handler shuts down, nothing else (`:633-643`). Valid: if mid-block, `blockIsEnding(N)`; then shutdown with no response (`:922-932`). `TOO_FAR_BEHIND` additionally calls `notifyTooFarBehind(latest)` when `latest > P`, which emits `NewestBlockKnownToNetworkNotification` (the backfill trigger) (`:936-942`, `BN:PUB/LiveStreamPublisherManager.java:381-387`). With `latest` = CN ack watermark this fires only when some other BN has acknowledged beyond this BN (cn-streaming-connection-4, x-security-13). |
| `acknowledge_only` (`AcknowledgeOnly{block_number}`) | Only by `BlockNodeObservingConnection`, which exists only when `blockStream.buffer.minAcksRequiredPerBlock` > 1 (default 1) (`CN:S/BlockNodeObservingConnection.java:307`). Never sent on a streaming connection. | Handler gauge flips to PASSIVE (bookkeeping only). If mid-block: `blockIsEnding(N)` and reset. If `block_number <= P` and both are >= 0: immediate `BlockAcknowledgement(P, hash-if-cached)`; otherwise no response (`BN:PUB/PublisherHandler.java:484-523`). The handler stays in `handlers` and receives every later broadcast ack. |

`EndStream.Code` values the CN actually sends, and why:

| Code | CN trigger (thread) | Close reason / node cool-down |
|---|---|---|
| `RESET` | block boundary reached after `closeAtBlockBoundary` (worker) for PERIODIC_RESET, CONFIG_UPDATE, HIGHER_PRIORITY_FOUND, NEW_CONNECTION, BUFFER_SATURATION (`CN:S/BlockNodeStreamingConnection.java:685-693`, `:933-939`); also more than `maxBehindPublishersAllowed` (3) `BehindPublisher` in 30 s (reader) (`:459-469`) | the pending reason (NONE, or BASIC 15 s for BUFFER_SATURATION) / BLOCK_NODE_BEHIND (BASIC) |
| `TIMEOUT` | 5 consecutive acks slower than `highLatencyThreshold` (30 s) (reader) (`:227-233`) | BLOCK_NODE_HIGH_LATENCY (BASIC) |
| `ERROR` | item or request above the hard limit; send exception; 3 send timeouts in 60 s; `ResendBlock`/`BehindPublisher` for a block that is absent from the buffer but not below its lowest block (`:430`, `:491`, `:758`, `:1109-1131`; `CN:S/BlockNodePublisherConnection.java:765`) | INTERNAL_ERROR / CONNECTION_ERROR / TIMEOUT (all BASIC) |
| `TOO_FAR_BEHIND` | the wanted block is below the buffer's lowest block: from `ResendBlock`, `BehindPublisher` or the worker's block switch (`CN:S/BlockNodeStreamingConnection.java:426-428`, `:487-489`, `:1199-1206`) | BLOCK_NODE_BEHIND (BASIC) |
| `UNKNOWN` | never | |

### 3. Responses (BN to CN): every message as implemented

`PublishStreamResponse.response` is a oneof of five kinds (`BN:PROTO/block_stream_publish_service.proto:241-268`).
All are written with a synchronous `replies.onNext` on whichever BN thread produced them; an exception from the
write is mapped to "send failed" (`BN:PUB/PublisherHandler.java:778-805`). On the CN all five are handled on the gRPC
reader thread (`CN:S/BlockNodeStreamingConnection.java:520-567` (map)); responses arriving in state CLOSED are dropped.

| Response | BN sends it when (thread) | Field values | CN reaction |
|---|---|---|---|
| `BlockAcknowledgement{block_number, block_root_hash}` | (a) `LSPM.handlePersisted` on a successful `PersistedNotification(B)` with `B > P`: `ack = correctForResendAndStreaming(B)`; if `ack > P`, set `P = ack` and send to every connected handler, active or passive, through `parallelStream` on the LSPM notification thread (`BN:PUB/LiveStreamPublisherManager.java:586-656`). (b) After `SkipBlock` for SKIP_AND_ACK, on the handler thread (`BN:PUB/PublisherHandler.java:1125-1133`). (c) In reply to `AcknowledgeOnly` (`:512`). | `block_number` = the ack watermark, which is `min(B, lowest queued block - 1, lowest active resend - 1, lowest scheduled resend - 1)` (`BN:PUB/LiveStreamPublisherManager.java:715-728` (map)). `block_root_hash` = the notification's hash only when `ack == B`, else empty; for (b) and (c) the cached hash of the last ack if its number matches. | `acknowledgeBlocks(n, maybeJump=true)` (`CN:S/BlockNodeStreamingConnection.java:278-320`): `Buf.acknowledgeBlock(n, endpoint)` sets the per-endpoint watermark to `max(old, n)` and, with `minAcksRequiredPerBlock` = 1, the global `highestAckedBlockNumber` to `max(old, n)` (`CN:S/BlockBufferService.java:531-549`). No upper bound against what this CN produced; `block_root_hash` is never read (cn-streaming-connection-1). If `n > streamingBlockNumber` or `n > lastProduced`: `streamingBlockNumber = max(current, n + 1)`. Then high-latency evaluation (30 s, 5 consecutive) (`:210-233`). |
| `SkipBlock{block_number}` | Header for N evaluated as SKIP or SKIP_AND_ACK, or a mid-block batch whose queue has been taken away (`BN:PUB/PublisherHandler.java:599-600`, `:1093-1106`). Handler state is reset after the send, so the rest of that block's batches are dropped and its `end_of_block` is ignored. | `block_number` = the offered block. | Only if `block_number == streamingBlockNumber`: CAS to `+1`; otherwise ignored (`CN:S/BlockNodeStreamingConnection.java:383-401`). The worker notices the cursor change at the top of its next `doWork` (`:1174-1224`); the inner drain loop does not re-read the cursor (cn-streaming-connection-8). |
| `ResendBlock{block_number}` | Only as the reply to a handler's own `end_of_block`, when `blocksToResend` is non-empty (`BN:PUB/PublisherHandler.java:685`, `:1152-1160`). There is no push: a publisher that is not completing blocks is never asked. | `block_number` = lowest entry of `blocksToResend`. | If the block is in the buffer: `streamingBlockNumber.set(n)` unconditionally (rewind; the cursor then walks forward from n again). If not: `EndStream(TOO_FAR_BEHIND)` when n is below the buffer's lowest block, else `EndStream(ERROR)`; close with BASIC cool-down (`CN:S/BlockNodeStreamingConnection.java:410-433`). No rate limit (x-liveness-10). |
| `BehindPublisher{block_number}` (field name `node_behind_publisher`) | Header N with `N > U` (`BN:PUB/LiveStreamPublisherManager.java:1099-1130`). Handler state reset; `NextExpectedPublisherBlockNotification(P + 1, N)` emitted (`BN:PUB/PublisherHandler.java:1193-1197`). The stream stays open. | `block_number` = `P` (last acknowledged), not `U - 1` (`:883-885`). -1 on an empty BN. | Ignored if within `behindPublisherIgnorePeriod` (5 s) of the previously accepted one. More than 3 in 30 s: `EndStream(RESET)`, close, BASIC cool-down. Otherwise target = `block_number + 1`: if buffered, `streamingBlockNumber.set(target)`; else `EndStream(TOO_FAR_BEHIND)` (below buffer) or `EndStream(ERROR)` (`CN:S/BlockNodeStreamingConnection.java:442-494`). |
| `EndOfStream{status, block_number, proximate_block_number}` | See the code table below. After sending, the handler either shuts down 10 ms later (`SHUTDOWN_DELAY_TIME`, "immediate" path: budget set to `Long.MIN_VALUE`, then `removeHandler`, `replies.onComplete`, `closeConnection`) or, for BAD_BLOCK_PROOF, only sets `isActive = false` and shuts down on its next inbound request (`BN:PUB/PublisherHandler.java:368-413`, `:959-969`) (bn-publisher-handler-9). | `block_number` = `P` at send time (`:762-765`). `proximate_block_number` = the block the handler or manager considers involved. | Always first `acknowledgeBlocks(block_number, maybeJump=false)`: the BN's `P` is fed into the CN ack watermark (`CN:S/BlockNodeStreamingConnection.java:341`). Then, per block node across connections: more than `maxEndOfStreamsAllowed` (5) in 30 s closes with EXTENDED cool-down (30 s). Otherwise `TIMEOUT`, `DUPLICATE_BLOCK`, `BAD_BLOCK_PROOF`, `INVALID_REQUEST` close with no cool-down; every other code closes with BASIC cool-down (15 s) (`:346-376`). The CN never answers with `EndStream`. |

`EndOfStream.Code` as emitted by BN code:

| Code | Emitted when | Scope | CN class |
|---|---|---|---|
| `SUCCESS` | plugin stop (`LSPM.shutdown`) | all handlers | cool-down 15 s |
| `INVALID_REQUEST` | empty `BlockItemSet`; unparseable header; block above the cumulative byte ceiling (`BN:PUB/PublisherHandler.java:423`, `:550`, `:824`) | that handler | transient, immediate reconnect (cn-streaming-connection-6) |
| `ERROR` | handler `RuntimeException` (`:251-256`); unexpected action; null header bytes; verification failure types `MISSING_VERIFICATION_DATA`, `UNKNOWN_ERROR`, `UNRECOGNIZED_PROOF_TYPE`, `UNSUPPORTED_HAPI_VERSION`, `UNSUPPORTED_ITEM_TYPE` (`BN:PUB/LiveStreamPublisherManager.java:478-561`) | that handler; for the verification types every handler, plus all tracking cleared and `U` set to the failed block (x-security-2) | cool-down 15 s |
| `TIMEOUT` | stall detection (section 4.3), or the handler's block was persisted from another source | the ACCEPT holder | transient |
| `DUPLICATE_BLOCK` | header `N <= P` with `P - N > duplicateBlockSkipWindow` (5) | that handler | transient |
| `BAD_BLOCK_PROOF` | verification failure `BAD_BLOCK_PROOF`; only the handler that has the block in `unacknowledgedStreamedBlocks`; resend scheduled (`BN:PUB/PublisherHandler.java:345-360`) | supplier | transient |
| `PERSISTENCE_FAILED` | any provider reports `PersistedNotification(succeeded=false)` for a block with source PUBLISHER (`BN:PUB/LiveStreamPublisherManager.java:649-650`) | every handler, tracking cleared, `U` set to that block (bn-publisher-manager-3) | cool-down 15 s |
| `UNKNOWN` | never | | |

### 4. BN arbitration: who may send which block

#### 4.1 Decision per header

`LSPM.getActionForBlock(N, previousAction, handlerId)` (`BN:PUB/LiveStreamPublisherManager.java:286-303` (map)). For a
header (`previousAction == null`) the checks run in this order:

| # | Condition | Action | Wire effect |
|---|---|---|---|
| 0 | handler not registered | END_ERROR | `EndOfStream(ERROR)` |
| 1 | `N` in `blocksToResend` | winner of the `remove`: ACCEPT, and `activeResendBlocks[N] = P`; loser: SKIP | none / `SkipBlock(N)` |
| 2 | `N <= P` and `P - N <= 5` | SKIP_AND_ACK | `SkipBlock(N)` then `BlockAcknowledgement(P)` |
| 3 | `N <= P` and `P - N > 5` | END_DUPLICATE | `EndOfStream(DUPLICATE_BLOCK)` |
| 4 | `P < N < U` | SKIP (one-shot exception for blocks below `earliestManagedBlock` on a BN that has forwarded nothing) | `SkipBlock(N)` |
| 5 | `N == U` | CAS `U: N -> N+1`. Winner ACCEPT; loser SKIP, or SEND_BEHIND if `U` moved down | none / `SkipBlock(N)` |
| 6 | `N > U` | SEND_BEHIND | `BehindPublisher(P)` |

For a later batch of the same block (`previousAction == ACCEPT`): ACCEPT while the block's queue is still in
`queueByBlockMap`, otherwise SKIP. Any other previous action yields END_ERROR.

Consequences that follow directly from the table:

- The first header for block `U` wins the block. There is no content check and no comparison between publishers.
- `U` advances on every accepted header, so a publisher that is pipelining closed blocks can claim an unbounded run
  of block numbers ahead of persistence (x-security-4).
- Losers hold nothing: their batches are dropped after the envelope parse. Exactly one copy of each block is retained.
- A repeated header for the block the handler already holds (the CN's send-timeout retry) takes the
  `previousAction == ACCEPT` path, gets ACCEPT, and installs a fresh queue for the same block number
  (`BN:PUB/PublisherHandler.java:558`, `:810-815`) (bn-publisher-handler-11, cn-streaming-connection-3).

#### 4.2 What an acknowledgement number is

`P` is initialised at start from `storedBlocks.getLast().rangeEnd()` (`BN:PUB/LiveStreamPublisherManager.java:910-915`)
and then moves only in `handlePersisted`, to
`min(B, queueByBlockMap.firstKey() - 1, activeResendBlocks.firstKey() - 1, blocksToResend.first() - 1)`.
It is therefore "highest persisted block for which LSPM knows of no lower in-flight or resend block", not "highest
contiguous stored block" (bn-publisher-handler-4). The CN treats it as cumulative.

#### 4.3 Stall detection (the BN's only mid-block timeout)

`checkForStalledHandlers(M)` runs on every `endOfBlock(M)` (a handler thread) and every successful
`PersistedNotification(M)` (notification thread); there is no timer (`BN:PUB/LiveStreamPublisherManager.java:836-864`).
For each block `N` with an ACCEPT holder and no end marker:

- `M == N`: N was completed elsewhere. Queue dropped, holder gets `EndOfStream(TIMEOUT)`, no resend.
- `M > N + MaxFutureBlocksBeforeStalled` (default 3) and N is not a live resend: queue dropped, holder gets
  `EndOfStream(TIMEOUT)`, `scheduleResend(N)`.
- N is a live resend and `M > activeResendBlocks[N] + 3`: same, where `activeResendBlocks[N]` is `P` at claim time
  (bn-publisher-manager-4).

Because `endOfBlock` runs the stall check before it computes its return value, the publisher whose `end_of_block(M)`
triggered the stall receives `ResendBlock(N)` as the reply to that same message. With one publisher, or when all
publishers wait on the same block, nothing fires (gap-x-quiescence-idle-windows-1, cn-block-production-4).

### 5. Life of one block, hop by hop

Defaults that set the tempo: `blockStream.blockPeriod` = 2 s, `streamMode` = BLOCKS, `writerMode` = FILE_AND_GRPC
(`CN:C/BlockStreamConfig.java:42-53` (map)); back pressure exists only for BLOCKS + GRPC
(`CN:S/BlockStreamingBase.java:79-82` (map)).

| # | Hop | Thread | Mechanics, timeouts, conditions |
|---|---|---|---|
| 1 | Round admitted | CN handle thread | `HandleWorkflow.handleRound` calls `Buf.ensureNewBlocksPermitted()` first (`CN:A/workflows/handle/HandleWorkflow.java:319`). If the back-pressure future is set and not done, `cf.get()` with no timeout (`CN:S/BlockBufferService.java:722-746`). Interrupt or exception falls through (fail-open). |
| 2 | Block opened | handle thread, then BSM ForkJoin tasks | `BSM.startRound` with no open writer creates a writer and writes the `BlockHeader` (BSM:686-745 (map)). `GrpcBlockItemWriter.openBlock` calls `Buf.openBlock(N)` (`CN:S/GrpcBlockItemWriter.java:75-78`): new `BlockState`, `lastProducedBlockNumber = max`. A number that already exists and is closed is ignored; an existing open one is replaced (`CN:S/BlockBufferService.java:347-374`). In FILE_AND_GRPC the file leg runs first and an exception there keeps the item from the gRPC leg (cn-block-production-2). |
| 3 | Items appended | BSM sequential task (ForkJoin) | Serialised item bytes go to `Buf.addItem` (`:384-410`); silently dropped if the block is missing or closed. No signal to the streaming worker. |
| 4 | Items streamed while the block is open | `bn-conn-worker-<id>` (platform daemon) | Poll loop: `doWork()`, then `Thread.sleep(connectionWorkerSleepDuration = 10 ms)` when caught up (`CN:S/BlockNodeStreamingConnection.java:640-664`). Items are appended to a pending request; an open block is flushed after `maxRequestDelay` = 100 ms or at the 2 MiB soft limit. Each send is `call.sendRequest` on a per-connection virtual-thread executor with `future.get(timeout)`, `timeout = min(2000 ms + (bytes/1024 + 1) x 250 us, 30 s)` (`CN:S/BlockNodePublisherConnection.java:232-243`, `:561-568`). "SUCCESS" means the write call returned. Timeout: `future.cancel(true)`, then the whole block restarts from item 0 on the same stream; 3 timeouts in 60 s close the connection with `EndStream(ERROR)` (`:570-574`, `:756-766`; `CN:S/BlockNodeStreamingConnection.java:1071-1077`, `:1155-1168`). |
| 5 | BN receives a batch | Helidon per-stream virtual thread | Flow-control gate (section 2), then `handleBlockItemsRequest`. Header: arbitration (section 4.1). ACCEPT: new deque, `registerQueueForBlock` (clears stale proof and end marker, `queueByBlockMap.put`, `activeStreamHandlerByBlock.put`), `offer`, `signalDataReady()`. |
| 6 | Forwarding | `MessagingForwarderTask` (one virtual thread) | Picks the block it was last forwarding while its queue exists, else the lowest key of `queueByBlockMap` (`BN:PUB/LiveStreamPublisherManager.java:1609-1630`). Polls batches and publishes `BlockItems(items, N, isStart = first item is a header, isEnd = false)` to the item ring (512 slots, blocking publish). A batch whose last item is a `BlockProof` is split: the preceding items are forwarded, the proof is parked in `blockProofs[N]` and forwarding of N stops (`:1536-1556`). Strict head-of-line: blocks above the lowest in-flight one are buffered whole (x-performance-12). Idle wait 5 ms. |
| 7 | Block closed on the CN | handle thread, then `ForkJoinPool.commonPool()` | At the first round >= 2 s after the block's first round and only if the signer is ready, `endRound` writes the final state changes and `BlockFooter`, queues the block as pending and calls `sign(rootHash)` (BSM:958-1182, :1598-1617 (map)). The signature callback builds the proof (direct TSS, or an indirect state proof when a later block's signature arrives first), then `addItem(BLOCK_PROOF)` and `Buf.closeBlock(N)` (`CN:S/GrpcBlockItemWriter.java:108-116`). No timeout on a pending proof (cn-block-production-3). |
| 8 | Proof and `end_of_block` sent | CN worker | Within one poll (<= 10 ms) of `closeBlock`: last `block_items` (containing the proof), then `end_of_block(N)` as its own request. On success the worker CASes `streamingBlockNumber N -> N+1` (a failed CAS means a response moved the cursor) and loads the next block. The worker cannot pass an unclosed block, so proof latency for N delays N+1 and later. During catch-up it does not sleep and does not wait for any response between blocks. |
| 9 | Proof released | BN handler thread, then forwarder | `PH.handleEndOfBlock` adds N to `unacknowledgedStreamedBlocks`, calls `LSPM.endOfBlock(N)` and `closeBlock` (restarts the forwarder if it died). The forwarder, seeing `endBlocksReceived` contains N, a parked proof and an empty queue, removes the queue and markers and publishes `BlockItems(proof, N, isEnd = true)` (`BN:PUB/LiveStreamPublisherManager.java:1579-1599`). If the proof is parked but the queue is not empty, the block is discarded and rescheduled (`discardIfInconsistent`, `:1031-1052`). If no batch ended with a proof, neither branch applies and the block stays at the head of the forwarder (bn-publisher-handler-2). |
| 10 | Verification | item-ring thread, then one virtual thread per session | Session starts on the start-of-block batch (header number and SHA2_256 checked), hashes while streaming, accumulates all items in memory, on `isEnd` computes the root and verifies every recognised proof; a success waits in the ordering stage (500 us park loop) while `block > lastVerified + 1`; then `VerificationNotification(success, N, rootHash, block)` (`BN:VER/` (map)). No per-session timeout. Failures are not ordered. Live subscribers receive the same item batches unverified (bn-messaging-verify-persist-ack-7). |
| 11 | Notification transport | `messageForwarder` (one platform thread) | The notification is submitted to an unbounded executor queue and published by that single thread into the notification ring (32 slots; every handler is gating) (`BN:MSG/BlockMessagingFacilityImpl.java:537-565` (map)). The sender never blocks (bn-messaging-verify-persist-ack-5). |
| 12 | Persistence | `MessageHandler:` thread of files-recent | `Files.newOutputStream(finalPath)` (create or truncate in place), zstd, buffered, protobuf write, flush, close. No fsync, no temp file, no rename (`BN:REC/BlockFileRecentPlugin.java:434-448`). Then `PersistedNotification(N, succeeded, priority, source, hash)` (`:420-421`). files-historic writes the block a second time to staging on its own thread and reports per block only on failure (map). |
| 13 | Acknowledgement | LSPM notification thread plus common ForkJoin pool | `handlePersisted` (section 3, row 1). The fan-out is joined before the handler returns, and each `sendAcknowledgement` is a blocking socket write (bn-publisher-handler-3). On a successful write the handler clears `unacknowledgedStreamedBlocks <= ack`; on a failed write it shuts that handler down from this thread (`BN:PUB/PublisherHandler.java:299-335`). |
| 14 | Ack applied on the CN | gRPC reader thread | `acknowledgeBlocks(n, true)` (section 3). The freeze path's `acknowledgedThroughFuture` completes off this watermark. |
| 15 | Pruning | Buf worker (single thread, every `workerInterval` = 1 s) | `retentionThreshold = min(highestBuffered, highestAcked) - ackedBlocksToRetain(10) + 1`. An acked block is removed when it is below the threshold or the buffer exceeds `maxBlocks` (150) or `maxBytes` (15 GB). An unacked block is removed only when back pressure is not enabled and the buffer exceeds a ceiling (`CN:S/BlockBufferService.java:900-988`). After removal the CN cannot serve the block over gRPC again; there is no read-from-file path (cn-block-buffer-4, cn-block-buffer-2). |

Steady-state latency budget introduced by the mechanics above (not by network or CPU): up to 10 ms worker poll plus
up to 100 ms batching per open-block flush on the CN; up to 5 ms forwarder wait and the proof hold-back until
`end_of_block` on the BN; one separate small request per block for `end_of_block` (x-performance-3,
cn-streaming-connection-10).

### 6. Sequence diagrams

Participants are threads or components, not classes, where that matters.

#### 6.1 Happy path (one CN, one BN, live block N)

```mermaid
sequenceDiagram
    autonumber
    participant H as CN handle thread
    participant Sig as CN proof callback (commonPool)
    participant Buf as CN BlockBufferService
    participant W as CN worker (poll 10 ms)
    participant R as CN gRPC reader
    participant PH as BN PublisherHandler (stream thread)
    participant M as BN LSPM
    participant F as BN forwarder
    participant V as BN verification session
    participant P as BN files-recent
    H->>Buf: ensureNewBlocksPermitted (no wait unless back pressure)
    H->>Buf: openBlock(N), addItem(header), addItem(...)
    W->>PH: block_items [header N, ...] (flush at 100 ms or 2 MiB)
    PH->>M: getActionForBlock(N, null): CAS U from N to N+1, ACCEPT
    PH->>M: registerQueueForBlock(N), offer batch
    F->>V: BlockItems(N, isStart) via item ring
    W->>PH: block_items [...] (repeated)
    F->>V: BlockItems(N)
    H->>Buf: addItem(state changes, footer)
    H->>Sig: sign(rootHash N), next block N+1 opens at once
    Sig->>Buf: addItem(proof), closeBlock(N)
    W->>PH: block_items [..., proof]
    F->>F: park proof in blockProofs[N]
    W->>PH: end_of_block(N)
    PH->>M: endOfBlock(N) returns ACCEPT(N)
    W->>W: CAS cursor N to N+1
    F->>V: BlockItems(proof, isEnd)
    V->>V: root hash, verify proof, wait for order
    V->>P: VerificationNotification(N, success) via unbounded queue and 32-slot ring
    P->>P: write N.blk.zstd at final path, close, no fsync
    P->>M: PersistedNotification(N, true, hash)
    M->>M: ack = min(N, lowest in-flight - 1, lowest resend - 1), P = ack
    M-->>R: BlockAcknowledgement(ack, hash) to every handler
    R->>Buf: acknowledgeBlock(ack): watermark = max(old, ack)
    Note over Buf: next 1 s tick: prune blocks below ack - 10 + 1
```

#### 6.2 Two CNs publish the same block to one BN

```mermaid
sequenceDiagram
    autonumber
    participant A as CN A worker
    participant B as CN B worker
    participant HA as BN handler A
    participant HB as BN handler B
    participant M as BN LSPM
    participant F as BN forwarder
    A->>HA: block_items [header N, ...]
    HA->>M: getActionForBlock(N): CAS U N to N+1 wins, ACCEPT
    B->>HB: block_items [header N, ...]
    HB->>M: getActionForBlock(N): P < N < U, SKIP
    HB-->>B: SkipBlock(N), handler B state reset
    Note over B: reader: if cursor == N then CAS to N+1,<br/>else the skip is ignored
    B->>HB: block_items [more of N] (already in flight)
    Note over HB: no current block: batch dropped,<br/>publisher_stream_sets_dropped++
    B->>HB: end_of_block(N) (if already sent)
    Note over HB: no current block: ignored, INFO log
    B->>HB: block_items [header N+1, ...]
    HB->>M: getActionForBlock(N+1): CAS U N+1 to N+2 wins, ACCEPT
    Note over F: head-of-line on N: block N+1 from B is<br/>queued whole until N is forwarded
    A->>HA: block_items [..., proof], end_of_block(N)
    F->>F: forward N proof with isEnd, then start N+1
    Note over M: verification and persistence of N
    M-->>A: BlockAcknowledgement(N)
    M-->>B: BlockAcknowledgement(N)
    Note over A,B: both CNs set their ack watermark to N.<br/>B never had its copy of N compared with A's
```

Variant, winner goes silent mid-block: A stops sending after the header of N. B continues to win and complete
N+1, N+2, N+3 (all queued behind N, none forwarded, none acked). When B sends `end_of_block(N+4)`, `endOfBlock`
runs the stall check on B's handler thread: `N+4 > N + 3`, so N's queue is dropped, A receives
`EndOfStream(TIMEOUT)` (and is closed 10 ms later), N is added to `blocksToResend`, and the reply to B's
`end_of_block(N+4)` is `ResendBlock(N)`. B rewinds its cursor to N if N is still in its buffer, re-sends N (ACCEPT
through rule 1), then walks N+1.. again and receives `SkipBlock` for each block the BN still holds in flight. With
2 s blocks the earliest detection is about 8 s after A stalls; with no second publisher it never happens.

#### 6.3 BN behind the CN

Case shown: the CN starts at its latest produced block L because it has no fresh `nextExpectedBlock` (probe older
than 2 s, or the BN reported -1), while the BN expects `U < L`.

```mermaid
sequenceDiagram
    autonumber
    participant Mon as CN monitor (200 ms)
    participant W as CN worker
    participant R as CN gRPC reader
    participant Buf as CN buffer
    participant PH as BN handler
    participant M as BN LSPM
    participant BF as BN backfill
    Mon->>PH: serverStatus (separate connection, 1 s timeout)
    PH-->>Mon: nextExpectedBlock = U or -1
    Mon->>W: new connection, initialBlock = wantedBlock or -1
    W->>W: cursor -1: start at lastProduced L
    W->>PH: block_items [header L, ...]
    PH->>M: getActionForBlock(L): L > U, SEND_BEHIND
    PH-->>R: BehindPublisher(P), handler state reset
    PH->>M: notifyBehindPublisher(P+1, L)
    Note over PH: later batches of L: dropped
    alt block P+1 is in the CN buffer
        R->>W: cursor = P+1
        W->>PH: block_items [header P+1 ...] ... end_of_block (pipelined, no sleep, closed blocks)
        Note over PH,M: P+1 below U: SkipBlock per block until U,<br/>then ACCEPT. Acks follow persistence
    else P+1 is below the lowest buffered block
        R->>PH: EndStream(TOO_FAR_BEHIND, earliest = lowest buffered, latest = CN highest acked)
        R->>R: close, node cool-down 15 s
        alt earliest >= 0 and latest >= earliest and latest > P
            PH->>BF: NewestBlockKnownToNetworkNotification(latest)
        else numbers invalid or latest <= P
            Note over PH: handler shuts down, no backfill trigger
        end
    else P+1 absent but not below the lowest buffered block
        R->>PH: EndStream(ERROR)
        R->>R: close, node cool-down 15 s
    end
```

Notes:

- When the probe is fresh and `U` is inside the CN buffer, none of this happens: the stream starts at `U`
  (`CN:S/BlockNode.java:560-575`) and catches up by pipelining closed blocks.
- `BehindPublisher` carries `P`, not `U - 1`. When other publishers hold blocks `P+1 .. U-1` in flight, the CN
  re-sends them and gets one `SkipBlock` each; in pipelined catch-up most of those skips arrive after the cursor has
  moved on and are ignored, so the blocks are uploaded in full and discarded (cn-streaming-connection-8).
- Pipelined headers above `U` each produce another `BehindPublisher`; the CN ignores those within 5 s of the one it
  acted on and closes with `EndStream(RESET)` after more than 3 accepted in 30 s.
- A BN whose `nextExpectedBlock` is below the CN buffer is filtered out at selection time and no stream is opened,
  so it never receives `TOO_FAR_BEHIND` on that path. It is cooled 15 s when 30 or more blocks behind, 30 s when 53
  or more, and not cooled at all when 1 to 29 behind (`CN:S/BlockNodeConnectionManager.java:1386-1397`;
  thresholds per map) (cn-connection-manager-6).
- CN retention: acked blocks are kept for `ackedBlocksToRetain` = 10 blocks, so a BN that lags a healthy network by
  more than about 20 s cannot be served by a CN whose blocks were acked elsewhere (cn-block-buffer-4).

#### 6.4 CN behind the BN

```mermaid
sequenceDiagram
    autonumber
    participant W as CN worker
    participant R as CN gRPC reader
    participant Buf as CN buffer
    participant PH as BN handler
    participant M as BN LSPM
    W->>PH: block_items [header N, ...]
    PH->>M: getActionForBlock(N)
    alt N <= P and P - N <= 5 (SKIP_AND_ACK)
        PH-->>R: SkipBlock(N)
        PH-->>R: BlockAcknowledgement(P)
        R->>Buf: watermark = max(old, P)
        R->>W: cursor = max(cursor, P+1)
    else N <= P and P - N > 5 (END_DUPLICATE)
        PH-->>R: EndOfStream(DUPLICATE_BLOCK, block_number = P)
        R->>Buf: watermark = max(old, P), no cursor jump
        R->>R: close, no cool-down
        Note over R: next monitor tick: status probe, new stream<br/>starts at nextExpectedBlock if the probe is fresh
        Note over PH: socket closed 10 ms after the send
    else P < N < U (SKIP)
        PH-->>R: SkipBlock(N)
        R->>W: cursor N to N+1 if still at N
    end
    Note over M: meanwhile another publisher's block K is persisted
    M-->>R: BlockAcknowledgement(K) (broadcast to all handlers)
    R->>Buf: watermark = max(old, K), even if this CN has not produced K
    R->>W: K > cursor or K > lastProduced: cursor = K+1
    Note over W: block K+1 not in buffer yet: worker idles on block == null,<br/>polling every 10 ms until the CN produces it
```

Notes:

- The ack broadcast is what keeps a lagging CN from re-sending: any ack above its cursor moves the cursor to
  `ack + 1`. The same broadcast sets the buffer watermark above what the CN has produced, so blocks it produces
  later with numbers `<= K` are treated as acknowledged without ever being sent (`CN:S/BlockBufferService.java:531-549`;
  cn-streaming-connection-1, x-safety-12).
- When the cursor jumps while the worker is mid-block, the worker abandons that block at the top of the next
  `doWork` without sending `end_of_block`. If this CN held ACCEPT for it, the BN learns only from the next header
  with a different number (`blockIsEnding`, resend scheduled when `P < N < U`).
- If the reconnect after `DUPLICATE_BLOCK` again starts at the CN's latest produced block (probe expired or -1) and
  that is still more than 5 below `P`, the cycle repeats without cool-down until the sixth `EndOfStream` in 30 s,
  which costs a 30 s cool-down (cn-streaming-connection-6).
- A BN ahead of the CN (`nextExpectedBlock > lastProduced`) is selected only when no priority group has an in-range
  candidate; the stream then idles until the CN produces that block (map: cn-connection-manager, section 6.2).

#### 6.5 BN restart mid-block

The BN has no shutdown hook and no drain phase (bn-server-runtime-2, bn-server-runtime-4), so SIGTERM and a crash
look the same on the wire: no `EndOfStream`, the socket resets.

```mermaid
sequenceDiagram
    autonumber
    participant W as CN worker
    participant R as CN gRPC reader
    participant Mon as CN monitor (200 ms)
    participant Buf as CN buffer
    participant BN as BN (old process)
    participant BN2 as BN (new process)
    W->>BN: block_items [header N, ...] (ACCEPT, queued, partly forwarded)
    Note over BN: process exits. Lost: queue of N, blocks received but not yet<br/>persisted, verification sessions, all LSPM tracking
    BN--xR: TCP reset
    R->>R: onError: close(CONNECTION_ERROR), no EndStream
    Note over R: teardown: completeRequests up to 3 s, client close,<br/>executor await up to 5 s, then Mgr.notifyConnectionClosed
    R->>Mon: active ref cleared, node cool-down 15 s
    Note over W: a send in flight fails or times out. Worker exits on terminal state
    Note over BN2: start: P = end of last stored range (from file names),<br/>U = P+1, nextExpectedBlock not published (-1)
    Mon->>BN2: after cool-down: serverStatus
    BN2-->>Mon: nextExpectedBlock = -1 (in range by rule)
    Mon->>BN2: open stream. New worker starts at lastProduced L
    W->>BN2: block_items [header L, ...]
    BN2-->>R: BehindPublisher(P) (L > U), publishes nextExpected = P+1
    alt P+1 still in the CN buffer
        R->>W: cursor = P+1
        W->>BN2: P+1 ... L pipelined from the buffer (complete blocks, from their headers)
        BN2-->>R: BlockAcknowledgement as each is persisted
    else P+1 already pruned (acked more than 10 blocks ago, or dropped in FILE_AND_GRPC)
        R->>BN2: EndStream(TOO_FAR_BEHIND)
        Note over BN2: backfill only if latest (CN acked) > P and numbers valid
    end
```

Notes:

- There is no partial-block resume in the protocol. Block N restarts from its header.
- What the CN still holds decides the outcome. Blocks above the CN's ack watermark are in the buffer (unless
  pruned in the default FILE_AND_GRPC mode after more than 150 blocks). Blocks the old BN process acknowledged are
  kept for 10 more acked blocks only. If the old process acknowledged block K and the write of K did not reach the
  disk, the new process still counts `K.blk.zstd` as stored from its file name, `P` starts at or above K, and
  neither side re-sends K (bn-messaging-verify-persist-ack-1).
- With another BN configured, the monitor does not wait for the 15 s cool-down; it runs a forced selection over the
  remaining candidates on its next tick (section 6.6). When the restarted BN is the higher-priority node, the CN
  switches back to it as soon as it is a candidate and the 10 s global cool-down has passed (cn-connection-manager-2).
- If several CNs reconnect, each starts at its own latest block and each receives `BehindPublisher(P)`; the first
  header for `P+1` wins and the others get `SkipBlock`.

#### 6.6 CN failover between BNs

```mermaid
sequenceDiagram
    autonumber
    participant W1 as CN worker (conn to BN1)
    participant R1 as CN reader (conn to BN1)
    participant Mon as CN monitor (200 ms)
    participant Buf as CN buffer
    participant BN1 as BN1
    participant BN2 as BN2
    participant W2 as CN worker (conn to BN2)
    alt unplanned: error, EndOfStream, 3 send timeouts in 60 s, high latency
        BN1--xR1: reset, or EndOfStream(code, block_number = P1)
        R1->>Buf: for EndOfStream: watermark = max(old, P1)
        R1->>R1: close (EndStream only for CN-initiated reasons), teardown up to about 10 s
        R1->>Mon: notifyConnectionClosed: active ref = null, BN1 cool-down 0, 15 or 30 s
        Mon->>BN2: forced selection: serverStatus to each candidate of the best priority group in parallel
        BN2-->>Mon: nextExpectedBlock = U2
        Mon->>Mon: in range if U2 == -1 or U2 >= lowest buffered block. Random pick among in-range nodes
        Mon->>BN2: new connection (initialBlock = U2), initialize up to 3 s, ACTIVE, worker starts
    else planned: higher priority available, config change, periodic reset (24 h), buffer at action stage
        Mon->>BN2: non-forced selection (skipped inside the 10 s global cool-down), probe, connect, ACTIVE
        Mon->>W1: closeAtBlockBoundary(reason)
        W1->>BN1: rest of the current block, end_of_block
        W1->>BN1: EndStream(RESET, earliest, latest acked), then close
        Note over W1,BN2: both connections stream for up to one block
    end
    W2->>BN2: block_items [header U2 ...] or header of lastProduced when U2 is -1 or stale
    alt BN2 already has these blocks from other CNs
        BN2-->>W2: SkipBlock, SkipBlock + BlockAcknowledgement(P2), or broadcast BlockAcknowledgement(P2)
        W2->>Buf: watermark = max(old, P2): blocks sent only to BN1 and never acked there now count as acked
    else BN2 needs them
        BN2-->>W2: ACCEPT, later BlockAcknowledgement
    end
```

Notes:

- Detection time depends on the failure: a reset is immediate; a BN that stops reading costs 3 send timeouts of
  about 2 s or more each; a BN that reads but never acknowledges is not detected on the connection at all and is
  left to the buffer action stage, which never helps with a single configured BN (cn-streaming-connection-2).
  Teardown before the manager is notified can add up to about 2 s + 3 s + 5 s (cn-streaming-connection-5).
- There is no warm standby and no state carried across: the new stream's start block comes from BN2's status
  answer, not from the CN's first unacknowledged block (cn-connection-manager-7, spec-conformance-13).
- With `minAcksRequiredPerBlock` = 1 the ack watermark is global, not per BN. An ack from BN2 covers blocks the CN
  streamed only to BN1.
- Probes are parallel inside a priority group and sequential across groups; a dead group costs up to 4.5 s on the
  single monitor thread before the next group is tried (map: cn-connection-manager, section 6.2).
- If BN2 lags the CN buffer it is out of range; nothing is sent to it and it must catch up by other means.

#### 6.7 Buffer saturation and back pressure

Two independent back-pressure mechanisms exist. BN to CN: the BN handler stops reading (flow-control budget or
penalty), which surfaces on the CN as send timeouts. CN internal: the unacknowledged buffer fills, which in
BLOCKS + GRPC blocks the handle thread and in every other mode drops blocks.

```mermaid
sequenceDiagram
    autonumber
    participant H as CN handle thread
    participant Buf as CN buffer worker (1 s)
    participant Mon as CN monitor (200 ms)
    participant W as CN worker
    participant PH as BN handler
    participant M as BN LSPM
    Note over PH,M: BN keeps accepting blocks but acks stop<br/>(wedged block, slow persistence, blocked notification ring)
    W->>PH: blocks N, N+1, ... (sends succeed)
    Buf->>Buf: tick: unacked count / 150 reaches 50 % (about 150 s at 2 s blocks)
    Mon->>Mon: isBufferUnhealthy: at action stage and not decreasing
    Mon->>W: if another candidate exists: connect to it, closeAtBlockBoundary(BUFFER_SATURATION)
    W->>PH: end_of_block, EndStream(RESET), close. Old node cool-down 15 s
    Note over Mon: single BN, or all others cooling or out of range: no switch
    Buf->>Buf: tick: unacked = 150 (about 300 s), or bytes >= 15 GB, or 5 unclosed blocks
    alt streamMode BLOCKS and writerMode GRPC
        Buf->>Buf: enableBackPressure: new CompletableFuture
        H->>Buf: next handleRound: ensureNewBlocksPermitted blocks, no timeout
        Note over H: no rounds handled on this node: no user, freeze or config transactions
        M-->>W: BlockAcknowledgement(K) arrives (reader thread updates watermark)
        Buf->>Buf: tick: prune acked blocks. Release only when max saturation <= 85 % (127 unacked or fewer)
        Buf-->>H: future completed, round proceeds
    else any other mode, including the default FILE_AND_GRPC
        Buf->>Buf: each tick: while map size > 150 or bytes > 15 GB remove oldest unacked block (TRACE log, WARN if open)
        Note over Buf: removed blocks cannot be sent over gRPC again.<br/>The local block file is the only CN copy
    end
```

BN-side throttling leg (not shown above): every 10 ms LSPM refills each handler's budget to
`perHandlerMessageBudget` = 100 requests; when the sum of consumed budget reaches `totalMessageBudgetPerInterval` =
1000 it zeroes all budgets and returns; 15 exhausted intervals in a row earn a penalty of 30 s times the penalty
count (map: `BN:PUB/LiveStreamPublisherManager.java:1394-1484`). A parked handler keeps any ACCEPT it holds. On the CN
the blocked write times out after about 2 to 2.5 s for a 2 MiB request, the block restarts from its header on the
same stream, and the third timeout in 60 s closes the connection with `EndStream(ERROR)` and a 15 s cool-down
(bn-publisher-handler-1, bn-publisher-handler-6, cn-streaming-connection-3, x-performance-1).

Notes on the CN leg:

- The gate is checked once per round and the saturation result is recomputed once per second, so a node working
  through a backlog of rounds can overshoot `maxBlocks` between ticks.
- The in-progress facet (blocks opened, not closed, and not the newest) saturates at `maxInProgressBlocks` = 5 and
  engages the same back pressure, but never triggers a BN switch (cn-block-buffer-3, gap-x-tss-proof-liveness-2).
- The blocked state survives a restart: unacked closed blocks are written to the buffer snapshot at shutdown and
  on each state save and reloaded as unacked (cn-block-buffer-1, cn-tests-4).
- Release needs real ack progress of at least 23 blocks from a full buffer (150 down to 127); any single ack number
  from any connected BN provides it, since the watermark is a `max`.

### 7. Durability and acknowledgement guarantee at each hop

"Ack" in the table means a positive confirmation that the next hop has taken responsibility. Where the column says
"none", the upstream hop continues on the assumption that the downstream hop succeeded.

| # | Hop | Where the block lives after the hop | Confirmation given to the sender | Survives CN process crash | Survives BN process crash | Survives BN host or power loss | Notes |
|---|---|---|---|---|---|---|---|
| 1 | Handle thread to BSM pipeline | CN heap (ForkJoin tasks) | `worker.sync()` at block close only | no (regenerated by PCES replay from the last saved state) | n/a | n/a | a pipeline exception poisons all later blocks (cn-block-production-2) |
| 2 | Pipeline to block file (FILE, FILE_AND_GRPC) | JVM buffers (up to 4 MB), then page cache at close; `.mf` marker | return of `close()`; no fsync of file or directory | file contents as far as the OS wrote them; file is rewritten in place on replay | n/a | n/a | never read back into the stream (cn-block-production-6) |
| 3 | Pipeline to `BlockBufferService` | CN heap | none; calls are silent no-ops when the service is not started or the block is closed or missing | only closed, unacked blocks present in the last snapshot (written at each state save, default every 900 s, and at shutdown; non-atomic, no fsync) | n/a | n/a | open blocks are never snapshotted (cn-block-buffer-6, cn-block-buffer-7, cn-block-production-12) |
| 4 | Buffer to socket (`sendRequest`) | CN heap plus kernel and HTTP/2 buffers | the write call returned within the timeout; nothing from the peer | buffer copy only, as in row 3 | no | no | a timeout re-sends the block from its header on the same stream |
| 5 | Socket to `PH.onNext` | BN heap (inbound frame queue, then the request object) | none | CN copy as in row 3 | no | no | handler may be parked by flow control with data unread |
| 6 | Handler to per-block deque | BN heap; one deque per accepted block, no bound on the number of blocks | implicit: absence of `SkipBlock`, `BehindPublisher`, `EndOfStream`. No positive signal | CN copy as in row 3 | no | no | ACCEPT is first-header-wins with no content check |
| 7 | `end_of_block` accepted | BN heap; proof released to verification | none, or `ResendBlock(R)` for a different block | CN copy | no | no | not validated against proof presence or block number |
| 8 | Forwarder to item ring to verification session | BN heap (session accumulates the whole block) | none to the CN. Failure types map to resend, supplier `EndOfStream(BAD_BLOCK_PROOF)`, or `EndOfStream(ERROR)` to all | CN copy | no | no | also delivered to live subscribers before verification |
| 9 | Verified block to notification queue and ring | BN heap (unbounded queue in front of a 32-slot ring) | none | CN copy | no | no | a handler exception skips the notification without retry (map) |
| 10 | files-recent write | BN page cache, file at its final path | `PersistedNotification(succeeded = true)` after `close()`; no fsync, no atomic rename | CN copy | yes for a completed write; a write in progress leaves a truncated file that is counted as stored at restart | not guaranteed within the OS write-back window; a truncated or empty file is still counted as stored by name | bn-messaging-verify-persist-ack-1, bn-messaging-verify-persist-ack-10 |
| 11 | `BlockAcknowledgement(ack)` sent | as row 10 for blocks the BN stored; `ack` can cover block numbers LSPM has no record of as missing | the wire ack. Means: some provider reported success for a block >= ack and LSPM knows of no in-flight or resend block at or below ack | CN copy | as row 10 | as row 10 | sent to every connected publisher, including ones that never sent the block; any provider's success counts (gap-bn-optional-plugins-ack-path-4) |
| 12 | Ack applied on the CN | CN buffer watermark `max(old, n)` | none back to the BN | watermark is in memory only; snapshot blocks reload as unacked | n/a | n/a | hash ignored; no bound; one BN's number is final with `minAcksRequiredPerBlock` = 1 (cn-streaming-connection-1, x-safety-12) |
| 13 | Prune on the CN | removed from the CN buffer once below `ack - 10 + 1`, or over the ceilings | n/a | the block file (FILE_AND_GRPC) is the only CN copy; in GRPC mode there is none | BN copy as row 10 | BN copy as row 10 | from here on a lost BN copy can only be repaired from another BN, another CN that still holds the block, or the upload bucket |
| 14 | Freeze round | as rows 3 and 10 | handle thread waits up to `hedera.nowFrozenWriteTimeout` = 60 s for pending proofs and then, only if a streaming connection is active at that instant, for the ack watermark to reach the freeze block; on timeout it logs and proceeds (`CN:A/Hedera.java:1799-1874`) | closed unacked blocks are in the shutdown snapshot | as row 10 | as row 10 | x-lifecycle-upgrade-1, x-safety-11 |

Reading the table as a chain: the only positive, block-specific confirmation in the whole path is row 11, and it is
issued after row 10, which is a buffered write without fsync. Between rows 4 and 11 the CN has no signal other than
the absence of a negative response, and no deadline on that absence (cn-streaming-connection-2). After row 13 the
CN has discarded the only copy it can stream. The end-to-end guarantee the code provides at the moment a CN prunes
block N in the default configuration is therefore: "one BN process, at some point, closed a file for some block
numbered at least N after verifying it, and had no bookkeeping entry for a missing block at or below N".
