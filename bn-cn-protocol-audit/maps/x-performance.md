# X-PERFORMANCE: one block, from production on a CN to acknowledgement by a BN

Scope: wire efficiency and pipeline cost of the CN -> BN publish protocol. Static read of
BN HEAD 232ca055 and CN HEAD 5c0d5a8c. Nothing was executed.

Path aliases used below

- `CN:S/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:B/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/`
- `CN:C/` = `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`
- `BN:P/` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`
- `BN:M/` = `BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/`
- `BN:V/` = `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/`
- `BN:R/` = `BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/`
- `BN:A/` = `BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/`

Library caveat. Both repos build against PBJ 0.16.x (`CN:settings.gradle.kts:8` = 0.16.2,
`BN:settings.gradle.kts:6` = 0.16.4) and Helidon 4.5.x (`CN:hiero-dependency-versions/build.gradle.kts:17`
= 4.5.4, `BN:hiero-dependency-versions/build.gradle.kts:11` = 4.5.6). The only library sources
available locally were PBJ 0.14.0 and Helidon 4.3.4. Every statement below marked **[lib]** was
read from those older sources and must be re-confirmed against the shipped versions.

---

## 1. Topology that determines bandwidth

- A CN holds **exactly one active streaming connection** (`activeStreamingConnectionRef`,
  `CN:S/BlockNodeConnectionManager.java:82`). It uploads full blocks to one BN only.
- Extra BNs are contacted only as **observers** (ack-only, `AcknowledgeOnly` request) and only when
  `blockStream.buffer.minAcksRequiredPerBlock > 1` (default **1**, so default = zero observers;
  `CN:S/BlockNodeConnectionManager.java:918-936`, `CN:C/BlockBufferConfig.java`).
- Each connection builds its **own `WebClient` and `PbjGrpcClient`**
  (`CN:S/BlockNodeClientFactory.java:97-104`), so one TCP connection carries exactly one HTTP/2
  stream. There is no HTTP/2 inter-stream head-of-line blocking, only TCP-level.
- A BN accepts any number of publishers but takes each block from **one** of them:
  first header for `nextUnstreamedBlockNumber` wins a CAS
  (`BN:P/LiveStreamPublisherManager.java:1099-1130`, `:1220-1229`); every other publisher gets
  `SkipBlock`.

Consequence: network-wide, a block is uploaded in full once per BN that has at least one
publisher. Redundancy is the losers' prefix only (section 6).

---

## 2. End-to-end sequence for block N

```mermaid
sequenceDiagram
    autonumber
    participant H as CN handle thread
    participant FJ as CN ForkJoinPool (Parallel/SequentialTask)
    participant BUF as CN BlockBufferService / BlockState
    participant W as CN bn-conn-worker (platform thread)
    participant VT as CN virtual thread (per request)
    participant NET as TCP + HTTP/2 (1 stream)
    participant HC as BN Helidon connection thread = PublisherHandler.onNext
    participant FWD as BN MessagingForwarderTask (virtual thread)
    participant RING as BN block-item Disruptor (512)
    participant VER as BN BlockHasher/BlockVerifier
    participant NOTE as BN notification Disruptor (32)
    participant FS as BN BlocksFilesRecent handler thread
    participant MGR as BN LiveStreamPublisherManager.handlePersisted

    H->>FJ: writeItem(item) -> ParallelTask serialises
    FJ->>BUF: SequentialTask: hash leaf, writer.writePbjItemAndBytes
    Note over BUF: FILE_AND_GRPC: gzip file write + buffer add
    loop every <=10 ms when idle, batches flushed every >=100 ms
        W->>BUF: bufferedItem(itemIndex)
        W->>VT: sendRequest(BlockItemSet) submit + Future.get(timeout)
        VT->>NET: PBJ toBytes -> zstd -> BufferData -> DATA frame(s)
    end
    NET->>HC: gRPC message (decompress, parse Unparsed)
    HC->>HC: getActionForBlock: ACCEPT (winner) or SKIP (loser)
    HC->>FWD: queue.offer(batch); signalDataReady
    FWD->>RING: sendBlockItems (proof item withheld)
    RING->>VER: BlockSessionHandler -> session deque -> hasher (200 us poll)
    H->>BUF: TSS signature ready: proof item + closeCompleteBlock
    W->>VT: request with proof (sent immediately, block closed)
    W->>VT: BlockEnd request (separate message)
    NET->>HC: proof batch, then BlockEnd
    HC->>FWD: endBlocksReceived.add(N)
    FWD->>RING: proof batch with endOfBlock=true
    VER->>NOTE: VerificationNotification (via messageForwarder executor)
    NOTE->>FS: handleVerification: zstd + write file (no fsync)
    FS->>NOTE: PersistedNotification (via messageForwarder executor)
    NOTE->>MGR: handlePersisted -> lastPersisted=N
    MGR->>NET: BlockAcknowledgement(N, rootHash) to ALL handlers (parallelStream)
    NET->>W: onNext(ack) on Helidon client reader -> buffer ack watermark
```

---

## 3. CN send pipeline

### 3.1 Production and buffering

| Step | Code | Cost |
|---|---|---|
| Item serialised once, in parallel | `ParallelTask.onExecute` `CN:B/impl/BlockStreamManagerImpl.java:1689` | `toBytes(item).toByteArray()`: 2 allocations of item size |
| Leaf hashed, item handed to writer, strictly in order | `SequentialTask.onExecute` `:1727-1753` | SHA-256 leaf hash; `Bytes.wrap(serialized)` (no copy) |
| File writer (default `writerMode=FILE_AND_GRPC`, `CN:C/BlockStreamConfig.java`) | `CN:S/FileAndGrpcBlockItemWriter.java:62` | `bytes.toByteArray()` copy, then Buffered -> GZIP -> Buffered stream (`CN:S/FileBlockItemWriter.java:373-375`) |
| gRPC buffer | `CN:S/GrpcBlockItemWriter.java:102-106` -> `BlockBufferService.addItem` `CN:S/BlockBufferService.java:384-410` -> `BlockState.addSerializedItem` `CN:S/BlockState.java:149-184` | no copy; `ConcurrentHashMap<Integer,BufferedItem>` put (boxed key + record) |
| Proof | `CN:B/impl/BlockStreamManagerImpl.java:1521-1524` | proof item written then `closeCompleteBlock()` immediately |

Streaming is **per item as produced**, not per completed block: the worker reads items out of an
open `BlockState` while the handle thread is still appending.

### 3.2 Worker loop (`ConnectionWorkerLoopTask`, one platform thread `bn-conn-worker-*` per connection)

`CN:S/BlockNodeStreamingConnection.java:631-669`, `doWork` `:678-804`.

```mermaid
stateDiagram-v2
    [*] --> SwitchBlock
    SwitchBlock --> Sleep10ms: block == null
    SwitchBlock --> Collect: block available
    Collect --> Collect: item fits (est. bytes < softLimit)
    Collect --> Send: next item would reach softLimit (2 MB)
    Collect --> MaybeFlush: no more items right now
    MaybeFlush --> Send: block closed AND all items collected
    MaybeFlush --> Send: now - lastSend >= maxRequestDelay (100 ms)
    MaybeFlush --> Sleep10ms: otherwise, caught up
    Send --> Collect: SUCCESS
    Send --> SwitchBlock: TIMEOUT -> resetForBlockStart(retry)
    Send --> [*]: error -> close()
    MaybeFlush --> BlockEnd: pending empty, block closed, all sent
    BlockEnd --> SwitchBlock: streamingBlockNumber CAS N -> N+1
    Sleep10ms --> SwitchBlock
```

Flush triggers (`maybeSendPendingRequest` `:829-852`):

1. estimated request bytes would reach `messageSizeSoftLimitBytes` (default 2 MiB,
   `CN:S/config/BlockNodeConfiguration.java:17`); estimate = sum(item) + 5 B/item + 100 B
   (`streamingRequestItemPaddingBytes`, `streamingRequestPaddingBytes`);
2. block closed and every item collected;
3. `now - lastSendTimeMillis >= blockNode.maxRequestDelay` (default **100 ms**).

The class javadoc (`:596-603`) also lists "request contains the block proof" as a trigger; the
code has no such branch. It holds in practice only because the block is closed right after the
proof is appended.

Sleep: `blockNode.connectionWorkerSleepDuration` (default **10 ms**) whenever the worker has
consumed every available item (`:653-657`, `:803`). There is no wake-up signal from
`addItem`/`closeBlock`; it is pure polling.

Hard limit: `blockNode.defaultMessageHardLimitBytes` = 131,072,000 (125 MB). An item above it
closes the connection (`:734-759`).

### 3.3 One request on the wire

`sendRequest` `CN:S/BlockNodePublisherConnection.java:526-616`:

1. `BlockItemSetBytes` built from `pendingRequestItems.stream().map(...).toList()` (`:973-977`),
   wrapping the stored `Bytes` (no copy); `req.protobufSize()` walks all items.
2. Submit a lambda to `blockingIoExecutor` = `Executors.newVirtualThreadPerTaskExecutor()`
   (`CN:B/BlockStreamModule.java:79-82`), then `future.get(timeoutMillis)` (`:561-568`).
   Two thread hand-offs per request; the worker is blocked meanwhile, so **at most one request
   is in flight**.
3. On the virtual thread, PBJ `PbjGrpcCall.sendRequest` **[lib 0.14.0]**:
   `requestCodec.toBytes(request)` (copy 1 of all payload bytes) -> `compress` (new array) ->
   `BufferData.create(5+len)` + `bytes.toByteArray()` (copy) + `write` (copy) ->
   `clientStream.writeData` -> Helidon splits by peer `MAX_FRAME_SIZE` and by flow-control window,
   blocking in `blockTillUpdate` when the window is exhausted **[lib 4.3.4]**.
4. Timeout = `min(2000 ms + ceil(KB) * 250 us, 30000 ms)` (`:232-241`;
   `operationTimeout.baseMillis/microsPerKilobyte/maxMillis`). 2 MiB request -> 2512 ms.
5. On timeout: `future.cancel(true)` (`:573`) interrupts the virtual thread; 3 timeouts within
   60 s close the connection (`operationTimeout.maxTimeoutsPerWindow`, `timeoutWindowDuration`),
   otherwise the worker rewinds to item 0 of the block and resends on the same stream
   (`CN:S/BlockNodeStreamingConnection.java:1071-1077`, `:1155-1168`).

End of block = **two more round trips through step 2**: the last items request, then a separate
`BlockEnd` request (`sendBlockEnd` `:859-904`).

### 3.4 Per-byte copy count on the CN (default FILE_AND_GRPC + ZSTD)

| # | Where | Kind |
|---|---|---|
| 1 | `BlockItem.PROTOBUF.toBytes` | serialise |
| 2 | `.toByteArray()` (`BlockStreamManagerImpl:1689`) | copy |
| 3 | `bytes.toByteArray()` for the file writer (`FileAndGrpcBlockItemWriter:62`) | copy |
| 4 | gzip into block file | compress #1 |
| 5 | request `toBytes` **[lib]** | copy |
| 6 | zstd per gRPC message **[lib]** | compress #2 |
| 7 | `toByteArray` + `BufferData.write` **[lib]** | 1-2 copies |

Roughly 5-6 heap copies and two independent compressions of every block byte, plus one SHA-256
leaf hash. Serialisation itself happens once (good). For a 20 MiB block
(`blockStream.maxBlockSizeBytes` = 20,971,520) that is on the order of 100+ MB of transient
allocation per block on the CN.

### 3.5 Transport settings on the CN

- Compression: `blockNode.grpcCompressionType` default **ZSTD**
  (`CN:C/BlockNodeConnectionConfig.java:89`), passed as PBJ encoding name `"zstd"`
  (`CN:S/BlockNodeClientFactory.java:116-126`). Neither repo registers a zstd gRPC
  compressor in application code; it must come from the PBJ runtime. In PBJ 0.14.0 the call
  silently falls back to `identity` if the named compressor is absent **[lib]**. Compression
  is per message with no shared context.
- HTTP/2 client: `BlockNodeHelidonHttpConfiguration` only overrides what `block-nodes.json`
  supplies (`CN:S/config/BlockNodeHelidonHttpConfiguration.java`); otherwise Helidon defaults
  **[lib 4.3.4]**: `initialWindowSize` 65,535, `maxFrameSize` 16,384,
  `flowControlBlockTimeout` 15 s, `ping` false, `priorKnowledge` false.
  These govern the BN -> CN direction (tiny acks). CN -> BN is governed by the BN's settings.
- Socket options: the `WebClient` builder sets no `socketOptions`
  (`CN:S/BlockNodeClientFactory.java:97-104`); Helidon `SocketOptions.tcpNoDelay` defaults to
  **false** **[lib 4.3.4]**, i.e. Nagle is on for the CN's sends. Send/receive buffers are
  kernel defaults.
- Metrics record `protobufSize()` (pre-compression) as "request bytes"
  (`CN:S/BlockNodePublisherConnection.java` `updateMetricsPreSend`), so wire bytes are not observable.

### 3.6 Ack handling on the CN

`onNext` runs on the Helidon client reader thread. `handleAcknowledgement`
(`CN:S/BlockNodeStreamingConnection.java:204-234`) -> `acknowledgeBlocks` (`:278-320`) ->
`BlockBufferService.acknowledgeBlock` (`CN:S/BlockBufferService.java:531-605`): cumulative
watermark, completes futures. If the ack is ahead of what this CN is streaming or producing,
`streamingBlockNumber` jumps to ack+1. `block_root_hash` in the ack is never read.

Buffer worker (`blockStream.buffer.workerInterval` 1 s) prunes and evaluates saturation:
action stage 50 % of `maxBlocks` 150 (or of `maxBytes` 15g), back pressure at 100 %,
released below `recoveryThreshold` 85 % (`CN:S/BlockBufferService.java:1186-1300`).
Back pressure blocks the handle thread in `ensureNewBlocksPermitted`
(`:722-745`, called from `CN:.../workflows/handle/HandleWorkflow.java:319`).

---

## 4. BN receive pipeline

### 4.1 Transport

- `server.http2.initialWindowSize` 8,388,608; `maxFrameSize` 8,388,608; `flowControlTimeout`
  10,000 ms; `maxConcurrentStreams` 100 (`BN:A/WebServerHttp2Config.java:26-33`). Helidon raises
  the connection-level window to the same 8 MiB at connection start **[lib 4.3.4
  `Http2Connection:470-473`]**. Because `maxFrameSize * 4 > initialWindowSize`, Helidon picks
  the SIMPLE inbound strategy: one WINDOW_UPDATE per consumed DATA frame **[lib]**.
- `server.maxMessageSizeBytes` 131,072,000; `tcpNoDelay` true; socket buffers 0 = kernel
  autotune; `maxTcpConnections` 1000 (`BN:A/ServerConfig.java:40-51`).
- PBJ server handler reassembles each gRPC message into a fresh `byte[length]`, decompresses if
  flagged, and calls the pipeline **on the connection thread** **[lib 0.14.0
  `PbjProtocolHandler.data`]**. Parsing is `PublishStreamRequestUnparsed`
  (`BN:P/StreamPublisherPlugin.java:160-165`): items stay as bytes.

### 4.2 `PublisherHandler.onNext` (connection thread)

`BN:P/PublisherHandler.java:228-262`.

- Flow control: while `messageBudget <= 0`, `parkNanos(flowControlRefreshIntervalNanos)` (10 ms)
  (`:233-236`). Budget 100 messages per handler per 10 ms, 1000 aggregate
  (`BN:P/PublisherConfig.java`), refreshed by a fixed-rate task
  (`BN:P/LiveStreamPublisherManager.java:1394-1484`). Parking the connection thread stops socket
  reads, which is the only back pressure the BN exerts on a CN. Penalty: 15 consecutive
  exhausted intervals -> 30 s x count pause.
- Every batch calls `getActionForBlock` (`:594`). With a header: `getActionForHeader`
  (`LiveStreamPublisherManager:1099-1130`):

| Condition | Action | Reply |
|---|---|---|
| block in `blocksToResend` and removed by this caller | ACCEPT | none |
| `N <= lastPersisted` and within `duplicateBlockSkipWindow` (5) | SKIP_AND_ACK | SkipBlock + Ack(latest) |
| `N <= lastPersisted`, older | END_DUPLICATE | EndOfStream(DUPLICATE_BLOCK) |
| `lastPersisted < N < nextUnstreamed` | SKIP | SkipBlock |
| `N == nextUnstreamed` and CAS wins | ACCEPT | none |
| `N == nextUnstreamed` and CAS loses | SKIP | SkipBlock |
| `N > nextUnstreamed` | SEND_BEHIND | BehindPublisher(lastPersisted) |

- ACCEPT: batch appended to a per-block `ConcurrentLinkedDeque`, `signalDataReady()`
  (`:808-833`). Per-block cumulative bytes are capped at `maxMessageSizeBytes` (125 MB,
  `:816-824`). The number of queued blocks is not capped.
- After SKIP the handler resets; later header-less batches of that block are parsed and dropped
  (`:575-584`).
- `BlockEnd`: `endBlocksReceived.add(N)`, stall check, possible `ResendBlock` reply
  (`:648-692`, `LiveStreamPublisherManager:327-351`). No `signalDataReady()` here.

### 4.3 Forwarder (single virtual thread, `MessagingForwarderTask`)

`BN:P/LiveStreamPublisherManager.java:1504-1642`.

- Forwards exactly one block at a time, lowest key of `queueByBlockMap` first (`:1609-1630`).
- The proof item is split off and **withheld** until `BlockEnd` has been seen (`:1541-1563`,
  `:1578-1600`), then sent as the batch with `endOfBlock=true`.
- Idle wait: `Condition.await(5 ms)` (`DATA_READY_WAIT_MICROSECONDS` 5000, `:78`, `:1246-1255`),
  signalled only by `handleAccept`. Worst case on the proof path: 5 ms after storing the proof
  (`:1573-1575`), then, after sending it, another unconditional 5 ms wait (`:1601-1603`) before
  the next block is looked at.
- `sendBlockItems` publishes to the Disruptor ring (`blockItemQueueSize` 512,
  `waitStrategy` BLOCKING, `BN:M/MessagingConfig.java`); a full ring blocks the forwarder
  (`BN:M/BlockMessagingFacilityImpl.java:414-415`). Only verification is a gating item handler;
  subscribers register without back pressure.

### 4.4 Verification

- `BlockSessionHandler.processPublisherLiveItems` (`BN:V/session/BlockSessionHandler.java`):
  a start-of-block batch cancels any unfinished live session and starts a new
  `CompletableVerificationSession`.
- `BlockHasher.get()` (`BN:V/hasher/BlockHasher.java:176-205`) polls the session deque, parking
  200 us when empty (`:48`). Per item: `HashingUtilities.getBlockItemHash`
  (`BN:common/src/main/java/org/hiero/block/common/hasher/HashingUtilities.java:196-204`)
  **re-serialises** the `BlockItemUnparsed` (`toBytes` + `toByteArray`), creates a new
  `MessageDigest` and a `ByteBuffer`. All items are also accumulated into a list for the final
  `BlockUnparsed` (`:461-463`), so the whole block is held again.
- Hash, proof verification, result ordering run as one `CompletableFuture` chain on the
  verification executor; result goes out through `sendBlockVerification`, which hops through a
  single-thread `messageForwarder` executor before publishing on the notification ring
  (`BN:M/BlockMessagingFacilityImpl.java:537-565`; ring size 32).

### 4.5 Persistence and ack

- `BlockFileRecentPlugin.handleVerification` runs on its notification handler thread and
  writes synchronously: `BlockUnparsed.PROTOBUF.write` through a 16 KB buffer into a
  compression stream (zstd level 1 by default) (`BN:R/BlockFileRecentPlugin.java:314-330`,
  `:434-437`). No `fsync`/`force` anywhere in `blocks-file-recent` or `blocks-file-historic`.
- `sendBlockPersisted` -> `messageForwarder` -> notification ring ->
  `LiveStreamPublisherManager.handlePersisted` (`:586-650`): clamps the ack below any known gap,
  sets `lastPersistedBlockNumber`, then
  `handlers.values().parallelStream().forEach(sendAcknowledgement)` (`:628`), i.e. blocking
  socket writes on the common ForkJoinPool, awaited by the notification handler thread.
- One cumulative ack per persisted block per connected publisher, including losers and
  observers. No per-item or per-request acks; requests are pipelined.

### 4.6 Per-byte work on the BN

| # | Where | Kind |
|---|---|---|
| 1 | gRPC reassembly into `entityBytes` **[lib]** | copy |
| 2 | zstd decompress **[lib]** | new array |
| 3 | Unparsed parse | slice or copy per item, depending on PBJ `readBytes` |
| 4 | `getBlockItemHash` re-serialise (`toBytes` + `toByteArray`) | 2 copies + SHA-256 |
| 5 | merkle tree internal hashing | hash |
| 6 | file write: serialise + zstd | serialise + compress |
| 7 | historic/cloud plugins | further serialise + compress per plugin |

Leaf and tree hashing is the same computation the CN did (necessary for an untrusted receiver),
but it is done single-threaded per block and through a re-serialisation that the CN avoided.

---

## 5. Timers, sleeps and polling on the block -> ack critical path

| Where | Constant | Default | Adds to proof -> ack |
|---|---|---|---|
| CN worker idle sleep | `blockNode.connectionWorkerSleepDuration` | 10 ms | 0-10 ms |
| CN mid-block batch flush | `blockNode.maxRequestDelay` | 100 ms | 0 (proof flushes immediately); 0-110 ms on the header, which decides the first-header race |
| CN Nagle (no `TCP_NODELAY`) **[lib]** | kernel | on | BlockEnd waits for the ACK of the proof segment: about 1 RTT, plus up to 40 ms delayed ACK |
| BN forwarder idle wait | `DATA_READY_WAIT_MICROSECONDS` | 5 ms | 0-5 ms, twice |
| BN hasher poll | `DATA_BUSY_WAIT_TIME_NANOS` | 200 us | 0-0.2 ms |
| BN flow-control park | `producer.flowControlRefreshIntervalNanos` | 10 ms | only when budget exhausted |
| BN thread hops | messageForwarder x2, ring x2, FJ pool | - | sub-ms each when idle |
| CN buffer worker | `blockStream.buffer.workerInterval` | 1 s | not on ack path; granularity of saturation detection and back-pressure release |
| CN monitor | `blockNode.connectionMonitorCheckIntervalMillis` | 200 ms | reconnect decisions |

Excluding Nagle, the polling loops add at most about 20 ms to proof -> ack. With Nagle on a
150 ms RTT link the BlockEnd gate adds about 150-190 ms per block.

---

## 6. Redundant transmission

Per BN with k connected CN publishers, for block N:

- winner uploads 100 %;
- each loser uploads everything it sends between its header and the arrival of `SkipBlock`:
  roughly (RTT + BN turnaround) worth of the block. With items spread over a 2 s
  `blockPeriod`, about RTT / 2 s of the block (5-10 % at 100-200 ms RTT) per loser;
- on `SkipBlock` the loser jumps to N+1 (`CN:S/BlockNodeStreamingConnection.java:383-401`) and
  races again.

Failure side: a block is bound to the winner until it finishes. If the winner stalls, the block
is released only when another handler completes a block more than
`producer.MaxFutureBlocksBeforeStalled` (3) ahead (`BN:P/LiveStreamPublisherManager.java:836-866`),
i.e. at least 4 block periods later; the block is then re-requested in full via `ResendBlock`
at some publisher's next `BlockEnd`. Acks from this BN cannot advance past N in the meantime.

---

## 7. Throughput ceilings and choke points

| Choke point | Why |
|---|---|
| One TCP flow per CN -> BN | one request in flight, one connection; throughput = single-flow congestion-controlled rate |
| CN op timeout | a 2 MiB request must be written within 2.5 s (about 6.4 Mbit/s sustained) or it counts as a timeout; 3 in 60 s close the connection |
| BN accepts blocks strictly in order from one source each | catch-up cannot be parallelised across blocks or publishers |
| BN forwarder | single thread, one block at a time, proof gated on BlockEnd |
| BN hasher | single thread per block, re-serialises each item |
| BN notification ring (32) | all storage/cloud/state plugins gate it; file write is synchronous on a handler thread |
| BN ack fan-out | blocking writes, awaited on the publisher manager's notification thread |
| BN ingest backlog | `queueByBlockMap` and per-block deques are unbounded in block count; only per-block bytes are capped |

---

## 8. Invariants the code relies on

- CN: a `BlockState` is closed only after its proof item is appended
  (`BlockStreamManagerImpl:1523-1524`); the worker treats "closed and all items sent" as end of block.
- CN: items of a block are sent in index order on one stream; a retry restarts from index 0
  with a fresh header.
- BN: a batch beginning with a header starts a new attempt and replaces the queue
  (`registerQueueForBlock`, `LiveStreamPublisherManager:306-319`); verification cancels the
  superseded session.
- BN: the proof is always the last item of the last batch (`currentItems.getLast().hasBlockProof()`).
- BN: acks are cumulative; ack N implies all blocks <= N are verified and written (not fsynced).
- Both: gRPC message framing on the stream is never interrupted mid-message. The CN's
  cancel-on-timeout path can violate this (see findings).

## 9. Failure paths relevant to performance

| Event | Behaviour |
|---|---|
| CN send exceeds timeout | interrupt sender; rewind block; 3 per 60 s -> close(TIMEOUT) |
| BN replies SkipBlock | CN advances if it is still on that block; in-flight batches dropped at BN |
| BN replies BehindPublisher | CN rewinds to ack+1 if buffered, else EndStream(TOO_FAR_BEHIND) |
| BN replies EndOfStream(DUPLICATE_BLOCK) | CN closes, reconnects without cool-down (`:365-370`) |
| BN stops acking but keeps reading | no ack-latency timer fires (latency is only evaluated when an ack arrives, `CN:S/BlockNodeStats.java:225-236`); CN reacts when unacked blocks reach 50 % of 150 |
| BN downstream stalls (disk, ring full) | forwarder blocks; handlers keep accepting into memory; no signal to CNs |
| Winner CN stalls mid-block | section 6 |
