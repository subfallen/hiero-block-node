## Performance and efficiency

Twenty-one findings (with ten further duplicate ids merged into them). None is a correctness or data-loss defect on its own. Four keep medium severity after verification; the rest are low. Nine low-severity findings were not independently verified and are listed compactly at the end.

Conventions used in this section:

- Status is the verifier's verdict: **confirmed**, **partially-confirmed** (mechanics hold, scenario or severity corrected), or **unverified** (reported by an auditor, not re-checked). Where a verifier corrected a finding, the corrected version is what is written here.
- Everything is from static reading. No number in this section is a measurement unless it says so.
- Library-internal claims (PBJ gRPC client, Helidon HTTP/2) were read in PBJ 0.14.0 / Helidon 4.3.4 sources. The CN ships PBJ 0.16.2 and Helidon 4.5.4, the BN Helidon 4.5.6. Only the Helidon client `tcpNoDelay` default was re-checked against 4.5.4.
- Path shorthand in prose: `CN:…/streaming/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`, `BN:…/publisher/` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`. Full paths are given in each finding's location list.

### Summary

| id | Title | Repo | Severity | Status |
|---|---|---|---|---|
| cn-transport-8 (+ x-performance-6) | 125 MiB hard limit vs. copy-heavy send path and timeout-rate floor | both | medium | partially-confirmed |
| bn-backfill-recovery-10 | Backfill catch-up is serial stop-and-wait per lane, 10 blocks/s ceiling at defaults | BN | medium | partially-confirmed |
| gap-cn-wrb-precutover-stream-8 | RSA signing entries retained one day; unbounded pre-handle creation path | CN | medium | partially-confirmed |
| gap-x-multi-ack-observer-mode-5 | Observer refresh runs on the monitor thread every 200 ms for deficits of 2+, unsuppressed logs, latency-only ranking | CN | medium | partially-confirmed |
| cn-streaming-connection-8 (+ bn-publisher-handler-8, spec-conformance-6, bn-publisher-manager-13) | Skip/Resend/Behind honoured only at block boundaries; whole blocks uploaded then discarded | both | low | partially-confirmed |
| x-performance-3 (+ cn-transport-9) | Nagle left on at the CN while the BN gates each block on a separate tiny BlockEnd | both | low | partially-confirmed |
| cn-block-buffer-10 | Block buffer fully on-heap; byte limit unrelated to heap size | CN | low | partially-confirmed |
| cn-block-production-9 | Indirect proofs are quadratic in pending-block count, built under the manager monitor | CN | low | partially-confirmed |
| bn-messaging-verify-persist-ack-9 | All TSS verifications serialised behind one global fair lock | BN | low | partially-confirmed |
| bn-server-runtime-9 | 10 ms flow-control refresh timer on virtual threads sharing as few as 4 carriers | BN | low | partially-confirmed |
| gap-cn-wrb-precutover-stream-10 | WRB hash computation repeats serialisation on the handle thread, gzip to a null sink | CN | low | partially-confirmed |
| gap-bn-optional-plugins-ack-path-5 | state-management-hashgraph applies state inline on a gating notification thread | BN | low | confirmed |
| cn-streaming-connection-10 (+ x-performance-8) | Sleep/poll worker: up to 110 ms per item batch, 10 ms per block end; BN forwarder 5 ms polls | both | low | unverified |
| cn-connection-manager-6 (+ x-liveness-11) | Slightly-behind BN re-probed every 200 ms with a fresh client | CN | low | unverified |
| bn-server-runtime-13 (+ x-performance-11) | HTTP/2 settings: max frame = window, per-frame WINDOW_UPDATE, 131 MB ceiling | both | low | unverified |
| cn-block-production-13 | Handle-thread costs at block close: three syncs, state-hash join, per-item copies | CN | low | unverified |
| bn-messaging-verify-persist-ack-12 | Every block serialised, compressed and written twice on notification threads | BN | low | unverified |
| x-performance-12 | Blocks forwarded to verification strictly one at a time | BN | low | unverified |
| gap-x-quiescence-idle-windows-6 | Leaving quiescence polled at 1 s on submitter and on every peer | CN | low | unverified |
| gap-x-tss-proof-liveness-6 | One consensus transaction per node per block to assemble the signature, stored in the stream | CN | low | unverified |
| gap-x-concurrency-2-8 | Ordering and hashing waits are unsignalled sleep-polls | BN | low | unverified |

---

### cn-transport-8 (+ x-performance-6): 125 MiB hard limit vs. the copy-heavy send path and the timeout-rate floor

**Severity:** medium. **Status:** partially-confirmed. **Repo:** both.

**Locations**

- CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:74
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java:973-980, 998-1029, 734-757
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodePublisherConnection.java:232-243, 561-571
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/BlockStreamManagerImpl.java:1689
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/FileAndGrpcBlockItemWriter.java:62
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/FileBlockItemWriter.java:373
- BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:40
- BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/WebServerHttp2Config.java:30
- BN:common/src/main/java/org/hiero/block/common/hasher/HashingUtilities.java:196
- BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/hasher/BlockHasher.java:176
- BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileRecentPlugin.java:434

**What the code does**

Config (verified):

| Setting | Default |
|---|---|
| CN `defaultMessageHardLimitBytes` | 131072000 |
| CN soft limit (`DEFAULT_MESSAGE_SOFT_LIMIT_BYTES`) | 2 MiB |
| CN `operationTimeout` | base 2000 ms, 250 us per KiB, max 30000 ms |
| CN `grpcCompressionType` | ZSTD |
| BN `server.maxMessageSizeBytes` | 131_072_000 |
| BN `server.http2.maxFrameSize` / `initialWindowSize` | 8_388_608 / 8_388_608 |

- The send timeout is `min(base + (bytes/1024 + 1) * 250 us, max)` (BlockNodePublisherConnection.java:232-243). That is a throughput floor of about 3.9 MiB/s for any multi-MiB request and about 4.2 MiB/s at the hard limit (2 s + 32 s, capped at 30 s). The floor applies to post-zstd wire bytes, so compressible items need less.
- Multi-item requests are trimmed back to the soft limit (BlockNodeStreamingConnection.java:998-1017). Above the hard limit the connection is closed with INTERNAL_ERROR (:734-757, :1018-1029). A request between the two limits therefore always carries exactly one item, and only a single oversized item can approach 125 MiB.
- A send timeout does not skip the block. `call.sendRequest` runs on an executor with `future.get(timeoutMillis)` and is cancelled on timeout (BlockNodePublisherConnection.java:561-571); the connection then resets to the start of the block for retry (BlockNodeStreamingConnection.java ~1072).
- Copy chain on the CN, as read in PBJ 0.14.0 / Helidon 4.3.4 (not verified for the shipped versions): `requestCodec.toBytes`, compressor output, `Bytes.toByteArray`, `BufferData.write`, a split into 16 KiB frames, and a `frame.data().copy()` per frame before the socket write. `PbjGrpcClient` constructs the stream with `Http2Settings.create()` (empty server settings), so `Http2ClientStream.splitAndWrite` uses the 16 KiB default MAX_FRAME_SIZE and the BN's 8 MiB max frame is never used. A 2 MiB request becomes 128 frames and socket writes. `protobufSize()` is recomputed three or more times per request.
- x-performance-6 extends the same chain upstream and downstream. On the CN each item is serialised once, then copied by `toByteArray()` in `ParallelTask` (BlockStreamManagerImpl.java:1689), copied again for the file writer (FileAndGrpcBlockItemWriter.java:62), and gzip-compressed into the block file (FileBlockItemWriter.java:373; default `writerMode` is FILE_AND_GRPC) before the gRPC leg copies and zstd-compresses it again. Every block byte is thus compressed twice with two codecs and allocated about five to six times. On the BN the gRPC message is reassembled, decompressed and parsed into `BlockItemUnparsed`; `HashingUtilities.getBlockItemHash` then re-serialises each item (`toBytes` plus `toByteArray`) and allocates a new `MessageDigest` and `ByteBuffer` per item, on a single hasher thread per block; the block is serialised again for each storage plugin (BlockFileRecentPlugin.java:434). Re-hashing is required for an untrusted receiver; the re-serialisation is not.

**Corrections applied by verification**

- The copy chain (about four full-size copies plus per-frame copies) is confirmed only in the older library sources. Treat it as likely for PBJ 0.16.2 / Helidon 4.5.x.
- With ZSTD on, copies after the compressor are of compressed size, so "3-4x request size" of transient heap is an upper bound.
- "OutOfMemoryError in the streaming thread" is speculative. 400-500 MiB of transient garbage for a 125 MiB item is a GC-pressure concern against the CN heap, not a demonstrated OOM.
- The BN receive-side heap figure was not traced.

**Failure scenario**

A block contains one very large item. The largest known case is the roughly 30 MB genesis WRAPS proof, which needs about 3.1 MiB/s for 9.7 s. If an item's compressed size cannot be delivered at the floor rate on a CN's link, the send times out, the block is retried from its start, and it times out again. The item is head-of-line for that connection; if this holds for every BN link the CN has, the buffer backs up behind it.

**Impact**

Low likelihood, high impact when hit on all BN links: an undeliverable block with no skip path. Separately, at normal 2 MiB request sizes the copy and double-compression overhead is a low-severity inefficiency (allocation rate and GC work proportional to stream volume, on both sides).

**Existing mitigations**

- The soft limit keeps normal requests small.
- ZSTD is on by default.
- The hard limit is overridable per BN in block-nodes.json (`BlockNodeConfiguration.from`, `messageSizeHardLimitBytesOrElse`), and the timeout parameters are network properties.
- The 125 MiB value appears to be a deliberate response to hiero-consensus-node#24225 (30 MB WRAPS proof against the old 6 MB limit). Item chunking is tracked in hiero-block-node#2598, generic gRPC tuning in hiero-consensus-node#19514.
- No tracked issue was found for the timeout-rate floor on large items, or for PBJ zero-copy / MAX_FRAME_SIZE handling.

**Recommendation**

- Decide the real maximum item size the protocol must carry, and derive the CN hard limit, the BN max message size and the timeout cap from it together. As shipped, the 30 s cap and the 125 MiB limit are inconsistent on any link below about 4.2 MiB/s.
- Make the timeout a progress timeout (bytes flushed per interval) instead of a whole-request deadline, or raise the cap for single-item requests.
- Ask PBJ for a zero-copy write path: write the length prefix and the item `Bytes` directly, and honour the peer's advertised MAX_FRAME_SIZE.
- Until then, lower the hard limit to what the heap and the slowest expected link can carry, and chunk legitimate oversized items at the application level (hiero-block-node#2598).
- On the BN, hash items from the bytes already received instead of re-serialising, and reuse the digest per session.

**How to test**

- JMH or soak with single items of 8, 32 and 120 MiB: record CN and BN heap peak and GC pause, and whether the request completes over a 50 Mbit/s, 150 ms RTT link.
- Repeat with incompressible payload to remove the ZSTD help.
- First re-read the copy chain in the PBJ 0.16.2 and Helidon 4.5.4 sources.

---

### bn-backfill-recovery-10: backfill catch-up is serial stop-and-wait per lane

**Severity:** medium. **Status:** partially-confirmed. **Repo:** BN.

**Locations**

- BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillRunner.java:101, 106-138, 237-242, 287-312, 350-365
- BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillConfiguration.java:46-49
- BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:232-236, 544-550
- BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillFetcher.java:176-186, 209-230, 302-318
- BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/VerificationConfig.java:38
- BN:charts/block-node-server/values-overrides/rfh-values.yaml:20, 26

**What the code does**

- Two lanes (historical and live-tail), each a single-thread executor (BackfillPlugin.java:232-236). `BackfillTaskScheduler.drain()` processes one gap at a time.
- Per gap: one `serverStatusDetail` planning round (BackfillRunner.java:101). Per chunk: fetch the whole chunk into an `ArrayList` from one health-selected peer over a new subscribe stream on a cached connection (BackfillFetcher.java:302-318, 209-230), dispatch, await persistence of every block (BackfillRunner.java:287-312, 350-365), then an unconditional `Thread.sleep(Math.max(0, config.delayBetweenBatches()))` (BackfillRunner.java:136).
- Defaults: `fetchBatchSize`=10 (@Max 1024), `delayBetweenBatches`=1000 ms (@Min 100), `perBlockProcessingTimeout`=1000 ms. The RFH helm profile sets batch 128 and delay 2000 ms.
- No further historical gap is queued while the historical worker is running (BackfillPlugin.java:544-550).
- Batch size is soft-limited by verification's shared `activeSessionsBufferSize`=101: a full buffer evicts sessions, it does not block (Javadoc at BackfillRunner.java:267-280).
- `OrderingRules.java:97-105` makes a block wait only if `blockNumber > lastVerifiedBlock+1`, so historical blocks below the verified tip need no ordered release. Nothing in the pipeline requires them to be serial.

**Corrections applied by verification**

- The gRPC call is per chunk on a reused connection; only planning is per gap.
- Two lanes run concurrently, so a node with both a historical gap and a live-tail gap gets up to 2 x 10 blocks/s.
- The sleep is additive to the persistence awaiter's backpressure, not a substitute for it: it is pure dead time.
- The node keeps serving the ranges it already holds during catch-up; peers plan against exact ranges.
- "A single slow peer halves throughput" is unquantified; peer selection is health-scored, though still one peer per chunk.
- The full-history figure is a worst case for a backfill-only operator. The cloud-storage-archive, cloud-storage-download and cloud-storage-expanded plugins are alternative bulk paths (not traced here).

**Failure scenario / quantified loss**

| Profile | Ceiling per lane | 43,200-block gap (one day at 2 s) | 1e8-block history |
|---|---|---|---|
| Default (batch 10, delay 1000 ms) | 10 blocks/s | at least 72 min | about 116 days |
| RFH (batch 128, delay 2000 ms) | 64 blocks/s | about 11 min | about 18 days |

Net live-tail catch-up at defaults is about 9.5 blocks/s against 0.5 blocks/s of production. The relevance to the publish protocol is indirect: this rate decides how quickly a lagging BN gets back inside the CN's buffer window. hiero-block-node#3839 already records a backfilled BN that never rejoins the live stream because the 60 s scan and slow catch-up keep it outside that window.

**Existing mitigations**

- All limits are operator-tunable (batch up to 1024, delay down to 100 ms). The RFH profile also sets `VERIFICATION_ALL_SOURCES_REQUIRE_ORDERING=false`.
- Partial chunks are kept and resumed (BackfillRunner.java:237-242).
- Related tracked items: hiero-block-node#3859, #3860 (chain-anchored batch verification), #3839, #3615, #3612, #4114. No issue was found for parallel or pipelined backfill, or for removing the fixed sleep.

**Recommendation**

- Remove the fixed sleep; the persistence awaiter already gates the loop. If a politeness delay to peers is wanted, make it zero by default and apply it only on error or peer back-pressure.
- Keep one long-lived subscribe stream per peer and pipeline ranges instead of one call per chunk.
- For HISTORICAL gaps, split the range into windows fetched concurrently from several peers, with a bounded reorder and verify queue. Give the unordered historical lane its own, larger verification session budget.
- Raise the shipped default batch size; 10 is far below what the session buffer allows.
- Document the cloud-storage bootstrap path as the expected route for full-history nodes, and consider archive bootstrap verified by hash chain to a signed tip.

**How to test**

Backfill 1,000,000 real-sized blocks from 3 peers over a 50 ms RTT link. Report blocks/s plus CPU, disk and network utilisation; the expected result today is a pipeline idle most of the time.

---

### gap-cn-wrb-precutover-stream-8: RSA signing entries retained for one day; unbounded pre-handle creation

**Severity:** medium. **Status:** partially-confirmed. **Repo:** CN.

**Locations**

- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/hints/impl/RsaContext.java:50, 52, 160, 165, 201-216, 229-237, 252, 263-265
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/tss/DualBlockHashSigner.java:64-65
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/hints/handlers/HintsPartialSignatureHandler.java:101-105, 215-222
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/records/impl/BlockRecordManagerImpl.java:879-888, 902-914, 952
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/Hedera.java:809, 1598
- CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:94-95

**What the code does**

- `SIGNING_ATTEMPT_TIMEOUT = Duration.ofDays(1)` (RsaContext.java:50).
- Each record-file hash gets an `RsaContext.Signing` in the `rsaSignings` map via `computeIfAbsent` (DualBlockHashSigner.java:64-65), once per closed record block (BlockRecordManagerImpl.java:887 -> 902-914 -> 952).
- The `onCompletion` callback is the only thing that removes the entry, and it is invoked solely from the scheduled timeout task (RsaContext.java:202-216). Successful completion only calls `future.complete(...)` (:263-265): it neither removes the entry nor cancels the timer. `cancel()` cancels the timer and future but does not remove the entry (:232-237).
- The executor is a plain `Executors.newSingleThreadScheduledExecutor()` (:52) with no `setRemoveOnCancelPolicy`, so cancelled tasks also stay queued and keep their `Signing` reachable for the full day.
- The only other removal is the BEHIND path (Hedera.java:809, `cancelAndRemoveAll`).
- Each entry retains the signatures map, the serialised `RosterSignatures` in the completed future, a `Map.copyOf(weights)` (a real copy, :160) and a `ScheduledFutureTask`. After threshold, `incorporateValid` returns early (:252), so an entry stops growing.
- Pre-handle path: any transaction with `constructionId` 0 whose signature verifies under the creator's gossip key over an arbitrary `op.message()` creates an entry (HintsPartialSignatureHandler.java:101-105, 215-222). This is gated only by `tss.useDeterministicHintsSignatures` (default false), not by WRB streaming; `rsaContext.initialize` is called unconditionally (Hedera.java:1598).

**Corrections applied by verification**

1. **Not on by default.** The per-block steady-state cost needs `blockStream.streamWrappedRecordBlocks=true` (default false); the call is gated at BlockRecordManagerImpl.java:879-888. It applies to the WRB pre-cutover phase only.
2. **The GC claim is overstated.** The retained state is a bounded plateau of long-lived objects that die after 24 h: heap headroom and some old-generation work, not handle-thread allocation pressure. A 43,200-entry delay queue is negligible for the scheduler. Taken alone the steady-state cost is low severity.
3. **The unbounded pre-handle path is the more serious part and is independent of WRB.** There is no cap on the map and no check that the message is a real record-file hash. This is what keeps the finding at medium.

**Failure scenario**

- Steady state with WRB on: `logPeriod` defaults to 2 s, so up to 43,200 entries. With `signingThresholdDivisor`=2 and about 31 roughly equal-weight nodes, about 16 RSA-3072 signatures (384 bytes each) are held twice per entry: an estimated 10-15 KB per entry, 0.4-0.6 GB in total, on every node, for the whole WRB phase. This is an estimate from reading, not a measurement.
- Byzantine or buggy roster node: it submits validly self-signed partial-signature transactions over arbitrary messages. Each creates a one-day entry (weight-map copy plus timer task, estimated 1-2 KB) on every node, at that node's transaction rate. What platform-level limits bound a single creator's rate was not traced, so the achievable growth is unquantified.

**Recommendation**

- Remove the entry when the future completes and cancel its timer. Keep a bounded recent-hash tombstone set so late signatures are dropped. The tombstone is required, not optional: without it, late signatures from the remaining half of the roster would re-create an entry through `computeIfAbsent` that never reaches threshold and lives for a day.
- Cap the map and reject or evict beyond the cap.
- In pre-handle, create an entry only for a message the node itself expects to sign (a known record-file hash), or defer creation until the local `sign()` call.
- Use a timeout of minutes, complete the future exceptionally when it fires, and set `setRemoveOnCancelPolicy(true)`.

**How to test**

- Soak a 7-node BOTH + WRB network for 24 h, tracking `rsaSignings` size and old-gen occupancy. Expect a linear climb to a 43,200-entry plateau today.
- From one node, submit partial-signature transactions with `constructionId` 0 over random messages at its maximum rate; measure map growth on the other nodes.

---

### gap-x-multi-ack-observer-mode-5: observer deficit handling on the monitor thread

**Severity:** medium. **Status:** partially-confirmed. **Repo:** CN. Applies only when `blockStream.buffer.minAcksRequiredPerBlock` > 1 (default 1 at HEAD; hiero-consensus-node#28398 proposes 3).

**Locations**

- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeConnectionManager.java:503-524, 549-632, 644, 678-688, 921-937, 961-1001, 1083-1180, 1270, 1318-1345, 1385-1396, 1410-1437
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeObservingConnection.java:112-115, 226-274
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNode.java:249-254, 532-535, 544-549
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodePublisherConnection.java:182-185
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/CloseReason.java:81

**What the code does**

- One monitor thread loops `updateConnectionIfNeeded` then sleeps `connectionMonitorCheckIntervalMillis` (default 200). The same pass does the stall check, streaming selection and `refreshObservingConnections`.
- `isObservingUpdateNeeded` is `activeObservers != minAcksRequired` (:678-688). The `idealObserversCoolDownSeconds` (default 30) gate applies only when exactly one observer is missing and a streaming connection exists (:973-986). For a deficit of 2 or more, or with no streaming connection, the refresh runs on every tick.
- Each such pass emits an unconditional INFO "Not enough observing connections active" (:988) and, if still short, a WARN (:1161-1167). `suppressNoisyMonitorLogging` covers only `logDetectedChanges` (:644) and two lines in `selectNewStreamingBlockNode`. That is about 10 lines per second for as long as the deficit lasts.
- `fetchBlockNodeStatus` builds a fresh `BlockNodeServiceConnection` per candidate and blocks in `invokeAll` for `connectionManagementTimeout` (3 s) + `blockNodeStatusTimeout` (1 s) + 500 ms (:1410-1437).
- `tryNewObservingConnection` calls `initialize()` (:1270), which blocks up to 3 s (BlockNodePublisherConnection.java:182-185), sequentially per candidate (:1114-1133).
- `sortBlockNodes` ranks in-range nodes by probe latency only (:1318-1345). Priority and history are not used.
- `IDLE_RECEIVE` has `CoolDownType.NONE` (CloseReason.java:81).
- `isIdle` only requires the local watermark to have increased within `maxObserverIdleSeconds` (default 30), and only fires while the global ack watermark is below the last closed block (BlockNodeObservingConnection.java:226-274).

**Corrections applied by verification**

- Probes and connects are not issued every tick. Candidates in cool-down are filtered out (:991-992) and `fetchBlockNodeStatus` returns immediately for an empty list (:1412).
- Unreachable nodes never reach `tryNewObservingConnection`: a failed probe applies a service-connection-failure cool-down and only ranked in-range nodes are passed on. For unreachable BNs the monitor blocks for at most the 4.5 s probe batch roughly once per cool-down lapse. The sequential 3 s `initialize()` block applies only to a node that answers `serverStatus` but fails to open the publish stream.
- Wedged-BN reselection is bounded: once its `nextExpectedBlock` falls below the CN's earliest buffered block, a `BlockNodeOutOfRange` cool-down applies (:1385-1396).

**Failure scenario**

- `minAcks`=3, four BNs, two become unreachable. Deficit is 2, so the monitor logs about 10 lines per second for the duration. Each time a cool-down lapses the monitor thread blocks up to 4.5 s in the probe batch. Streaming stall detection and failover run on the same thread and are delayed by that amount if the streaming connection drops during a pass.
- Exactly k = `minAcks` BNs configured: one streams, at most k-1 observe, so the deficit is 1 forever. The retry and two log lines recur every 30 s indefinitely.
- A reachable, lowest-latency BN that never acks is selected, closed as idle after 30 s, and reselected, until it falls out of the buffer range. A healthy higher-latency candidate is used only if slots remain.
- A BN that is far behind but still advancing is never idle. It holds an observer slot while contributing a useless low watermark.

**Existing mitigations**

- The whole path is inert at the default `minAcksRequiredPerBlock`=1 (`refreshObservingConnections` returns early, :921-937).
- Cool-downs for unreachable and out-of-range nodes bound probe frequency. Status probes run in parallel. Active healthy observers are kept ahead of new candidates (:1096-1110).
- Not specifically tracked. hiero-consensus-node#28495 / #28531 cover close races and leaks; #27337 is the observer design issue; #27449 (dynamic topology) is loosely related.

**Recommendation**

- Before raising `minAcksRequiredPerBlock` above 1: give observer refresh its own jittered backoff for all deficit sizes, and run it off the streaming-failover thread.
- Rate-limit or suppress the two log lines under `suppressNoisyMonitorLogging`.
- Define the target observer count so that "exactly k BNs" is a steady state, not a perpetual retry.
- Record observer outcomes per node (idle closes, lag versus the best watermark) and use them with configured priority in ranking. Apply a cool-down after `IDLE_RECEIVE`.
- Replace an observer whose watermark trails the best one by more than a threshold.

**How to test**

`minAcks`=3 with 4 BNs; black-hole two of them (drop packets, no RST) for 10 minutes. Record monitor-loop iteration time, log volume, and the time to fail over the streaming connection when it is killed mid-run. Add a case with exactly 3 BNs and a case with one reachable BN that never acks.

---

### cn-streaming-connection-8 (+ bn-publisher-handler-8, spec-conformance-6, bn-publisher-manager-13): Skip/Resend/Behind take effect only at block boundaries

**Severity:** low (reported medium). **Status:** partially-confirmed. **Repo:** both.

**Locations**

- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java:302-318, 383-433, 472-478, 678-804, 911-956, 1175-1184
- CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:60-62
- BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:575-584, 854-887
- BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:322-324, 343-350, 1099-1130, 1153-1169
- BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherConfig.java:59
- BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto:313-314

**What the code does**

- The CN response thread handles SkipBlock, ResendBlock and BehindPublisher only by updating `streamingBlockNumber`. The worker reads it in `switchBlockIfNeeded` at the top of `doWork()`.
- Inside `doWork`, `while ((item = block.bufferedItem(itemIndex)) != null)` (:699) drains every buffered item without rechecking the cursor, sending at the 2 MiB soft limit. `maybeAdvanceBlock` then sends BlockEnd. For a closed block with a successor the worker does not sleep and does not wait for any response.
- `handleSkipBlock` acts only if `skipBlockNumber == streamingBlockNumber` (:389); otherwise it logs and ignores.
- `handleResendBlock` does an unconditional `streamingBlockNumber.set(resendBlockNumber)` (:416-417). `maybeAdvanceBlock` advances by `block.blockNumber() + 1` (:942-944). Nothing remembers the previous cursor.
- On the BN, `endOfBlock` returns RESEND(lowest of `blocksToResend`) to every handler finishing a block until some header removes it (LiveStreamPublisherManager.java:343-347, 1100-1108). Several publishers rewind at once.
- `handleSendBehind` sends `getLatestBlockNumber()`, which is `lastPersistedBlockNumber` (PublisherHandler.java:881-883), not `nextUnstreamed - 1`. The CN sets its cursor to that + 1 (:472-478).
- `getActionForHeader`: blocks in (lastPersisted, nextUnstreamed) get plain SKIP; blocks at or below lastPersisted within `duplicateBlockSkipWindow` (default 5, maximum 10) get SKIP_AND_ACK; further behind gets END_DUPLICATE, i.e. `EndOfStream(DUPLICATE_BLOCK)` and a closed connection instead of a start position (LiveStreamPublisherManager.java:1113-1129).
- After a reset the BN drops batches whose first item is not a header (PublisherHandler.java:575-584, commented as normal) and ignores the BlockEnd.
- On an empty BN, lastPersisted is -1, sent as uint64 max. The CN's special case compares against `Long.MAX_VALUE` (:472), which does not match -1; it works only because -1 + 1 is 0.

**Spec conformance**

The proto says a publisher receiving SkipBlock MUST stop sending the current block (block_stream_publish_service.proto:313-314). The CN does not: even a skip that arrives in time does not interrupt the inner drain loop.

**Corrections applied by verification**

- "No stream-open handshake" is too strong. The CN starts from the status API's `nextExpectedBlock` (BlockNodeConnectionManager.java:406, BlockNode.java:546), which the BN publishes from `nextUnstreamedBlockNumber` (LiveStreamPublisherManager.java:1153-1169). The gap is that the value is not bound to the stream and can be up to `wantedBlockExpirationMillis`=2000 ms stale, or absent (fallback to the latest produced block, :1175-1178).
- SEND_BEHIND fires only when the header is above nextUnstreamed. With N+1..N+4 in flight, nextUnstreamed is N+5, so the CN must offer N+6 or later: a stale or absent status value, or a CN ahead of the BN's other feeders.
- The cost is bounded by the next ack on that connection (ack-jump at :302-318), typically one block-persist interval. At normal mainnet block sizes this is a handful of small blocks. The reported "20 MB blocks, tens of megabytes" is a worst case.
- BehindPublisher handling is damped on the CN: `behindPublisherIgnorePeriod`=5 s, and `maxBehindPublishersAllowed`=3 per `behindPublisherTimeFrame`=30 s closes the connection.

**Failure scenario**

- A BN fed by several CNs has persisted up to N with N+1..N+4 in flight. A CN connects with a stale or absent wanted block and offers N+6. The BN replies BehindPublisher(N); the CN rewinds to N+1 and uploads N+1..N+4 in full, each answered by a SkipBlock that arrives after the body is on the wire.
- After ResendBlock(M), every publisher finishing a block rewinds to M. One wins ACCEPT; the rest upload M and the following in-flight blocks and are skipped, until an ack overtakes the cursor or the BN ends the stream with DUPLICATE_BLOCK.

**Impact**

Wasted upstream bandwidth and BN ingest work during recovery, when blocks may be larger than usual. No correctness, availability or data-loss consequence. It becomes meaningful with large blocks or a full-buffer catch-up over a constrained WAN link.

**Tracking**

No listed issue covers the pipelined-skip or resend-rewind waste directly. Closest: hiero-block-node#3994, #4056 (next-expected-block semantics), #3946 (ResendBlock side effects from backfill), hiero-consensus-node#27644 (ResendBlock handling), #25008 (whole-buffer catch-up performance untested).

**Recommendation**

- Recheck `streamingBlockNumber` inside the item drain loop and before sending BlockEnd, so the CN meets the MUST in the proto.
- For blocks that are not the live block, send the header-only request first and wait a bounded interval (about one RTT) for SKIP or BEHIND before sending the body.
- After a ResendBlock, send only the requested block and return to the prior cursor.
- Have the BN put nextUnstreamed in BehindPublisher, or add it as a second field. Send it once per resend, to one publisher, not to every handler.
- Add an explicit resume handshake: the BN's first response states lastPersisted and nextUnstreamed, and a far-behind header gets a start position instead of `EndOfStream(DUPLICATE_BLOCK)`.
- Fix the -1 sentinel comparison.

**How to test**

Two CN simulators publishing to one BN with 10 MB blocks and 150 ms RTT. Kill and restart one publisher mid-block and force a resend. Measure bytes uploaded versus bytes accepted by the BN per publisher; the target ratio is near 1.

---

### x-performance-3 (+ cn-transport-9): Nagle enabled on the CN while the BN gates each block on a separate BlockEnd

**Severity:** low (reported medium). **Status:** partially-confirmed. **Repo:** both.

**Locations**

- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeClientFactory.java:96-103
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java:796-797, 859-866, 911-921
- CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:69
- CN:hiero-dependency-versions/build.gradle.kts:17
- BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:1536-1553, 1578-1590
- BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:48

**What the code does**

- The CN builds its Helidon WebClient with only `baseUri`, `tls`, two protocol configs and `connectTimeout`. There is no `socketOptions` call, and nothing in the streaming package mentions `nodelay` or `socketOptions`.
- Helidon's `SocketOptionsBlueprint.tcpNoDelay` is `@Option.DefaultBoolean(false)` and the decorator always applies it. Verified in 4.3.4 and re-checked on the 4.5.4 tag, the version the CN pins. Nagle is therefore on for CN-to-BN writes.
- The BN defaults `server.tcpNoDelay` to true (ServerConfig.java:48), which only affects BN-to-CN writes.
- At each block end the CN calls `maybeSendPendingRequest()` then `maybeAdvanceBlock()` (:796-797), which calls `sendBlockEnd()`: a separate few-byte request immediately after the proof-bearing request. In PBJ 0.14.0 each request is its own `clientStream.writeData` call.
- The BN forwarder strips the proof from the last batch and parks it in `blockProofs` (LiveStreamPublisherManager.java:1536-1553). It releases the proof to messaging only once `endBlocksReceived` contains the block number (:1578-1590). Verification cannot finish before BlockEnd arrives.

**Corrections applied by verification**

- "Proof at t, BlockEnd at t + 150..190 ms on every block" is a worst case. The CN sends at most every 100 ms (`maxRequestDelay`), so on a 150 ms RTT link there is usually data in flight. The sub-MSS tail of the proof request is then held too, and leaves coalesced with BlockEnd when the outstanding ACK returns. The added delay is between 0 and about one RTT, measured from the previous unacknowledged send.
- The extra roughly 40 ms delayed-ACK term applies only when the outstanding data was a lone small segment.
- The claim that this slows hand-over for all publishers under the first-header race is speculative.

**Impact**

Between 0 and about one RTT of added latency on block completion, verification, persistence and ack, per block, on WAN links. Latency only: nothing is lost or stalled. The amount is small against the block period and the CN's buffer thresholds, but it inflates the CN's header-to-ack and blockEnd-to-ack latency measurements, which feed connection switching.

**Existing mitigations**

None in code. The per-BN config (`clientHttpConfig` / `clientGrpcConfig`) exposes no socket option, so an operator cannot turn Nagle off without a code change. Not specifically tracked; nearest are hiero-consensus-node#19514 (gRPC tuning) and #27604 (WAN latency sensitivity).

**Recommendation**

- Set `tcpNoDelay(true)` in the CN WebClient socket options. The CN already batches at the application level, so Nagle adds nothing.
- Independently, remove the write-write pattern: send the proof request and BlockEnd in one flush, or (a protocol change) carry end-of-block as a flag on the final `BlockItemSet`.
- Add a BN metric for the delay between proof received and BlockEnd received.

**How to test**

netem delay 75 ms each way between CN and BN. On the BN, measure the gap between receipt of the proof batch and receipt of BlockEnd, with and without TCP_NODELAY on the client.

---

### cn-block-buffer-10: block buffer is fully on-heap with a byte limit unrelated to heap size

**Severity:** low (reported medium). **Status:** partially-confirmed. **Repo:** CN.

**Locations**

- CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockBufferConfig.java:52-54
- CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:45-46, 59-63
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockState.java:49, 161
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockBufferService.java:231, 722-745, 958-981, 1380-1423
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockBufferIO.java:216-221, 274-285
- CN:hedera-node/configuration/mainnet/javaOptions:1

**What the code does**

- Defaults: `maxBlocks`=150, `maxBytes`="15g", `workerInterval`=1 s, `maxBlockExecutionSizeBytes`=41943040 (40 MiB, soft: protocol transactions and throttle-exempt payers are exempt), `maxBlockSizeLimitEnabled`=true, `maxInProgressBlocks`=5.
- Each block stores items in a `ConcurrentHashMap<Integer, BufferedItem>` of heap `Bytes`: boxed keys, one record per item.
- 150 x 40 MiB is about 5.86 GiB, so the block-count limit binds before the 15g byte limit. The byte limit is not tied to JVM heap.
- Pruning and saturation are evaluated only in `BufferWorkerTask`, once per `workerInterval`. `HandleWorkflow.java:319` calls `ensureNewBlocksPermitted()` once per round, and that only tests the future set by the worker. Nothing checks the limit when a block is opened or closed.
- Persistence makes three full copies of a block (`PROTOBUF.toBytes`, `Bytes.merge`, `toByteArray`; BlockBufferIO.java:274-282).

**Corrections applied by verification**

1. Production heap is `-Xmx100g -Xms32g` with ZGC on mainnet, testnet, previewnet and preprod. About 6 GB worst case is 6% of max heap; 15g is 15%. The reported OOM / long-GC scenario is not supported.
2. The transient copies are per block and sequential: about 120 MiB peak, not three times the buffer. Persistence runs only on state-snapshot write and on shutdown.
3. Back pressure is off by default: `isBackpressureEnabled()` requires `streamMode==BLOCKS` and `writerMode==GRPC`, and the default `writerMode` is FILE_AND_GRPC. In the default configuration the worker prunes unacknowledged blocks once the buffer exceeds `maxBlocks` or `maxBytes` (BlockBufferService.java:958-981). The cost at the limit is dropped unacked blocks, not memory.
4. Overshoot is bounded by blocks closed in one worker interval: under one block live, more only during faster-than-real-time replay (rate not quantified).

**Impact**

A hygiene and efficiency item at the shipped heap size: a magic byte limit, per-item map and boxing overhead, and several GB of long-lived on-heap data that could be on disk or off-heap. It matters for small-heap deployments (Solo or test networks with a few GB), where 150 x 40 MiB can exceed the heap. Not specifically tracked; loosely related are hiero-consensus-node#25008 and #28398.

**Recommendation**

- Express `maxBytes` as a fraction of the configured heap, or validate it against `Runtime.maxMemory()` at start-up.
- Keep only the hot tail on heap; spill closed blocks to disk or off-heap.
- Replace the per-item `ConcurrentHashMap` with an append-only list published through a volatile count.
- Check the limit when a block is opened, not only on the 1 s tick.

**How to test**

Maximum-size blocks at target TPS with BNs black-holed: record heap, GC pause and time to back pressure or pruning. Repeat during PCES replay of a long backlog, and with a 4-8 GB heap.

---

### cn-block-production-9: indirect proofs cost quadratic work and bytes in the number of pending blocks

**Severity:** low (reported medium). **Status:** partially-confirmed. **Repo:** CN.

**Locations**

- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/BlockStateProofGenerator.java:83-180
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/BlockStreamManagerImpl.java:230, 1081-1082, 1436-1533, 2044-2047, 2056, 2088
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/BlockStreamManager.java:63
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/FileBlockItemWriter.java:437-458

**What the code does**

- `finishProofWithSignature` is `private synchronized` (:1436) and loops over every pending block with number <= the signed block (:1473-1533).
- It is invoked through `signatureFuture().thenAcceptAsync(...)` with no executor (:1081-1082), so it runs on `ForkJoinPool.commonPool`.
- For each block, `generateStateProof` collects `pendingBlocks.stream()` into a fresh `HashMap` (BlockStateProofGenerator.java:87-93), including blocks after the signed one. It emits `NUM_SIBLINGS_PER_BLOCK`=4 siblings plus one freshly hashed timestamp leaf per intermediate block (:130-153), and 4 more for the signed block (:166-171).
- `pendingBlocks` is an unbounded `ConcurrentLinkedQueue`. There is no checkpointing or span limit.
- `writePbjItemAndBytes` and `closeCompleteBlock` (gzip close plus marker-file creation) run inside the monitor (:1523-1524). The fatal-flush path takes the same monitor (:2056, :2088).

**Quantified cost**

About n^2/2 x 5 hashes of work and n^2/2 x 5 x 38 bytes of proof with SHA-256:

| Pending blocks n | Total proof bytes | Oldest block's proof |
|---|---|---|
| 450 | about 19 MB | about 85 KB |
| 1800 | about 300 MB | about 340 KB |

Each proof must also be verified by the BN along a path of the same length.

**Corrections applied by verification**

- The reported trigger (a 15-minute post-crash replay yields 450 indirect proofs) is overstated. Peers' partial signatures are in the replayed events and are incorporated at preHandle and handle (HintsPartialSignatureHandler.java:93-152, 196-213), so most replayed blocks should get direct signatures; only the tail lacks them. This was read, not traced through PCES replay.
- With mock signatures each block is signed immediately (TssBlockHashSigner.java:153-161), so n stays near 1.
- A large n needs a genuine hinTS signing stall while consensus keeps producing blocks (attempt timeout is one day, HintsContext.java:53), or a long run of blocks whose partial signatures never reached this node.
- At n=450 the absolute cost is modest: about 100k SHA-256 leaf hashes and well under a second of CPU.

**Failure scenario**

A hinTS signing stall of about an hour while blocks keep closing. When the first signature lands, one callback holds the manager monitor for seconds on a common-pool thread and emits hundreds of MB of proof bytes. Those bytes go through the block buffer and over the WAN at the moment the buffer is already full of unproven blocks, with a matching verification cost on the BN.

**Impact**

A latent scalability flaw in an abnormal-recovery path, not a steady-state cost. The fatal path only waits for the monitor; it cannot deadlock on it, and `worker.sync()` deliberately runs outside it. No tracked issue; hiero-consensus-node#26909 covers hashing overhead in the same class but not indirect-proof span.

**Recommendation**

- Build the pending-block index once per signature, not once per proof. Cache each block's timestamp-leaf hash. Share the common suffix of sibling hashes.
- Cap the indirect-proof span: sign a periodic checkpoint, or prove a late block against the nearest signed block.
- Move the gzip close and file close off the monitor, and run the callback on a dedicated executor.

**How to test**

Benchmark `finishProofWithSignature` with 100, 500, 2000 and 10000 pending blocks: wall time under the monitor, bytes of proof emitted, and BN verification time for the resulting blocks.

---

### bn-messaging-verify-persist-ack-9: all TSS verifications serialised behind one global fair lock

**Severity:** low (reported medium). **Status:** partially-confirmed. **Repo:** BN.

**Locations**

- BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/NativeVerificationLibrary.java:23-35, 44, 84-97
- BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/verifier/TSSVerifier.java:93-108
- BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/verifier/BlockVerifier.java:102-120
- BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/VerificationServicePlugin.java:108-110
- BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/session/BlockSessionHandler.java:144-149

**What the code does**

- `NativeVerificationLibrary` declares `private static final ReentrantLock LOCK = new ReentrantLock(true)` and wraps every `TSS.verifyTSS` call in it. The class comment says the library does not need the serialisation, and that the lock only narrows, and does not close, a start-up ordering gap.
- `TSSVerifier` is the only caller. `BlockVerifier` creates one for every `signedBlockProof` regardless of block source: no lane or priority awareness at the lock.
- Verification sessions run on a virtual-thread-per-task executor, so the native call pins its carrier.
- Backfill and cloud-storage sessions start immediately and concurrently and share the lock FIFO with PUBLISHER sessions.
- The lock arrived in e9354734 (#3853, new TSS library).

**Corrections applied by verification**

1. "About 100 queued low-priority sessions" is not reachable at defaults. Backfill sends one chunk of `fetchBatchSize`=10, waits for persistence and then 1000 ms. A realistic queue ahead of a live proof is 10-20, and only for blocks still at the TSS stage.
2. Only TSS-proof blocks take the lock. RSA record-file proofs bypass it (BlockVerifier.java:108-120), so backfill of pre-TSS wrapped-record history does not contend.
3. When backfill is filling the range between `lastVerifiedBlock` and the live tip, the live block is held by ordering anyway (`allSourcesRequireOrdering` default true). The lock adds latency only when backfilled TSS blocks are at or below `lastVerifiedBlock` while live is at `lastVerified+1`.
4. Carrier pinning is limited to one carrier at a time, because the lock serialises the call. Waiters park without pinning.
5. Per-proof hinTS time is not established anywhere in the repo. The library caches the WRAPS check for the last 8 combinations; only the hinTS check runs per call.

**Impact**

TSS proof checking is single-core. A live block's proof can wait behind 10-20 queued backfill verifications in bursts, likely sub-second, in the historical-gap-fill-with-TSS-blocks case. This is design debt (a workaround lock on the hot path with a priority inversion between lanes), not a demonstrated cause of multi-second ack delay or CN connection switching. Not tracked; hiero-block-node#4093 and #3615 are adjacent.

**Recommendation**

- Fix the cold-start ordering gap directly (seed `lastVerifiedBlock` deterministically) and remove the lock.
- If the lock stays, let PUBLISHER sessions bypass queued lower-priority sessions.
- Run native verification on a small platform-thread pool sized to cores.
- Add a metric for lock wait time. Consider batch verification during backfill (#3859, #3860).

**How to test**

Measure live-stream ack latency while backfilling 10k TSS blocks at or below `lastVerifiedBlock` from a peer; compare with the lock removed. Record `verification_block_time` and lock wait time.

---

### bn-server-runtime-9: 10 ms flow-control refresh timer runs on virtual threads sharing as few as 4 carriers

**Severity:** low (reported medium). **Status:** partially-confirmed. **Repo:** BN.

**Locations**

- BN:block-node/app/src/main/java/org/hiero/block/node/app/DefaultThreadPoolManager.java:25, 103-120
- BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:86, 215-224, 1328, 1341-1345, 1351-1392, 1413-1441
- BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:228-241
- BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherConfig.java:53-56
- BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/BlockMessagingFacilityImpl.java:163, 290
- BN:charts/block-node-server/values.yaml:98-104, 207-208
- BN:block-node/app/docker/Dockerfile:13

**What the code does**

- `createVirtualThreadScheduledExecutor` returns a `ScheduledThreadPoolExecutor` whose workers are virtual threads. Thread count is `availableProcessors()/2`, floored at 2 and capped at 12: 2 workers under the chart's 4-CPU limit.
- The publisher refresh runs there via `scheduleAtFixedRate` at `flowControlRefreshIntervalNanos`=10 ms. It is the only source of per-handler budget refills, apart from shutdown setting the budget to 1.
- Defaults: `perHandlerMessageBudget`=100, `totalMessageBudgetPerInterval`=1000, `consecutiveFullBudgetIntervalsForPenalty`=15.
- `PublisherHandler.onNext` loops on `parkNanos(refreshInterval)` while its budget is <= 0.
- Helidon handler threads, the forwarder task (:1328) and verification sessions also run on virtual threads. The chart sets requests = limits = 4 CPU and no `jdk.virtualThreadScheduler.*` flag, so scheduler parallelism is 4.
- The base image is Temurin 25, so `synchronized` pinning is not a factor.
- No refresh-lag metric exists in the stream-publisher sources.

**Corrections applied by verification**

- "All plugin work shares the carriers" is too broad. Messaging ring handlers, backfill, app-state, the historic zip mover and the server-status heartbeat all run on platform threads.
- A late refresh matters only when a handler has used its full 100-message budget since the last refill: a catch-up or burst condition. The effect is short extra parking in `onNext` when the CPU is saturated anyway.
- Missed fixed-rate ticks run back-to-back once a carrier frees up, and the refresh sets budgets, it does not accumulate them. The lag itself leaves no lasting harm.
- "Delayed PING acks" and "hundreds of ms" of lag are plausible but not shown by the code. Timer lag under load was not measured.

**Link to the aggregate-hold livelock**

The hold is real in the code (LiveStreamPublisherManager.java:1413-1441): once the aggregate branch zeroes every budget and returns, each handler reads as 100 consumed on the next tick, so with 10 or more handlers the total stays at or above 1000 and refills are withheld indefinitely. A late refresh widens the window in which the total can reach 1000, so it is a contributing trigger. That severity belongs to the livelock finding, not this one.

**Impact**

A hardening and hygiene item on its own. No tracked issue covers the refresh timer; hiero-block-node#4020 / draft PR #4093 (executors to platform threads) and #3615 are adjacent.

**Recommendation**

- Run the refresh and other watchdog timers on a dedicated platform thread.
- Export refresh lag (actual interval minus configured) as a metric.
- Set `-Djdk.virtualThreadScheduler.parallelism` explicitly in the chart (possible today through `blockNode.config.JAVA_TOOL_OPTIONS`).
- Keep CPU-heavy work (hashing, compression, native verification) on a bounded platform pool.

**How to test**

Run the BN with a CPU limit of 2-4, feed maximum-size blocks from 12 simulated publishers plus concurrent subscriber range reads. Record the distribution of actual refresh intervals and of `publisher_flow_control_individual_pauses`.

---

### gap-cn-wrb-precutover-stream-10: WRB hash computation repeats serialisation on the handle thread

**Severity:** low (reported medium). **Status:** partially-confirmed. **Repo:** CN. Not on the CN->BN publish path; pre-cutover migration window only.

**Locations**

- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/records/impl/BlockRecordManagerImpl.java:767-773, 813-814, 842-869, 876-885, 1034-1070
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/records/impl/WrappedRecordFileBlockHashesCalculator.java:63-101
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/records/impl/WrappedRecordSidecarUtils.java:36-37, 52, 102-117
- CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/records/impl/WrappedRecordFileBlockHashesDiskWriter.java:64-80, ~108-113
- CN:platform-sdk/base-crypto/src/main/java/org/hiero/base/crypto/HashingOutputStream.java:45-49

**Config defaults**

| Property | Default |
|---|---|
| `liveWritePrevWrappedRecordHashes` | true |
| `writeWrappedRecordFileBlockHashesToDisk` | false |
| `blockStream.streamWrappedRecordBlocks` | false |
| `BlockStreamJumpstartConfig.blockNum` | -1 |

**What the code does**

- Retention: every `RecordStreamItem` and sidecar record of the block is kept in lists whenever either of the first two flags is set (:767-773), independent of jumpstart, voting and WRB streaming.
- `closeCurrentRecordFileIfOpen` calls `updateWrappedBlockHashes` inline when `(votingBlockNumInitialized() || votingComplete) && liveWritePrevWrappedRecordHashes()`. There is no executor. The `streamWrbEnabled` check comes afterwards, so the work runs whether or not WRB streaming is on.
- Redundant work in that computation:
  - three list copies of the block's items (two `List.copyOf`, one `new ArrayList<>`);
  - each sidecar record serialised twice (size decision at WrappedRecordSidecarUtils.java:52, hashing at :108);
  - the sidecar hash pushed through `new GZIPOutputStream(OutputStream.nullOutputStream())` wrapped by `HashingOutputStream`, which digests before it writes, so the deflate output is computed and discarded;
  - the full `RecordFileItem` serialised to `Bytes`, then copied again with `toByteArray()` for the leaf hash.
- The disk writer repeats the computation on its own single-thread executor when `writeWrappedRecordFileBlockHashesToDisk`=true.

**Corrections applied by verification**

- With pure defaults (jumpstart -1, voting not complete) the synchronous computation does not run; only the retention does.
- The disk-writer repeat is off by default and off the handle thread.
- "Tens to hundreds of ms of handle stall every 2 s" is an unmeasured estimate for a 20,000-item block at 10k TPS. At mainnet-typical load the per-block cost is far smaller.

**Impact**

Bounded CPU and allocation waste on the handle thread, proportional to record block size, during the migration window. No correctness or availability consequence. On the WRB streaming path the serialised bytes are already reused (:884-885). Not specifically tracked; nearest are hiero-consensus-node#26909 / PR #26912 and the cutover epic #24383.

**Recommendation**

- Hash sidecars without the gzip stage. Serialise each sidecar record once.
- Hash the serialised item without the `toByteArray()` copy.
- Move the computation off the handle thread and join the two hashes at the next block close, as the running hash already does.
- Reuse the items already serialised by the record writer.

**How to test**

JMH or load test of handle-thread time in `closeCurrentRecordFileIfOpen`, with `liveWritePrevWrappedRecordHashes` on and off, at 10k TPS with contract sidecars and voting state present.

---

### gap-bn-optional-plugins-ack-path-5: state-management-hashgraph applies state inline on a gating notification thread

**Severity:** low (reported medium). **Status:** confirmed. **Repo:** BN. The plugin is opt-in/beta and absent from every helm profile and from the app's default plugin set.

**Locations**

- BN:block-node/state-management-hashgraph/src/main/java/org/hiero/block/node/state/management/StateManagementPlugin.java:278, 315-354, 437-512, 623-655, 765-858, 923-935
- BN:block-node/state-management-hashgraph/src/main/java/org/hiero/block/node/state/management/StateManagementConfig.java:10-13
- BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/BlockMessagingFacilityImpl.java:554, 579, 729-765, 976-998
- BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/MessagingConfig.java:44
- BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:586

**What the code does**

- The plugin registers with `registerBlockNotificationHandler(this, true, name())`. The messaging facility never reads the `cpuIntensiveHandler` flag; `registerHandler` adds a gating sequence for every handler. The notification ring has 32 slots (`blockNotificationQueueSize`), and publishers use blocking `ringBuffer.publishEvent`.
- For the next expected block, `handleVerification` holds the fair `applyLock` and synchronously runs: footer parse, `rootHashOf(hashingImmutable)` (`state.getRoot().getHash()` of the sealed previous copy), `applier.applyBlock` (one VirtualMap put or remove per state change), and `lifecycleManager.copyMutableState()`. There is no deadline. The source comment says the cost "on a full-size state is not yet measured (#4031)".
- The catch-up thread takes the same lock per block and does a blocking history read inside it (:623-655), so a live notification can wait for one catch-up block before it can even drop an out-of-order block.
- Failures set `applyHalted` and the handler becomes a no-op until restart. There is no `serverHealth` or shutdown call, only gauges (`state_apply_halted`, `state_ready`, `state_block_lag`, `state_apply_latency_ms`).
- Only `loadSnapshot` is called; no code writes a snapshot. After every restart the plugin replays from an operator-provided snapshot under `state.management.snapshotRecentPath` (default `/opt/hiero/block-node/data/state/snapshot/recent`) or from genesis.

**Not verified:** the catch block of `applyGuarded` (around line 600), so the reported distinction that an `Error` escapes to the ring's `LoggingExceptionHandler` without halting is unconfirmed. The per-block cost is unmeasured by anyone, so the stall is plausible, not demonstrated.

**Failure scenario**

An operator enables the plugin on a publisher-facing BN. Hash + apply + copy takes longer than the block interval for 32 or more consecutive notifications (large state-change blocks, or MerkleDb flush back-pressure inside `copyMutableState`). The ring fills, `sendBlockVerification` / `sendBlockPersisted` block, `LiveStreamPublisherManager.handlePersisted` stops being called, and acks stop for every CN on this BN while blocks are persisted normally. Nothing reports unhealthy.

**Impact**

A promotion gate, not a current production risk. It is one instance of the general property that any slow gating notification handler stalls acks. Tracked as hiero-block-node#4031 (cost) and #3615 / #3612 (ring sizing and back-pressure); also acknowledged in BN:docs/design/state/live-state.md:281, 728.

**Recommendation**

- Move apply to the plugin's own thread behind a bounded queue of block numbers. The catch-up path already reads from history, so the handler can record "tip is N" and return.
- Add an apply-latency budget that degrades the plugin to catch-up mode.
- Persist snapshots periodically.
- Report `applyHalted` through server health.
- Gate promotion from beta on measured per-block cost at mainnet state size.
- Either honour the `cpuIntensiveHandler` flag in the messaging facility or remove it.

**How to test**

Use a test double for `VirtualMapStateLifecycleManager` whose `copyMutableState` sleeps 5 s. Stream 100 blocks at 2 s cadence with stream-publisher enabled and assert that ack latency stays bounded. Today the expectation is that acks stall once 32 notifications are outstanding.

---

### Low-severity findings not independently verified

These nine were reported by auditors and not re-checked by a verifier. Each is a latency floor or a constant-factor cost with no outage scenario. Treat the numbers as the reporter's reading of the code.

#### cn-streaming-connection-10 (+ x-performance-8): sleep/poll worker and unsignalled forwarder (both)

- **Locations:** CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java:653-657, 829-852, 859-867; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodePublisherConnection.java:561-568; CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java; BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:78, 327, 1573, 1601; BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/hasher/BlockHasher.java:48.
- **What the code does:** the CN worker has no signal from block production. It polls `BlockState` every `connectionWorkerSleepDuration`=10 ms and flushes an open block's items only when `maxRequestDelay`=100 ms has elapsed since the last successful send or the soft limit is reached. A new block's header can therefore wait about 110 ms, which matters because the BN's first-header race decides who uploads the block. Each request is submitted to a fresh virtual thread and awaited synchronously. BlockEnd is always a separate message after the proof. The worker's class javadoc lists "request contains the block proof" as a flush trigger that the code does not implement; it works only because the block is closed immediately after the proof.
- **BN side:** the forwarder waits on a condition with a 5 ms timeout that only `handleAccept` signals. It waits up to 5 ms after storing the proof and another unconditional 5 ms after sending it; `endOfBlock()` does not signal. The hasher polls its deque with a 200 us park.
- **Impact:** up to about 10 ms (CN) plus about 10 ms (BN) per block on proof-to-verify time and up to 110 ms of staleness on mid-block items, independent of load.
- **Recommendation:** signal the worker from `BlockState.addSerializedItem` and `closeBlock`, with a timed wait as fallback. Flush immediately on block close and coalesce proof and BlockEnd into one write. Signal the BN forwarder from `endOfBlock()`. Longer term, a single writer thread that owns serialisation removes the per-request thread hop.
- **Test:** distribution of (block closed -> proof bytes written) and (item added -> item bytes written) at 1 TPS and peak TPS; assert p99 proof-to-wire under 2 ms on loopback.

#### cn-connection-manager-6 (+ x-liveness-11): slightly-behind BN re-probed on every monitor tick (CN)

- **Locations:** CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeConnectionManager.java:835, 1386-1397, 1410-1432; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNode.java:608-634; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeServiceConnection.java:163.
- **What the code does:** a BN whose wanted block is below the CN's earliest buffered block is out of range, and the cool-down depends on distance. With `maxBlocks`=150: 53 or more blocks behind gives 30 s, 30 to 52 gives 15 s (thresholds at 35% and 20%), fewer than 30 gives `CoolDownType.NONE`. A node with no cool-down stays a candidate. If it has better priority than the active node (once the 10 s global cool-down has elapsed), or there is no active connection, selection runs on every 200 ms pass. Each probe builds a new service client (new TCP and, if configured, TLS handshake), calls `serverStatus`, closes the client, and writes INFO lines not covered by `suppressNoisyMonitorLogging`. No stream is opened, so the CN never tells the BN it is too far behind.
- **Scenario:** a priority-1 BN is down for 40 s while 30 CNs fail over. On return it wants a block about 10 below each CN's earliest. Each CN opens and closes about 5 connections per second to it (about 150 handshakes per second in total) and writes about 15 INFO lines per second. One reporter describes the window as self-limiting at about a minute (the gap grows to 30 as the CN prunes); the other notes it is permanent if the BN holds its distance and has no backfill source.
- **Recommendation:** apply a short jittered cool-down to any out-of-range result, rate-limit probes per node regardless of trigger, and reuse one long-lived service client per BN.
- **Test:** stop a higher-priority BN for 40 s under load, restart it without a backfill source, and count `serverStatus` calls, new connections per second and CN log line rate.

#### bn-server-runtime-13 (+ x-performance-11): HTTP/2 window and frame settings (both)

- **Locations:** BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/WebServerHttp2Config.java:26-30; BN:block-node/app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java:218-228; BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:40; CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:74; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/config/BlockNodeHelidonHttpConfiguration.java; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeClientFactory.java:97; Helidon 4.3.4 `WindowSizeImpl.Strategy.Type.select` and `Http2Connection.writeServerSettings` (library source).
- **What the code does:** `initialWindowSize` and `maxFrameSize` are both 8,388,608. In Helidon 4.3.4 the receive-window strategy is BISECTION only when `maxFrameSize*4 <= initialWindowSize`; otherwise SIMPLE, which writes a WINDOW_UPDATE per DATA frame consumed. The connection window is raised to the same 8 MiB, so one stream can occupy the whole connection window. `maxMessageSizeBytes` (131,072,000) equals the CN hard limit; a maximum-size message needs at least 16 window round trips. An 8 MiB frame is read fully into heap before dispatch and blocks interleaved control frames (PING, WINDOW_UPDATE, RST) while it is written.
- **Reconciliation with cn-transport-8:** that finding shows the PBJ client (0.14.0) ignores the BN's advertised MAX_FRAME_SIZE and sends 16 KiB frames. If that holds for 0.16.2, the single-8-MiB-frame concern in x-performance-11 does not occur with the current CN client, while the per-frame WINDOW_UPDATE cost applies to every 16 KiB frame.
- **CN client:** HTTP/2 and gRPC client settings come from Helidon defaults unless block-nodes.json supplies them (ping disabled, `priorKnowledge` false, 15 s flow-control block timeout, no socket buffer or TCP_NODELAY settings). Transport behaviour differs per operator file and is untested as a matrix. A window of one max-size frame also means the sender blocks in flow control as soon as the BN's connection thread is parked for more than one frame's worth of data, which feeds the CN's fixed send timeout.
- **Impact:** no outage. An extra small write and syscall per inbound DATA frame; per-stream throughput bounded by window/RTT (8 MiB / 250 ms is about 32 MiB/s, adequate).
- **Recommendation:** a smaller max frame (64 KiB to 1 MiB) with the 8 MiB stream window so Helidon batches window updates; a connection window that is a multiple of the stream window; a publisher message limit derived from the CN's actual limits; fixed, tested CN client transport defaults.
- **Test:** netem 250 ms RTT / 0.1% loss between simulator and BN; compare ingest throughput, WINDOW_UPDATE count and CPU for current and proposed settings.

#### cn-block-production-13: handle-thread costs at block close (CN)

- **Locations:** CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/BlockStreamManagerImpl.java:964-1057, 1394-1405; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/FileAndGrpcBlockItemWriter.java:45-66; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/FileBlockItemWriter.java:425-429.
- **What the code does:** closing a block on the handle thread performs `worker.sync()` three times and joins the future for the state hash of the previous block's final round. `prngSeed()` also syncs the pipeline. `FileAndGrpcBlockItemWriter` evaluates `shouldForwardNormalBlockStreamToGrpc()` (two config record lookups) on every item, open and close. The file leg copies each item with `Bytes.toByteArray()` although the bytes were just wrapped from an array. Gzip for the file leg runs on the sequential task chain that hashes items (when the 4 MB buffer fills) or under the manager monitor at close.
- **Scenario:** with a large state, if hashing round R's state takes longer than the 2 s block period, every block close blocks the handle thread on the join.
- **Recommendation:** capture the forwarding decision once per block; pass the existing array to the file leg; export the state-hash join time as a metric and consider letting the footer's start-of-block state hash lag one more block; compress on a dedicated thread.
- **Test:** profile block close on the handle thread at target TPS with a production-sized state: time per sync, time in the join, allocation rate in the writer path.

#### bn-messaging-verify-persist-ack-12: every block serialised, compressed and written twice (BN)

- **Locations:** BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileRecentPlugin.java:434-438; BN:block-node/blocks-file-historic/src/main/java/org/hiero/block/node/blocks/files/historic/BlockFileHistoricPlugin.java:352-363, 447-451; BN:block-node/blocks-file-historic/src/main/java/org/hiero/block/node/blocks/files/historic/ZipBlockArchive.java:83-110.
- **What the code does:** in the default profile, files-recent and files-historic each handle a successful `VerificationNotification` by running `BlockUnparsed.PROTOBUF.write` through a ZSTD stream into their own file. The zip step later reads each staged file fully into memory and writes it a third time. The bytes are identical in both tiers.
- **Impact:** about 2x CPU for serialisation and zstd and 2x write I/O per block on the notification ring. The historic write gates the shared ring although it does not produce the ack.
- **Recommendation:** compress once, off the ring, and hand compressed bytes to providers. Let the historic tier hard-link or reflink the recent file, or zip directly from the recent tier. Move historic staging off the gating handler thread.
- **Test:** verify-to-ack latency and CPU per block with files-historic enabled versus disabled at 1, 5 and 20 MB block sizes.

#### x-performance-12: blocks forwarded to verification strictly one at a time (BN)

- **Locations:** BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:1517, 1609; BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/session/BlockSessionHandler.java.
- **What the code does:** the single `MessagingForwarderTask` picks the lowest block in `queueByBlockMap` and stays on it until its proof and BlockEnd arrive. Items of N+1 and N+2, accepted while N is open, sit in handler queues unhashed, although leaf hashing is independent of N and verification already supports concurrent sessions (`activeSessionsBufferSize`=101).
- **Scenario:** the proof for N arrives 3 s late (the protocol tolerates proofs lagging a few block periods; the stall threshold is 3 blocks). N+1 and N+2 are then forwarded, hashed and persisted one after another, so their acks are delayed by the sum of earlier blocks' hash and write times. BN queue memory grows meanwhile.
- **Recommendation:** forward and hash later blocks concurrently as items arrive (one live session per in-flight block); keep only proof verification and persistence ordering sequential.
- **Test:** simulator with proofs delayed 2-3 block periods and 5 MB blocks; measure per-block ack latency after the delayed proof arrives, and BN queue memory.

#### gap-x-quiescence-idle-windows-6: leaving quiescence is polled once per second (CN)

- **Locations:** CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/quiescence/QuiescedHeartbeat.java:73-93, 117-131; CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:71-72; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/quiescence/QuiescenceController.java:73-83; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/workflows/ingest/SubmissionManager.java:181-196.
- **What the code does:** nothing pushes a wake. A transaction accepted at ingest only raises a counter; the node leaves QUIESCE when its heartbeat (`scheduleAtFixedRate`, `blockStream.quiescedHeartbeatInterval`=1 s) next runs. Every peer likewise leaves QUIESCE on its own next tick after pre-handling the gossiped event. In BLOCKS mode, entry into quiescence is evaluated only when a block signature completes.
- **Impact:** where quiescence actually engages (well under one transaction per block), each isolated transaction pays roughly 1-2 s of extra time to finality and correspondingly later block delivery to BNs. Mainnet's traffic floor keeps it out of this regime today.
- **Recommendation:** trigger the status check from successful submission to the transaction pool and from pre-handle of a relevant gossiped transaction; keep the heartbeat only for the TCT.
- **Test:** quiesce, submit one transfer, measure submit-to-consensus time over 50 repetitions; compare with quiescence disabled.

#### gap-x-tss-proof-liveness-6: one consensus transaction per node per block for partial signatures (CN)

- **Locations:** CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/workflows/handle/HandleWorkflow.java:712-725, 929-939; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/hints/handlers/HintsPartialSignatureHandler.java:93-124, 127-152; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/hints/impl/HintsSubmissions.java:143-163; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/hints/impl/HintsServiceImpl.java:213-215.
- **What the code does:** in the default mode the aggregate signature is assembled from partial signatures at pre-handle, before consensus. The same partial signatures are ordinary node transactions: each node submits one per block, each reaches consensus, is dispatched on the handle thread, and is written to the block stream as a signed-transaction item plus a result item. Node-submitted transactions are excluded from the record stream only. After threshold, remaining partial signatures are still BLS-verified at pre-handle, because validation runs before the already-complete check. Handle-time work is useful only for a lagging node's retry path and for deterministic mode.
- **Impact (item sizes not measured; reporter estimates 250-350 bytes per transaction plus result):** with about 31 nodes and 2 s blocks, about 15 node transactions per second of baseline handle load and on the order of 10 KB per block of incompressible content with no value once the proof exists. That is several hundred MB per day (order of 100+ GB per year) in every BN's storage and on every CN->BN stream; it dominates block size on an idle network and scales linearly with roster size.
- **Recommendation:** skip BLS verification in pre-handle when the attempt for that (hash, construction) is already complete. Measure the per-block byte share of `HintsPartialSignature` items. Longer term, keep partial signatures out of the permanent stream (gossip-only payloads, a transaction class excluded from block items once aggregated, or batching).
- **Test:** idle network for an hour in BLOCKS mode; report bytes per block by item type and compare with `forceMockSignatures=true`.

#### gap-x-concurrency-2-8: ordering and hashing waits are unsignalled sleep-polls (BN)

- **Locations:** BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/session/ResultOrderingManager.java:35-46; BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/hasher/BlockHasher.java:180-182; BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/VerificationConfig.java:38-41.
- **What the code does:** a verified session waiting for its turn loops on `LockSupport.parkNanos(500 us)` reading `lastVerifiedBlock`. A session waiting for items loops on a 200 us park polling its deque. Neither is signalled. Each parked session is a virtual thread rescheduled 2,000 (ordering) or 5,000 (hashing) times per second.
- **Scenario:** with `activeSessionsBufferSize`=101 and block N missing or failed, up to 100 sessions sit in the ordering loop: about 200,000 timer wake-ups per second on the virtual-thread carriers shared with publisher I/O and the 10 ms refresh timer (see bn-server-runtime-9), for as long as N is missing. In the normal case it adds up to 0.5 ms per block between verification and release and up to 0.2 ms per batch in hashing.
- **Recommendation:** keep waiting sessions in a map keyed by block number and complete the next one's future when `lastVerifiedBlock` advances. Use a blocking queue or `LinkedTransferQueue` for item hand-off to the hasher.
- **Test:** withhold block N, feed N+1..N+100; measure carrier CPU and publisher `onNext` latency with and without the withheld block.