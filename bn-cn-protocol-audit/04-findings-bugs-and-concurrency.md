## Bugs and concurrency defects

This section catalogues 32 findings (plus 10 duplicate reports folded into them): 2 high, 11 medium, 19 low. Every finding went through at least one verification pass that re-read the production code; where a verifier corrected the description or severity, the corrected version is what is written here. Nothing was executed: all results are from static reading at BN HEAD 232ca055 and CN HEAD 5c0d5a8c. One later exception: finding 8 was reproduced by a unit test after the audit (see its entry).

Status values: **confirmed** (verifier traced the path and found no guard), **partially-confirmed** (mechanism is real, but reach, trigger or impact was narrower than first reported).

Path shorthands used in citations:

| Shorthand | Expands to |
|---|---|
| `BN:…/publisher/` | `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/` |
| `BN:…/verification/` | `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/` |
| `BN:…/backfill/` | `BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/` |
| `BN:…/recent/` | `BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/` |
| `BN:…/historic/` | `BN:block-node/blocks-file-historic/src/main/java/org/hiero/block/node/blocks/files/historic/` |
| `BN:…/messaging/` | `BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/` |
| `CN:…/app/` | `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/` |
| `CN:…/blocks/` | `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/` |
| `CN:…/streaming/` | `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/` |
| `CN:…/config/data/` | `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/` |

Library caveat that applies to every finding touching the CN write path: PBJ and Helidon internals were read from PBJ 0.14.0 and Helidon 4.3.4 sources (the only ones in the local Gradle cache). The CN pins PBJ 0.16.2 (`CN:settings.gradle.kts:8`) and Helidon 4.5.4 (`CN:hiero-dependency-versions/build.gradle.kts:17`). Re-check against the pinned versions before acting.

### Summary

| # | Id (duplicates) | Title | Repo | Severity | Status |
|---|---|---|---|---|---|
| 1 | bn-publisher-handler-2 (bn-publisher-manager-2, spec-conformance-2) | EndOfBlock without a BlockProof wedges the BN forwarder and ack watermark permanently | BN | high | confirmed |
| 2 | x-lifecycle-upgrade-1 (cn-block-production-1) | Freeze-upgrade drops unproven blocks after a 60 s timeout; pending-block recovery has no writer | CN | high | partially-confirmed |
| 3 | cn-streaming-connection-3 (cn-transport-2, spec-conformance-8, x-performance-2, x-concurrency-2) | Send timeout cancels a frame-split write, then re-sends the block on the same stream | both | medium | confirmed |
| 4 | bn-publisher-handler-7 (x-concurrency-8) | PublisherHandler shutdown path: non-atomic guard, `isActive` not cleared, budget=1 release, cross-thread `resetState` | BN | medium | partially-confirmed |
| 5 | cn-connection-manager-4 | Buffer-saturation switching ignores its "recovering" guard and ping-pongs between BNs | CN | medium | confirmed |
| 6 | cn-block-buffer-6 | Buffer snapshot is skipped when nothing is unacked; stale directory reloaded as live unacked blocks | CN | medium | partially-confirmed |
| 7 | gap-cn-iss-fatal-path-2 | Snapshot reloaded by block number only; a snapshot block overrides the freshly produced block on the gRPC leg | CN | medium | partially-confirmed |
| 8 | bn-publisher-manager-4 | Resend-stall rule baselines on the ack watermark; a progressing resender gets no grace | BN | medium | partially-confirmed |
| 9 | bn-messaging-verify-persist-ack-10 | Re-persisting a stored block truncates and rewrites the live file under concurrent readers | BN | medium | confirmed |
| 10 | bn-backfill-recovery-5 | Backfill peer selection ignores verification outcome; a bad copy at the preferred peer is re-fetched forever | BN | medium | confirmed |
| 11 | bn-backfill-recovery-7 | Live-tail high-water mark stays latched when a gap run ends with an exception | BN | medium | confirmed |
| 12 | x-lifecycle-upgrade-9 | Unrecognised proof type is classified MISSING_MANDATORY_ITEM and causes an uncapped resend loop | BN | medium | partially-confirmed |
| 13 | gap-cn-wrb-precutover-stream-6 | Freeze handling does not cover the last WRB (wrong number space in ack wait; unproven freeze WRB unrecoverable) | CN | medium | partially-confirmed |
| 14 | cn-transport-13 (x-concurrency-9) | Close on a dead connection costs extra timeouts and can throw from `close()` | CN | low | confirmed |
| 15 | x-concurrency-3 | Unsynchronised writers on one gRPC call (EndStream / `completeRequests` vs worker send) | CN | low | confirmed |
| 16 | bn-publisher-handler-11 | Repeated header for the in-progress block swaps the queue under the forwarder; partial content forwarded twice | BN | low | confirmed |
| 17 | x-concurrency-4 (cn-streaming-connection-9) | Manager publishes the active connection after activating it, with no liveness re-check | CN | low | partially-confirmed |
| 18 | x-concurrency-11 | Per-node and global active-connection counters leak on an `onActive`/`onClose` interleaving | CN | low | confirmed |
| 19 | x-liveness-12 | Back pressure is not released if the mode stops qualifying while the handle thread waits | CN | low | confirmed |
| 20 | gap-x-concurrency-2-3 | Proof completion polls a pending block before writing it; a failure leaves the buffer block open | CN | low | partially-confirmed |
| 21 | cn-block-buffer-11 | Buffer byte counter drifts upward | CN | low | partially-confirmed |
| 22 | cn-block-production-11 | Pending-block recovery sharp edges | CN | low | partially-confirmed |
| 23 | gap-cn-wrb-precutover-stream-12 | RECORDS mode: old connection manager and buffer never shut down on reconnect | CN | low | confirmed |
| 24 | gap-x-quiescence-idle-windows-4 | Observers closed with IDLE_RECEIVE on wake after >30 s without a closed block | CN | low | partially-confirmed |
| 25 | gap-x-quiescence-idle-windows-5 | Heartbeat changes the quiescence command without updating `lastQuiescenceCommand` | CN | low | partially-confirmed |
| 26 | gap-cn-iss-fatal-path-6 | GRPC-mode ISS capture assumes a BN never acks the ISS block; pruning ignores `isClosed` | CN | low | confirmed |
| 27 | gap-x-concurrency-2-1 | Historic zip mover can archive a staging file mid-rewrite, unvalidated | BN | low | partially-confirmed |
| 28 | gap-x-concurrency-2-5 | BackfillPlugin and CloudStorageDownloadPlugin are unintentionally non-gating on the notification ring | BN | low | partially-confirmed |
| 29 | gap-x-concurrency-2-6 | First verified block on an empty node advances `lastVerifiedBlock` before its notification | BN | low | confirmed |
| 30 | gap-x-concurrency-2-7 | Batches of a block whose header batch was rejected are appended to an older publisher session | BN | low | partially-confirmed |
| 31 | bn-publisher-manager-14 | Forwarder ignores interruption on shutdown and polls before send | BN | low | partially-confirmed |
| 32 | bn-server-runtime-11 | `BlockNodeApp.shutdown()` is not idempotent and guards only `IOException` | BN | low | partially-confirmed |
| 33 | gap-x-ops-readiness-signals-6 | Dashboard panel "Wrapped Record File Block Hashes Gap Detection" queries the back-pressure gauge | CN | low | confirmed |

(33 rows because findings 6/7 and 14/15 are closely related pairs that are discussed together below; 32 primary ids.)

---

## High severity

### 1. EndOfBlock without a BlockProof wedges the BN forwarder and ack watermark permanently

**Ids:** bn-publisher-handler-2, bn-publisher-manager-2, spec-conformance-2 · **Repo:** BN · **Severity:** high · **Status:** confirmed (two independent verifiers, no escape route found)

**What the code does**

- `handleEndOfBlock` (`BN:…/publisher/PublisherHandler.java:648-692`) logs at INFO when `endOfBlock.blockNumber()` differs from the block being streamed (661-669) and never checks that a `BlockProof` was received. `handleAccept` (808-833) tracks cumulative bytes only; there is no proof-seen flag. It calls `publisherManager.endOfBlock(currentStreamingNumber)` and on ACCEPT resets the handler (`resetState`, 950-955), so a later disconnect does not call `blockIsEnding` (390-395 require mid-block).
- `endOfBlock(N)` (`BN:…/publisher/LiveStreamPublisherManager.java:327-351`) adds N to `endBlocksReceived` and unconditionally removes N from `activeStreamHandlerByBlock`.
- The single `MessagingForwarderTask` (1522-1605) finishes a block only after `blockProofs` contains it, and `blockProofs.put` (1541) happens only when the **last** item of a polled batch is a proof (1537 checks `getLast()`). Without that it stays in the `queue != null && !blockProofs.containsKey(N)` branch (1527), looping on `waitForDataReady`. `determineCurrentBlockNumber` (1609-1630) keeps returning `lastForwardedBlockNumber` while its key is in `queueByBlockMap`, so later complete blocks are never forwarded. The header batch of N has already been forwarded to messaging before the wedge.
- Every path that removes a queue entry is unreachable for N:
  - `blockIsEnding` (357): handler state was reset.
  - `checkForStalledHandlers` / `endStalledBlock` (836-864, 882): iterates `activeStreamHandlerByBlock`, which no longer holds N, and skips blocks in `endBlocksReceived`.
  - `clearObsoleteQueueItems` (758-775): called with the *clamped* ack. `correctForResendAndStreaming` (715-728) returns `queueByBlockMap.firstKey() - 1 = N-1`, so `headMap(N-1, true)` never contains N, even when backfill persists N itself (and no ack is sent either).
  - `discardIfInconsistent` (1031-1052): requires `blockProofs.containsKey(N)`.
  - `registerQueueForBlock` (306-319) would replace the queue, but a header for N from any other publisher gets SKIP from `getActionForHeader` (1099-1130): N is not in `blocksToResend`, N > lastPersisted, N < nextUnstreamed.
  - Only `endAllHandlersAndClearTracking` (673-700) or `shutdown` (417) clear it. The former needs a failed PUBLISHER persistence or an END_ALL verification failure, neither of which can arise because nothing after N's partial items reaches verification (an incomplete session yields CANCELLED_INCOMPLETE, which is NO_STREAM_ACTION, 557-559). The forwarder restart timer (1261) only restarts a *finished* task.
- Later blocks keep being accepted: `resolveActionForHeader` (1220-1228) CAS-advances `nextUnstreamed` on every accepted header with no cap relative to `lastPersisted` or `lastForwarded`, and `PublisherConfig` has no queue-count or byte bound. Per-block ceiling is `maxTotalBlockBytes = server.maxMessageSizeBytes` = 131_072_000 (`BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:40`).
- Exposure: `StreamPublisherPlugin` is `ThrottleExempt` (`BN:…/publisher/StreamPublisherPlugin.java:47-51`) and the module has no authentication or TLS identity check. The publisher port defaults to the shared `server.port` (`producer.port` default null).

**Failure scenario.** A client (buggy or hostile) sends a `BlockItemSet` whose first item is a header for the BN's next expected block (learnable from server status or any SEND_BEHIND/SKIP response), then `EndOfBlock`. Two messages; the per-handler message budget (100 per 10 ms interval) is irrelevant. The same wedge follows if a proof is sent but is not the last item of its batch. The handler returns to idle and may disconnect. From then on the BN forwards nothing and acknowledges nothing; persisting N via backfill does not unwedge it. Honest CNs get SKIP for N and ACCEPT for N+1, N+2, …, each of which sits complete in heap (up to ~125 MB each) until OOM or restart. An honest CN does not produce this sequence: it sends BlockEnd only when `block.isClosed()` (`CN:…/streaming/BlockNodeStreamingConnection.java:834, 907-921`) and the block is closed after the proof is written (`CN:…/streaming/GrpcBlockItemWriter.java:116`).

**Impact.** One BN's publish path is dead until process restart, per two-message request. CNs time out on missing acks and move to other BNs; backfill can still fill the wedged BN's storage, but it cannot ack. A client that can reach every Tier-1 BN's publish port can wedge them all, which pushes CNs toward buffer saturation. The only barrier is operator-side network policy: `BN:docs/block-node/operations/network-ports-and-protocols.md:243` tells operators to restrict inbound 40984 to CN source IPs, while the same doc states the Helm chart ships no NetworkPolicy (:239) and lists the Publish API as externally exposed h2c (:31). No metric or watchdog flags the wedged block. Not tracked as this trigger (adjacent: hiero-block-node#3996/#3998, #3995, #1478, #1840; #4106 describes an ack-stall symptom).

**Recommendation**

1. At EndOfBlock require the number to match and require that the handler saw a `BlockProof` as the final item (flag in `handleAccept`); otherwise treat as mid-block abandon: `blockIsEnding` plus `EndOfStream(INVALID_REQUEST)`.
2. Do not drop the `activeStreamHandlerByBlock` entry until the forwarder has emitted the end of the block, so stall detection still covers it.
3. Call `clearObsoleteQueueItems` with the persisted block number, not the clamped ack.
4. Bound `queueByBlockMap` by block count and bytes; answer SEND_BEHIND/SKIP beyond the bound.
5. Add a wall-clock watchdog and a metric on the forwarder's current block.

**Test.** Simulator publisher sends header(N) then EndOfBlock(N) with no proof while two honest publishers keep streaming. Assert N is re-requested, acks continue, and BN heap stays bounded. Variants: EndOfBlock(N+7) while streaming N; proof present but not last in its batch. No existing stream-publisher test covers a no-proof EndOfBlock.

---

### 2. Freeze-upgrade drops unproven blocks after a 60 s timeout; the pending-block recovery path has no writer

**Ids:** x-lifecycle-upgrade-1, cn-block-production-1 · **Repo:** CN · **Severity:** high (reported critical; lowered by both verifiers) · **Status:** partially-confirmed: mechanism confirmed, trigger frequency and BN-side consequences not demonstrated

**What the code does**

- At the freeze round the handle thread calls `awaitFreezeRoundBlockProofsAndAcks` (`CN:…/app/Hedera.java:1784-1789, 1799-1866`). It waits on `allOf(pendingBlockProofsFuture, noOpenWrbWritersFuture)` and, only if `writerMode` is GRPC/FILE_AND_GRPC **and** `hasActiveStreamingConnection()` is true at that instant (1868-1895), on `acknowledgedThroughFuture(freezeBlockNumber)`, via `.get(hedera.nowFrozenWriteTimeout)`; default 60 s (`CN:…/config/data/HederaConfig.java:95`). All four catch branches (Timeout, Interrupted, Execution, Runtime) only `log.warn("… returning the freeze state to the platform anyway")`. Nothing is flushed or persisted in any of them.
- `FREEZE_COMPLETE` (`Hedera.java:766-775`) runs `shutdownGrpcServer`, `clprRuntime().stop()`, `closeRecordStreams()`, `blockNodeConnectionManager().shutdown()`. Nothing touches `BlockStreamManagerImpl.pendingBlocks`.
- `BlockBufferService.persistBufferImpl` (`CN:…/streaming/BlockBufferService.java:869-872`) persists only `BlockState::isClosed` blocks above the ack watermark; a `BlockState` is closed only after the proof is written (`GrpcBlockItemWriter.java:115-116`). Shutdown then clears the buffer (230-236).
- The only production caller of `flushPendingBlock` for block-stream pending blocks is `drainAndFlushPendingBlocks` (`CN:…/blocks/impl/BlockStreamManagerImpl.java:2098-2112`), reached only from fatal-shutdown triage (2057, 2089). Commit b2d9338469 (#25268) removed the `endRound` branch `if (hintsEnabled && roundNum == freezeRoundNumber) { pendingBlocks.forEach(b -> b.writer().flushPendingBlock(...)) }` and replaced it with the bounded wait.
- The reader is still wired for exactly the post-freeze restart: `recoverPendingBlocks()` is gated on `hintsEnabled && platformState.hasLastFrozenTime()` (724-732, 764-786). After a normal freeze it finds nothing.
- In FILE/FILE_AND_GRPC the block's `.blk.gz` is left without a proof or `.mf` marker.

**Reachability (verifier correction).** This is a missing durable fallback, and a regression against the prior design; it is not expected on an ordinary upgrade:

- b2d9338469 keeps event creation and gossip alive during FREEZING so signatures can complete. With `tss.useDeterministicHintsSignatures=false` (default, `CN:…/config/data/TssConfig.java:46-47`) partial signatures are incorporated at pre-handle (`CN:…/app/hints/handlers/HintsPartialSignatureHandler.java:100-120`), and the signing threshold is 1/2 of weight (`signingThresholdDivisor=2`, TssConfig.java:56-57). The freeze block is normally proven well inside 60 s.
- With `useDeterministicHintsSignatures=true` (non-default), incorporation is handle-only (HintsPartialSignatureHandler.java:142-151) and the handle thread is the one blocked in the wait, so the freeze block cannot be signed in that mode.
- On mainnet defaults, loss needs block signing stalled for >60 s at the freeze: threshold unreachable, hinTS construction unusable, severe slowness. The most plausible case is an upgrade performed *to fix* a TSS/hinTS signing problem: every block still pending at that point is dropped on all nodes.
- `finishProofWithSignature` drops unprovable pending blocks and completes the future (BlockStreamManagerImpl.java:1494-1508), so the wait itself does not hang.
- Closed-but-unacked blocks can also consume the 60 s through the ack wait, but those are persisted at shutdown and are not lost.

**Failure scenario.** Signing is stalled at a freeze. Freeze block F and any earlier pending blocks are unproven after 60 s on every node; each logs one WARN and shuts down. After restart every node resumes at F+1. No node holds a proven F. Downstream (not verified in BN code by either verifier): each CN connects, the BN wants F, the CN does not have it and sends `EndStream(TOO_FAR_BEHIND)` (CN side confirmed at `BlockNodeStreamingConnection.java:426-428, 487-489, 1199-1205`); backfill finds no peer with F; the stream is halted at the upgrade boundary until operators intervene by hand. With `writerMode=GRPC` the unacked buffer then fills and back pressure stalls handle threads.

**Impact.** Conditional, but unrecoverable and potentially network-wide: a permanent hole at the upgrade boundary. BN-side cloud-storage recovery (hiero-block-node#4029) does not help, because the block is never completed anywhere. Related tracked issues, none of which names the removed freeze-time flush: hiero-consensus-node#26498, #25763, #25389, epic #24383; PR #28531 hardens buffer persistence.

**Recommendation**

1. When the freeze wait ends without all proofs, flush every `PendingBlock` (contents + `PendingProof`) to disk before returning the freeze state, so `recoverPendingBlocks` can close them with an indirect proof after restart.
2. Make buffer shutdown persist those blocks too, or fail loudly.
3. Alert on any freeze that ends on the timeout branch.
4. In BLOCKS mode consider extending the wait or refusing to complete the freeze: a longer freeze is recoverable, a missing block is not.

**Test.** Freeze-upgrade HAPI test with block signing delayed beyond `nowFrozenWriteTimeout` on all nodes (inject delay in the signer, or enable `useDeterministicHintsSignatures`). Assert that after restart every block up to and including the freeze block reaches the BN simulator with a valid proof and the BN range has no gap. Repeat with one BN down during the freeze.

---

## Medium severity

### 3. Send timeout cancels a frame-split write and then re-sends the block on the same stream

**Ids:** cn-streaming-connection-3, cn-transport-2, spec-conformance-8, x-performance-2, x-concurrency-2 · **Repo:** both · **Severity:** medium · **Status:** confirmed (library mechanics read on older versions; see caveat at top). See also findings 15 and 16, which share the root cause.

**What the code does**

- `sendRequest` (`CN:…/streaming/BlockNodePublisherConnection.java:559-574`) submits `call.sendRequest(...)` to a per-connection `Executors.newVirtualThreadPerTaskExecutor` (`CN:…/blocks/BlockStreamModule.java:79-83`) and waits `future.get(timeout)`. Timeout is `min(base + (bytes/1024+1)*microsPerKb, max)` (232-243) with defaults `operationTimeout.baseMillis=2000`, `microsPerKilobyte=250`, `maxMillis=30000`, `maxTimeoutsPerWindow=3`, `timeoutWindowDuration=60s` (`CN:…/config/data/BlockNodeConnectionConfig.java:84-88`): about 2.5 s for a 2 MiB request.
- On `TimeoutException` it calls `future.cancel(true)` without waiting for the task to stop and returns `handleSendTimeout(...)` (708-777), which returns TIMEOUT unless the window count has reached the maximum (then `TIMEOUT_CLOSE`).
- On TIMEOUT the worker calls `resetForBlockStart(true)` (`CN:…/streaming/BlockNodeStreamingConnection.java:1071-1077, 884-889, 1155-1168`): `itemIndex=0`, `requestCtr=1`, and the block is re-sent from its header on the **same** `GrpcCall`.
- The write is not atomic. `PbjGrpcCall.sendRequest` builds one length-prefixed buffer and calls `Http2ClientStream.writeData` with no synchronisation; Helidon splits by MAX_FRAME_SIZE and `Http2ConnectionWriter.splitAndWrite` takes the lock per frame; when the flow-control window is short it writes the part that fits and then blocks in `flowControl.blockTillUpdate()`, which throws `Http2Exception(FLOW_CONTROL)` on interrupt. Frames already written are not retracted and no RST_STREAM is sent.
- Outcomes of the interrupt:
  - Blocked in the flow-control wait, or between frames (the interrupt flag makes the next `lockInterruptibly` throw): a truncated gRPC message remains on the stream and the retry's bytes are appended to it.
  - Blocked in the socket write: the JDK closes the socket of an interrupted virtual thread; the connection is dead although TIMEOUT (retry permitted) was returned.
  - No DATA frame of the message written yet: the retry is safe. This is the only case the code's design assumes.
- BN side in the one safe case: `PublisherHandler` calls `blockIsEnding`/`resetState` only when `blockNumber != header.number()` (`BN:…/publisher/PublisherHandler.java:558-566`); for a repeated header the manager returns ACCEPT while the queue exists (`LiveStreamPublisherManager.java:1173-1177`), `handleAccept` creates a new deque and `registerQueueForBlock` overwrites the map entry (808-815; LiveStreamPublisherManager.java:306-319). Items of the first attempt may already be downstream (finding 16). The protocol has no item offset or attempt id (the CN's `blockAttemptNumber` exists only in its correlation id).

**Failure scenario.** A WAN stall or loss burst, or a BN that has parked its reader (flow control, verification/persistence back-pressure), holds a 2 MiB `block_items` write for more than ~2.5 s. The CN cancels mid-message and immediately writes header+items again on the same stream. The BN's length-prefixed deframer reads the tail of the retry as the remainder of the truncated message; decompression or parsing fails and the BN ends the stream. The CN records END_STREAM_RECEIVED or CONNECTION_ERROR and the BN gets a 15 s BASIC cool-down (`basicNodeCoolDownSeconds=15`, BlockNodeConnectionConfig.java:78).

**Impact.** The designed "3 timeouts per 60 s with in-place retry" is mostly illusory: a single send timeout is effectively fatal for the stream and surfaces as a BN-side parse error or a connection error rather than a timeout. With one or two BNs per CN a ~3 s hiccup becomes a 15 s outage or a forced switch plus catch-up. The system self-heals at the cost of a connection cycle. The duplicate-report variant "a cut inside one large opaque item parses at envelope level and reaches verification as a corrupt block attributed to this publisher" is speculative and was not shown. Not tracked; #28495/#28531 (close races) and #25054 are the same lifecycle class but do not change the timeout/retry write path.

**Recommendation**

1. One writer per connection: a dedicated writer thread (or a lock held for the whole gRPC message) fed by a bounded queue, with EndStream and half-close going through the same queue.
2. Treat a write that exceeds its deadline as fatal for the stream (RST_STREAM, reconnect); do not retry on it.
3. Measure stalls as "no bytes progressed for T", with T tolerant of ordinary WAN retransmission backoff, instead of a per-request future timeout.
4. On the BN, handle a repeated header for the block in progress explicitly, or reject it with EndOfStream (finding 16).

**Test.** Toxiproxy between CN and BN: 3-5 s of zero bandwidth CN->BN during a block larger than 64 KB. Assert the connection either resumes cleanly or is closed without a BN-side parse or decompress error, and that BN downstream never sees two headers for one block. Repeat with `grpcCompressionType=NONE`.

---

### 4. PublisherHandler shutdown path has several races and one-shot releases

**Ids:** bn-publisher-handler-7, x-concurrency-8 · **Repo:** BN · **Severity:** medium · **Status:** partially-confirmed (all four sub-claims confirmed in mechanism; one detail wrong, two of low practical reach)

**What the code does**

1. **Non-atomic guard.** `checkMidBlockAndShutdown` (`BN:…/publisher/PublisherHandler.java:390-413`) tests `if (!shutdownActive.get())` and sets it true only in the `finally` at :397, after `publisherManager.blockIsEnding(...)`. Entrants on different threads: `onNext`/`onComplete`/`clientEndStreamReceived` (208-219, 246); PBJ `rstStream()` calling `pipeline.onComplete()`; a failed ack write (332) reached from `handlers.values().parallelStream()` (`LiveStreamPublisherManager.java:629-632`); `endStreamWithCode` from `endAllHandlersAndClearTracking` (681-683, parallel stream) and `endStalledBlock` (877-888, on another handler's thread). Two entrants both run `shutdown()` (959-969): `replies.onComplete` and `closeConnection` twice (swallowed by `runQuietly`), `removeHandler` twice, and two `PUBLISHER_DISCONNECTED` status updates with the same count (`removeHandler`, 265-277, sends unconditionally). Correction: the unavailability timer is **not** re-armed, because scheduling is guarded by `handlerRemoved != null`.
2. **`isActive` not cleared on the delayed path.** `endStreamWithCode(immediate=true)` (368-381) sets the budget to `Long.MIN_VALUE` and schedules `shutdown` after 10 ms (`SHUTDOWN_DELAY_TIME`, :96) without clearing `isActive`. `shutdown()` then sets `messageBudget.set(1)` (963). A parked `onNext` (233-236) wakes, sees `isActive` true and processes one more request against a handler already removed from the manager: a header batch gets END_ERROR (`getActionForBlock`, LiveStreamPublisherManager.java:287-303) and a second `EndOfStream(ERROR)` write on a completed pipeline; a non-header batch is dropped (575-585). The next message parks forever: `refreshMessageBudgets` only iterates registered handlers (1415, 1445) and the loop at :233 has no exit on shutdown. PBJ's `data()` loops `pipeline.onNext` over every gRPC message in a DATA frame, so two or more messages after the EndOfStream leave a virtual thread waking every `flowControlRefreshIntervalNanos` (10 ms default, `PublisherConfig.java:55`), or busy-spinning if its interrupt flag is set (`parkNanos` returns immediately). The check at :233 and `decrementAndGet` at :241 are not atomic, so a concurrent `set(Long.MIN_VALUE)` can wrap the budget to `Long.MAX_VALUE`.
3. **Cross-thread `resetState`.** `resetState()` (950-955) nulls `currentBlockQueue` on whichever thread entered `checkMidBlockAndShutdown` (410). The owner in `handleAccept` does `currentBlockQueue.set` (813), `registerQueueForBlock` (814), `currentBlockQueue.get().offer` (826). A foreign reset in between gives an NPE, caught at :251, then `endStreamWithCode(ERROR, true)`. The more consequential interleaving: if the foreign `isCurrentlyMidBlock` check (393) runs before :813, `blockIsEnding` is skipped, yet :814 still registers the queue and the `activeStreamHandlerByBlock` entry for a handler that is removed 10 ms later. That block is recovered only by stall detection after `MaxFutureBlocksBeforeStalled` (default 3) later blocks.
4. **Rejected schedule during stop.** `scheduleAfterDelay` (LiveStreamPublisherManager.java:440-442) is a bare `scheduledExecutor.schedule`; after `shutdownNow()` it throws `RejectedExecutionException` inside the `finally` at :404, skipping `resetState` and leaving the budget at MIN_VALUE. Reachable only for a stream racing manager `shutdown()` during process stop; hygiene.

**Failure scenario.** Stall detection on handler B's thread ends handler A with TIMEOUT while A's client resets the stream and A's own thread is offering a batch. A is shut down twice, two DISCONNECTED updates are published, A's thread throws an NPE and tries to write `EndOfStream(ERROR)` (really written if within the 10 ms before `shutdown`; it then counts toward the CN's EndOfStream rate limit). With a client that coalesces several gRPC messages into one DATA frame, one virtual thread is left polling for the life of the process.

**Impact.** No block loss or corruption. Noise, leaked threads, an orphaned in-flight block recovered late via stall/resend, and an extra EndOfStream, all on the paths taken during incidents. Not tracked (umbrellas #3995, #3996/#3998, #1478).

**Recommendation.** Make shutdown a single CAS-guarded transition (OPEN -> CLOSING -> CLOSED) and route every external end request through it. Mark the handler inactive before scheduling the delayed close; have `onNext` return immediately when CLOSING/CLOSED instead of using the budget as a gate. Confine `resetState` to the owning thread (foreign threads set a flag). Make the park loop exit on shutdown or interrupt.

**Test.** jcstress/Lincheck-style or loop test firing `endStreamWithCode(TIMEOUT)` from a second thread, `onComplete` from a third and `onNext(block items)` from the owner. Assert exactly one `removeHandler`, one `onComplete`, no thread left in `onNext`, and no queue registered for a removed handler.

---

### 5. Buffer-saturation switching ignores its own "recovering" guard and ping-pongs between block nodes

**Id:** cn-connection-manager-4 · **Repo:** CN · **Severity:** medium · **Status:** confirmed

**What the code does**

- `isBufferUnhealthy()` (`CN:…/streaming/BlockNodeConnectionManager.java:788-827`) reads `blockBufferService.latestBufferSaturationInfo()`, does `bufferSaturationRef.getAndSet(latest)` on every call, and returns true if the unacked-blocks (or bytes) facet is at action stage and `latest.percentage() >= previous.percentage()`. The comment at 803-808 states the intent: do not act when saturation is going down.
- `latestBufferSaturationInfo()` (`CN:…/streaming/BlockBufferService.java:188-195`) returns the object held in `lastPruningResultRef`, replaced only in `checkBuffer()` (1192), which runs on `blockStream.buffer.workerInterval` = 1 s. The monitor loop ticks every `connectionMonitorCheckIntervalMillis` = 200 ms (:518).
- So about four of five ticks compare a sample with itself; equal percentages satisfy `>=` and the method returns true while saturation is falling. The unconditional `getAndSet` also runs during the global cool-down, so when it expires the previous sample is almost always the same object. The guard is effectively dead whenever saturation is at or above `actionStageThreshold` (50.0).
- Consequence: :575-578 sets `MASK_BUFFER_ACTION_STAGE` / `CloseReason.BUFFER_SATURATION`; :620-622 calls `selectNewStreamingBlockNode(force=false, …)`. The only damper is the global cool-down (1534-1543; `globalCoolDownSeconds=10`, set at 1244-1245 on each successful switch). The node left gets a BASIC cool-down of `basicNodeCoolDownSeconds=15` (`CloseReason.java:22`; `BlockNode.java:622-629`). `blockStream.buffer.actionGracePeriod` (20 s, `BlockBufferConfig.java:54-56`) is not referenced anywhere in the streaming package. The TODO at 608-616 acknowledges naive "refresh everything" churn but not the self-comparison.

**Failure scenario.** All BNs a CN uses slow their acks for a few minutes (verification or storage latency), or the CN has a backlog after an outage. Unacked saturation reaches 50 % of `maxBlocks=150` (75 blocks) or of `maxBytes=15g`. The CN leaves its current BN, cools it for 15 s, connects to the alternative, is still >=50 % ten seconds later, and switches again: about every 10 s with three or more BNs, every 15 s with exactly two. A freshly connected, strictly draining stream is displaced ~10 s after connect. If many CNs are saturated at once they all rotate.

**Impact.** Repeated teardown of streams that were making progress, precisely when the BNs are slow. Limits: a switch needs another eligible candidate; the old connection is closed at a block boundary after the new one is established; in-progress-only saturation is excluded. The claim that rotation slows backlog clearance through BN-side reconciliation of overlapping publishers is plausible but not verified in BN code. Not specifically tracked; CN#28495 lists "healthy stream displaced" (body not read). CN#28398 (`minAcksRequiredPerBlock` default 3) would widen exposure.

**Recommendation.** Compare against the previous *distinct* sample (key on the saturation timestamp) and require a sustained non-decreasing trend over several buffer intervals. After a saturation-driven switch, wait at least `actionGracePeriod` before another, and do not switch again if the last switch did not improve the drain rate. Prefer adding an observer or second stream over tearing down a stream that is making progress.

**Test.** Two BNs behind a proxy that delays acks by 20 s on both, then removes the delay. Assert no switch while the unacked count is decreasing; count switches during the slow period (expected today: one per 10-15 s).

---

### 6 and 7. Buffer snapshot is neither rotated when empty nor bound to the state it came from

**Ids:** cn-block-buffer-6 (stale snapshot reloaded as live unacked blocks), gap-cn-iss-fatal-path-2 (snapshot block overrides the freshly produced block) · **Repo:** CN · **Severity:** medium (gap-cn-iss-fatal-path-2 reported high, lowered) · **Status:** both partially-confirmed

**What the code does (common)**

- Persistence is on by default: `blockStream.buffer.isBufferPersistenceEnabled=true`, `bufferDirectory=/opt/hgcapp/blockStreams/buffer`, `maxBlocks=150`, `ackedBlocksToRetain=10`, `minAcksRequiredPerBlock=1` (`CN:…/config/data/BlockBufferConfig.java:52-63`).
- `persistBufferImpl` (`CN:…/streaming/BlockBufferService.java:857-886`) writes every closed block above `highestAckedBlockNumber`. Callers: every state write to disk (`CN:…/app/state/listeners/WriteStateToDiskListener.java:61`) and `shutdown()` (222-252; reached from FREEZE_COMPLETE, CATASTROPHIC_FAILURE at `Hedera.java:796-799`, `Hedera.shutdown`, and component rebuild). So a snapshot exists after a hard crash too.
- If nothing is closed-and-unacked it logs "No unacked blocks in the buffer to persist" and returns (874-877) without writing an empty snapshot or deleting the previous directory. `cleanupOldFiles` runs only at the end of a successful `Writer.write()` (`CN:…/streaming/BlockBufferIO.java:206-224, 302-332`).
- On start the reader picks the newest millis-named directory (`BlockBufferIO.java:87-128`) with no age, manifest, round or version check, and never invalidates it after load. `loadBufferFromDisk` (751-810) does `putIfAbsent(blockNumber, block)`, restores every block as closed, and raises `lastProducedBlockNumber`/`lastBlockClosed`. `start()` (201-216) takes no input from the starting state.
- The ack-watermark restore at 788-790 is near-dead code: `BlockBufferIO.java:265` writes `isAcknowledged = blockNumber <= latestAcknowledgedBlockNumber`, and only blocks above the watermark are selected, so the flag is false except in a narrow race between the filter and the write. `highestAckedBlockNumber` therefore stays at its initial value after load. (One verifier described the watermark as "restored unchecked"; the other showed the flag is practically always false. The latter is the accurate reading.)

**6. Stale snapshot (cn-block-buffer-6)**

- *Mechanism.* Because of the early return, the directory on disk reflects the last save at which something was unacked. Even a freshly rotated snapshot is stale at restart: it is taken only at state saves and its blocks are normally acked seconds later, yet they are reloaded as unacked. Rotating on empty narrows the window to one save interval; it does not close it.
- *Correction on staleness.* "A week of saves all find nothing" is unlikely: with 2 s blocks, any save has a meaningful chance of catching a closed-but-unacked tip block, which rewrites and rotates the directory. Realistic staleness is one to several save intervals, though the code does not bound it.
- *Effects traced after reload of stale blocks S..S+k far below the live head:*
  - `isBlockNodeWithinRange` (`BlockNodeConnectionManager.java:1371-1407`) only rejects `wantedBlock < earliestAvailableBlock`. A BN wanting a block in the hole between the stale range and the live head is judged in range and is not cooled down as out of range.
  - The connection then finds `block == null` with the wanted block not below earliest, so no TOO_FAR_BEHIND is sent and it idles on "not available" (`BlockNodeStreamingConnection.java:1197-1216`). `ResendBlock`/`BehindPublisher` for a block in the hole closes with INTERNAL_ERROR/ERROR rather than TOO_FAR_BEHIND (426-431, 487-492).
  - Before the first live block opens, a connection with no starting block defaults to the stale `lastProduced` and can stream an ancient block (1175-1183).
  - Stale blocks count toward unacked saturation (BlockBufferService.java:1004-1018). Worst case: a snapshot taken during a BN outage holds up to 150 blocks, putting saturation near 100 % at startup; this matters where back pressure is enabled and no BN acks promptly (compounds #27620 / BN#3772).
- *Self-healing.* The first ack from a BN at the live head raises the watermark above all stale blocks and they are pruned on the next 1 s tick (614-643, 931-957). Lasting effects need a BN whose wanted block falls in the hole.

**7. Snapshot overrides live production (gap-cn-iss-fatal-path-2)**

- *Mechanism.* `openBlock(n)` returns early with a DEBUG log when a closed block n already exists (357-361); `addItem` (393-396) and `closeBlock` (422-425) silently no-op for a closed block; `GrpcBlockItemWriter` (75-117) delegates with no check of its own. The restored block n is what connections stream; the freshly produced block n is discarded on the gRPC leg.
- *Reachability.* Same-fork restarts (crash, PCES replay, freeze/upgrade, reconnect) are benign: replay regenerates identical blocks and the early return is the intended idempotency path. A single divergent node cannot trigger it, since it cannot obtain a valid network proof and only proven blocks are persisted. Harm requires a deliberate network-wide rollback or reset onto a history that reuses block numbers, with the buffer directory left in place.
- *Failure scenario.* All CNs stop with blocks 998 and 999 closed, proven, unacked; each writes them to its snapshot. Operators restart from the state at block 900 with changed content after 900. Each CN reloads 998/999 as closed; the new 998/999 are dropped on the gRPC leg and the old-fork ones are streamed. The snapshot blocks carry proofs valid under the same ledger id; a BN that does not already hold them would likely accept them, since no comparison of the footer's `previousBlockRootHash` against the stored previous block was found in BN verification (`BN:…/verification/hasher/BlockHasher.java:421-446`; based on a grep, not a full trace). In FILE_AND_GRPC the file leg carries the new block, so the node's two outputs disagree.
- *Scope.* The snapshot's blocks only: normally one or two, at most 150. Such a rollback already requires manual BN reconciliation, so this is a DR-procedure trap and a missing defensive check.

**Recommendation (both)**

1. When there is nothing to persist, still rotate: delete old snapshot directories or write an empty manifest.
2. Bind the snapshot to its chain: record the state round / last block number and previous-block hash in a manifest; on load discard any block not above the starting state's last block or not linking to it.
3. In `openBlock`, do not silently keep an existing closed block when the producer is about to write different content: compare header (timestamp / previous hash) or let live production win, and log at WARN.
4. Until fixed: wipe `blockStream.buffer.bufferDirectory` in any rollback/reset runbook (no doc mandating this was found), or disable persistence for that restart.

Tracking: neither is tracked. Unmerged CN PR #28531 "hardens buffer persistence/restore" and should be diffed against both; #25389 and DR epic #25013 are adjacent. No test in `BlockBufferServiceTest` covers stale-snapshot rotation.

**Tests**

- Persist with unacked blocks, ack them, persist again, restart far ahead: assert the buffer is empty after load.
- Persist a snapshot with closed blocks 10-12, start with a state whose last block is 5, produce new 6-12 with different content: assert which bytes the worker sends for 10-12 and what `getHighestAckedBlockNumber` reports after load.

---

### 8. Resend-stall rule baselines on the ack watermark, so a progressing resender gets no grace

**Id:** bn-publisher-manager-4 · **Repo:** BN · **Severity:** medium (reported high; lowered by both verifiers) · **Status:** partially-confirmed: arithmetic confirmed; it is a race, and a permanent livelock is not established

**Update after the audit (2026-11-28).** Reproduced at 232ca055 by the unit test `PublishProtocolRegressionTest.ResendAllowanceTests.resendHolderMustNotBeEvictedByFirstLaterCompletion` (this is Quint result M3 in section 11). A fix that takes the stall reference from the live tip when the resend header is accepted is proposed in https://github.com/subfallen/hiero-block-node/pull/1 (not merged). The text below describes the baseline.

**What the code does**

- When a handler claims a resend, `getActionForHeader` stores `activeResendBlocks.put(N, lastPersistedBlockNumber.get())` (`BN:…/publisher/LiveStreamPublisherManager.java:1100-1108`; introduced by 47b30d40, #3544). The stored value is the ack watermark, which is at most N-1 (`correctForResendAndStreaming`, 714-727, clamps below every in-flight/resend block; `scheduleResend`, 1008, drops persisted blocks).
- `checkForStalledHandlers` (855-862) reclaims the slot when `isResendingLive(N) && activeResendBlocks.containsKey(N) && completedBlockNumber > activeResendBlocks.get(N) + maxBlocksBeforeStalled`, then `endStalledBlock` sends `EndOfStream(TIMEOUT)`, drops the partial queue and reschedules N. `MaxFutureBlocksBeforeStalled` default 3 (`@Min(3) @Max(50)`, `PublisherConfig.java:51`). `RESEND_STALL_LOG_MESSAGE` (83-84) says "the live tip advanced past the configured limit while streaming", i.e. the intent is tip-relative.
- A stall-triggered resend is only scheduled once the completed block exceeds N+3 (848-854), so the tip is already >= N+4 at claim time while the reclaim threshold is `completed > N+2`. A first-time streamer gets 3 blocks of grace; a resender gets none.
- The check runs on every `endOfBlock` (342) by an ACCEPT-winning handler **and** on every successful `handlePersisted` (592), so a persisted notification for any block > N+2, including from backfill, also ends the resender.
- Guards that do hold: if the resender completes N first, `endOfBlock(N)` removes it from `activeResendBlocks` and `activeStreamHandlerByBlock` (337-339) before the check. Handlers that got SKIP do not call `manager.endOfBlock`.
- Separately, `containsKey` followed by an unboxing `get` at 856-857 on a `ConcurrentSkipListMap<Long, Long>` can NPE if `endOfBlock` (337), `blockIsEnding` (359) or `discardIfInconsistent` (1047) removes the entry in between. The window is nanoseconds wide; if hit in `handlePersisted` it aborts ack processing for that notification.

**Failure scenario.** Three or more publishers on one BN (or two with one replaying buffered blocks in catch-up). Publisher A stalls on N. At `endOfBlock(N+4)` A is timed out and B is told `ResendBlock(N)`. B claims N (baseline N-1) and starts resending. C completes N+5 before B's full resend and BlockEnd(N) arrive, because N is large, B's link is slow, or C is replaying faster than real time. B is ended with TIMEOUT, C is told to resend N, and the cycle can repeat. Meanwhile acks are clamped below N, CN buffers grow and CNs accumulate EndOfStream counts toward their limit.

**Why not high.** At steady-state tip the next completion is about one block period (2 s, `CN:…/config/data/BlockStreamConfig.java:53`) after N+4, and the CN rewinds immediately on ResendBlock and replays an already-buffered block (`BlockNodeStreamingConnection.java:410-417`), so a healthy resend of a normal-size block usually wins. It loses under exactly the conditions where resends happen: large blocks, constrained WAN, catch-up bursts. It is self-limiting: each reclaim immediately hands RESEND(N) to the handler that just completed (345-347); backfill can persist N (`handlePersisted` removes it from `blocksToResend`, 605); `pruneStaleResendEntries` (1062-1086) drops the entry after `staleResendPruneBuffer` = 100 blocks (PublisherConfig.java:52). The reported claim that verification ordering holds back N+1 onward was not verified.

**Recommendation.** Baseline on the tip at claim time (for example `nextUnstreamedBlockNumber - 1`), or better a wall-clock/progress deadline; do not end a publisher that is making byte-level progress. Read `activeResendBlocks.get` once into a null-checked local. Note that raising `MaxFutureBlocksBeforeStalled` is not currently available to operators: per BN#4066 its env override name is silently ignored.

**Test.** Three simulated publishers, 2 s blocks. Freeze A mid-block. Throttle the publisher that receives ResendBlock so the resend takes longer than one block period (or make the third replay at 10x). Assert N is acknowledged within a bounded time and `publisher_stall_timeouts_sent` does not keep climbing. Existing tests (`LiveStreamPublisherManagerTest` ~3831-3923) cover only a silent resender.

---

### 9. Re-persisting an already stored block truncates and rewrites the live file under concurrent readers

**Id:** bn-messaging-verify-persist-ack-10 · **Repo:** BN · **Severity:** medium · **Status:** confirmed (by reading; not reproduced). Finding 27 is the same defect in the historic tier.

**What the code does**

- `handleVerification` (`BN:…/recent/BlockFileRecentPlugin.java:314-324`) calls `writeBlockToLivePath` for every `notification.success()`. No `availableBlocks.contains()` or file-exists check; the only guards (384-415) are non-empty block, header present and header number equal to the notification number.
- `writeBlockOrFail` (434-437) opens `Files.newOutputStream(verifiedBlockPath)` with default options (CREATE, TRUNCATE_EXISTING, WRITE) on the final path. No temp file, no atomic move, no fsync.
- Readers share the inode: `BlockFileBlockAccessor` (`BN:…/recent/BlockFileBlockAccessor.java:60-64`) hard-links the file and reads lazily on each `blockBytes()` call. For `ZSTD_PROTOBUF` with ZSTD storage it returns `in.readAllBytes()` raw, so a short read is handed on as truncated bytes with no error; other formats fail in zstd/parse and return null.
- Duplicate successes are reachable: `SessionKey(blockNumber, uniqueId)` allows several sessions per block (`BN:…/verification/session/BlockVerificationSession.java:76-82`); `SessionResultHandler.handleResult` (264-292) sends every success (the `lastVerifiedBlock` comparison only gates the counter CAS); `VerificationServicePlugin.handleBackfilled` (283-300) does not check whether the block is stored. Producers that choose blocks from an earlier gap snapshot: `BackfillRunner.java:331` and `cloud-storage-download/…/BucketPoller.java:331` (which has an explicit `PERSISTED_BY_OTHER` outcome).
- After a failure mid-rewrite, `writeBlockOrFail` returns false but does not remove the block from `availableBlocks`; on restart `availableBlocks` is rebuilt from a filename walk with no content validation (181-194).
- Side effect: `totalBytesStored.addAndGet(Files.size(...))` at :441 double-counts re-persisted blocks.

**Failure scenario.** Block N was stored and acked from the live stream. A backfill or cloud-download copy of N, requested during a gap-scan race, verifies a moment later. files-recent truncates and rewrites N's file. A subscriber or peer BN reading N at that moment gets a short stream. If the BN crashes or the disk fills during the rewrite, a block that was durable and acknowledged is destroyed, is still listed as stored after restart, and is therefore not repaired by backfill.

**Impact.** The rewrite carries a verified copy of the same block, so the steady-state result is valid; the reader exposure is a millisecond window per duplicate; permanent loss needs a crash or I/O failure inside it. Blast radius is one BN's recent tier; no effect on the CN publish path or acks. `handleVerification` is single-threaded, so two writers never overlap. Upstream cause (backfill persisting blocks the live stream also delivers) is tracked in BN#3946 and #3945; the truncate/rewrite is not.

**Recommendation.** Skip the write when the block is already in `availableBlocks` (optionally compare root hashes and alarm on mismatch). In all cases write to a temp file, fsync, and atomically rename, so readers holding the old inode are unaffected and first writes gain crash durability too.

**Test.** Publish block N live while repeatedly injecting `BackfilledBlockNotification(N)` and reading N in a loop through the block-access API; assert every read parses and hashes correctly.

---

### 10. Backfill peer selection ignores verification outcome

**Id:** bn-backfill-recovery-5 · **Repo:** BN · **Severity:** medium · **Status:** confirmed

**What the code does**

- A failed BACKFILL verification is never attributed to a peer. `BackfillPlugin.handleVerification` (`BN:…/backfill/BackfillPlugin.java:671-684`) logs at DEBUG, increments `backfillFetchErrors` and decrements `pendingBackfillBlocks`; its comment says the block will be backfilled again on the next gap detection run. `BackfillPersistenceAwaiter.handleVerification` (181-193) only releases the latch. `BackfilledBlockNotification` carries (blockNumber, block) only.
- Peer health is transport-only. `recordFetchOutcome` (`BN:…/backfill/BackfillFetcher.java:386-401`): a full chunk calls `recordBlocksReceived(..., true)` (:394), which sets `failures=0` and `nextAllowedMillis=0` (463-473). `markFailure` (423) is called only from status/range errors (157, 247, 257) and an empty non-interrupted fetch (399).
- The runner gives up on the gap without trying another peer: on `!persisted` it logs "stopping this gap scan, remaining range will be re-detected" and breaks. The retry loop re-waits; it never re-fetches.
- Selection is priority-first: `chooseBestCandidate` (`BN:…/backfill/PriorityHealthBasedStrategy.java:102-146`) filters to the minimum priority number, drops peers in backoff, and only then uses health among equals. A lower-priority peer is reached only when the best one is in backoff or lacks the range, neither of which follows a successful transport fetch.
- Health is wiped whenever the scheduler queue drains (`BN:…/backfill/BackfillTaskScheduler.java:128-132`; `BackfillFetcher.java:492-497`).
- Defaults (`BackfillConfiguration.java`): `scanInterval=60000`, `maxRetries=3`, `initialRetryDelay=5000`, `fetchBatchSize=10`, `perBlockProcessingTimeout=1000`, `healthPenaltyPerFailure=1000.0`, `maxBackoffMs=300000`, `greedy=true`.

**Failure scenario.** The priority-1 peer holds a corrupted block N+1 (or deliberately serves a bad one); a priority-2 peer holds a good copy. Every scan fetches N+1..N+10 from priority 1, N+1 fails with BAD_BLOCK_PROOF, about 15-35 s is spent waiting (three rounds with 5 s and 10 s parks plus per-block timeouts), the gap is abandoned, repeat. Blocks ahead of the bad one persist, so later scans start exactly at the bad block. The live tail never advances although a valid copy is one peer away.

**Impact.** One BN pinned behind indefinitely by a single bad block at its preferred peer. Mitigations: with equal-priority peers the loop is only probabilistic (ties are broken randomly after each health reset); sources are an operator-configured list and peers verify before persisting, so the trigger needs on-disk corruption, a divergent verifier or a malicious configured peer; the live publish path or cloud-storage recovery (BN#4029) may supply the block independently. Observability is a metric and DEBUG/INFO logs with no peer named. Not tracked (BN#4080 / PR #4152 covers the bucket path; BN#1840 covers publishers).

**Recommendation.** Carry the source peer with each dispatched block and on a failed BACKFILL verification penalise that peer for that range, then retry the range from a different peer before giving up. Keep per-peer, per-range denial state across queue drains. Treat BAD_BLOCK_PROOF from a peer as a strong, long-lived penalty and surface it as an alert naming the peer.

**Test.** Three-BN test where the highest-priority peer serves block K with one byte flipped in a transaction result. Assert the block is obtained from the second peer within one retry; today the gap never closes.

---

### 11. Live-tail high-water mark stays latched when a gap run ends with an exception

**Id:** bn-backfill-recovery-7 · **Repo:** BN · **Severity:** medium · **Status:** confirmed

**What the code does**

- `scheduleGap` raises `liveTailHighWaterMark` to the gap end at queue time (`BN:…/backfill/BackfillPlugin.java:565-566`). It is lowered in exactly three places: :591 (submit rejected), :654 (`handlePersisted` failure when the re-queue is rejected), :729 (normal return of `GapProcessor.accept`).
- `GapProcessor.accept` (720-742) catches only `InterruptedException` and `ParseException`, has no `finally`, and neither catch lowers the mark. A `RuntimeException` from `runner.run` skips :729.
- `BackfillTaskScheduler.drain` (`BN:…/backfill/BackfillTaskScheduler.java:118-137`) is try/finally with no catch and is started via `executor.submit(this::drain)` (:115), so the exception is captured in a discarded `Future`. The `UncaughtExceptionHandler` installed at BackfillPlugin.java:228-229 is never invoked; nothing is logged. The worker thread survives.
- Unguarded sites reachable from `runner.run`: `getNodeClient(node)` in `getAvailabilityForRange` (`BackfillFetcher.java:245`, outside the try at 252-259) and in `fetchBlocksFromNode` (:313); the `BlockNodeClient` constructor (`BN:block-node/base/src/main/java/org/hiero/block/node/base/client/BlockNodeClient.java:165-207`) builds TLS and WebClient before `initializeClient()`, whose catch covers three exception types only; `closeQuietly` (BackfillFetcher.java:447-453) catches `IOException` only; `sendBackfilledBlockNotification` (`BackfillRunner.java:331`); `extractBlockNumber` (430-434) on peer-supplied data.
- Verifier refinement: the latch is wider than reported. The two exceptions `accept` *does* catch also leave the mark at the gap end. A `ParseException` from `extractBlockNumber` on a malformed header in a peer-supplied block (BackfillRunner.java:124) is thrown before anything is sent for persistence, is logged only at INFO, and is a more realistic trigger than a Helidon construction failure.
- Why it re-latches: a later gap [N+1, Y] is trimmed to [X+1, Y] (575-579). With `verification.allSourcesRequireOrdering=true` (default, `BN:…/verification/VerificationConfig.java:41`), `OrderingRules.waitsForOrder` parks any block above lastVerified+1, so X+1.. never persist; `backfillGap` returns `gap.start-1 = X` and :729 sets the mark to `min(Y, X) = X`. The gap stays LIVE_TAIL because the boundary is the last stored block (407-410), so the historical path (which bypasses the mark) never picks it up. `handleNewestBlockKnownToNetwork` (686-706) goes through `scheduleGap` too.
- The scan thread is already guarded against this (`runGapScan`, 268-274); the worker is not.

**Failure scenario.** During a live-tail gap [N+1, X] a peer returns a block with an unparsable header, or a client construction/close throws an unchecked exception. The mark stays at X. Blocks N+1..X are never requested again by backfill on this BN until restart.

**Impact.** A stuck backfill live-tail path on one BN under default config, with at most an INFO line as evidence. The missing blocks can still arrive from a publisher that holds them or from cloud-storage recovery, so it is not guaranteed permanent loss. With `allSourcesRequireOrdering=false` the range would become a HISTORICAL gap and be refetched. Not tracked (adjacent: hiero-block-node#3839, #4114).

**Recommendation.** In `GapProcessor.accept` use try/finally so that any non-completing LIVE_TAIL run, including the two caught exceptions, lowers the mark to `gap.start-1` or the last confirmed block; catch `RuntimeException` and log at WARNING. Add a logging catch in `BackfillTaskScheduler.drain`. Consider deriving dedup state from queue contents plus the running gap instead of a separate watermark.

**Test.** A `BackfillFetcher` whose `getAvailabilityForRange` throws `IllegalStateException` once (and a variant returning a block with a bad header); assert the following scan re-submits the full original live-tail range.

---

### 12. An unrecognised proof type is classified MISSING_MANDATORY_ITEM and causes an uncapped resend loop

**Id:** x-lifecycle-upgrade-9 · **Repo:** BN · **Severity:** medium · **Status:** partially-confirmed (mechanism confirmed; loop shape and reach corrected). Latent: no current CN proof variant triggers it.

**What the code does**

- `createVerifiers` (`BN:…/verification/verifier/BlockVerifier.java:96-134`) builds verifiers for `signedBlockProof`, `signedRecordFileProof` and `blockStateProof`; the else branch (129-133) logs WARNING and continues (metric is a `todo(3121)`). With an empty verifier list `apply()` throws `MISSING_MANDATORY_ITEM` (60-69).
- An unknown proof variant reaches that branch: `BlockHasher.java:313` parses with `ParseHelper.standardParse` (strict=false, unknownFields=true), so a new oneof variant parses with the oneof unset, and the `blockProofs.isEmpty()` guard (BlockHasher.java:416) does not catch it.
- `UNRECOGNIZED_PROOF_TYPE` is dead code: it appears only in enum declarations and the policy switch (`LiveStreamPublisherManager.java:513, 549`); nothing throws it. By contrast, item-level forward compatibility (`BlockHasher.processFutureItem`) does return `UNSUPPORTED_ITEM_TYPE`, which maps to END_ALL.
- Policy for `MISSING_MANDATORY_ITEM` is `shouldResend=true`, NO_STREAM_ACTION (`BN:…/publisher/LiveStreamPublisherManager.java:544-546`; javadoc 503-511: "a retry may succeed"). `scheduleResend` (1003-1011) and `nextBlockToResend` keep no per-block attempt counter (penalising repeats is `todo(3436)`). On the CN, `handleResendBlock` (`BlockNodeStreamingConnection.java:410-433`) rewinds whenever the block is still buffered, with no counter or rate limit.
- Second consequence: with one recognised and one unrecognised proof the verifier list is non-empty, so only the recognised proof is checked (69-79) and the block passes. Arguably acceptable.

**Failure scenario (corrected).** A future CN release adds a `BlockProof` oneof variant while some BNs lag the upgrade. On an un-upgraded BN the first such block N fails; the BN sends `ResendBlock(N)`; the CN rewinds to N and re-streams N, N+1, …; N fails again. The loop pins **one block**, with acks on that BN clamped below N. It lasts while the CN still buffers N: once an upgraded BN acks N and the CN prunes it, the next `ResendBlock(N)` makes the CN close the connection (TOO_FAR_BEHIND or ERROR, 426-431). CN buffer saturation therefore needs every BN that CN streams to to be un-upgraded.

**Impact.** Bandwidth and CPU burned on both sides re-streaming full blocks, no acks from the lagging BN, and no EndOfStream telling the CN to go elsewhere. Not tracked (adjacent: hiero-block-node#1478, #3436).

**Recommendation.** Throw `UNRECOGNIZED_PROOF_TYPE` when a block has proofs but none is recognised, so the existing END_ALL policy applies, or better a dedicated incompatibility signal. Cap resends per block number and escalate to ending the stream after N failures of the same block for the same reason.

**Test.** Simulator publishes blocks whose proof uses an unknown oneof field number. Assert the BN ends the stream with a specific code within a bounded number of attempts and does not issue unbounded ResendBlock.

---

### 13. Freeze handling does not cover the last wrapped record block (WRB)

**Id:** gap-cn-wrb-precutover-stream-6 · **Repo:** CN · **Severity:** medium (reported high; lowered by both verifiers) · **Status:** partially-confirmed. Applies only with `blockStream.streamWrappedRecordBlocks=true` (default false, `BlockStreamConfig.java:94-95`; set true in the cutover rehearsal) in BOTH mode with a gRPC writer.

**What the code does**

1. **Ack wait in the wrong number space.** `awaitFreezeRoundBlockProofsAndAcks` takes `freezeBlockNumber = blockStreamManager().blockNo()` (`CN:…/app/Hedera.java:1810-1818`), the preview-stream number (`BlockStreamManagerImpl.java:723, 1408`). With WRB streaming the preview stream is not forwarded to gRPC (`FileAndGrpcBlockItemWriter.java:45-48`); the buffer is fed only by the "wrb" `GrpcBlockItemWriter` (`BlockStreamModule.java:124-130`) under the record block number (`CN:…/app/records/impl/BlockRecordManagerImpl.java:882-886`). `acknowledgedThroughFuture` (`BlockBufferService.java:470-473`) completes as soon as `highestAcked >= blockNumber`. Where the preview number is lower than the record number the wait (Hedera.java:1876-1895) is vacuous; where higher it burns the full 60 s. No code aligns the two before cutover (`V0740BlockStreamSchema.java:197-199` overwrites the number only at cutover). Networks started from genesis in BOTH mode have matching numbers, which hides this in tests. That mainnet's preview number is lower than its record number is inferred from deployment history, not from code.
2. **Unproven freeze WRB is unrecoverable.** In BOTH mode the record file is closed in the freeze round (Hedera.java:1774-1778), opening WRB N whose proof needs an RSA signature list gossiped as `HintsPartialSignature` transactions (BlockRecordManagerImpl.java:880-888, 906-935). The handle thread waits on `noOpenWrbWritersFuture` for at most `nowFrozenWriteTimeout` (60 s), then proceeds. At FREEZE_COMPLETE `closeRecordStreams()` runs `BlockRecordManagerImpl.close()` (429-438), which calls `flushPendingBlock(PendingProof.DEFAULT)`; `GrpcBlockItemWriter` (111-145) writes `N.pnd.gz` and `N.pnd.json` into `block-<acct>`. The open N is excluded from the buffer snapshot (`BlockBufferService.java:869-872`). No WRB code reads these files back; the only `.pnd.json` reader is `loadContiguousPendingBlocks`, keyed on the preview number. `V0740BlockStreamSchema.java:163-200` moves every `.pnd.*` file to `<blockDir>-preview-archive` at cutover.
3. **Stray files.** `loadContiguousPendingBlocks` sorts descending and breaks at the first non-contiguous number (`FileBlockItemWriter.java:254-262`); a WRB `.pnd.json` with a much higher record number sorts first and stops recovery of preview pending blocks. Affects only the non-authoritative preview stream.

**Failure scenario.** Cutover upgrade freeze. Record block N closes at the freeze round. The RSA signature list for N does not complete within 60 s on any node that would close it. Those nodes shut down with N open; N is not in the snapshot and its `.pnd` files are archived at cutover. After the upgrade buffers start at native N+1. BNs are missing the last WRB before the boundary and N must be wrapped offline. BN reaction to the missing N was not verified.

**Why not high.**

- Defect 1 alone loses nothing: the ack wait is chained after `noOpenWrbWritersFuture`, so N is closed first; a closed, unacked N is persisted at shutdown and reloaded at start (`isBufferPersistenceEnabled` default true). It becomes a loss only if the buffer directory is not durable and no other CN delivered N.
- Defect 2 needs signature collection to time out on every CN feeding a BN. Under defaults RSA partial signatures are incorporated in pre-handle (`HintsPartialSignatureHandler.java:101-104`) and gossip continues in FREEZING, so this takes seconds. It becomes **deterministic on every node at every freeze** if `tss.useDeterministicHintsSignatures=true` (default false), because signatures are then only counted at handle, which never runs after the freeze round.

Not tracked (closest: CN#26498 native freeze-boundary hole, #25389, #28531, epics #24383 and #23185).

**Recommendation.** For the WRB path wait on the record block number (`BlockRecordManager.lastBlockNo()`). Persist open WRBs with enough context (hashes, footer inputs) to finish them after restart from signatures in replayed events, or complete the freeze WRB with this node's own signature as a fallback proof. Keep WRB pending files out of the preview pending directory.

**Test.** Upgrade test on a network whose preview and record numbers differ (start in RECORDS, switch to BOTH later). Delay RSA signature gossip by 90 s at the freeze. After the cutover upgrade assert the BN holds WRB N and native N+1 linked.

---

## Low severity

### 14 and 15. CN connection close path: nested close throws; several unsynchronised writers on one gRPC call

**Ids:** cn-transport-13, x-concurrency-9 (close guard), x-concurrency-3 (unsynchronised writers) · **Repo:** CN · **Severity:** low · **Status:** both confirmed. Same root cause as finding 3: no single writer and no early state transition.

**What the code does**

- `close()` (`CN:…/streaming/BlockNodePublisherConnection.java:309-360`) reads the state, returns if terminal, then calls `sendEndStream` (468-508) **before** CASing to CLOSING at :329. The connection is still ACTIVE during that network write, so the worker's concurrent `sendRequest` passes its `isActive()` guard, and a second closer also sees ACTIVE (`isEndStreamSent` is get-then-set).
- *Nested close (cn-transport-13).* On the third send timeout `handleSendTimeout` (756-766) calls `close(TIMEOUT, true, EndStream.ERROR)`. The EndStream send waits another full request timeout (~2 s). If it also times out, the nested `handleSendTimeout` sees the limit reached and runs an inner `close()` to CLOSED. Back in the outer close, `updateConnectionState(ACTIVE, CLOSING)` checks `canTransitionTo` first (`AbstractBlockNodeConnection.java:226-246`) and throws `IllegalConnectionStateTransition` (CLOSED -> CLOSING) out of `close()` and `sendRequest`. The worker's generic catch (`BlockNodeStreamingConnection.java:1110-1131`) absorbs it with a stack trace; the follow-up close is a no-op.
- *Other callers (x-concurrency-9).* The exception also escapes to the response thread (comes back as `onError`) and, via `BlockNode.onActiveObserving` closing the old observer (`BlockNode.java:400-410`), into `tryNewObservingConnection`'s catch (`BlockNodeConnectionManager.java:1284-1294`), which then treats the **new** observer's activation as failed and closes a healthy connection.
- *Blocking.* `close()` blocks its caller up to `connectionManagementTimeout` = 3 s on `completeRequests` (419-425; BlockNodeConnectionConfig.java:70) plus `awaitTermination(5s)` (384-402). Callers include the Helidon receive thread (`onError`/`onComplete`, 281, 297) and the monitor thread. `activeStreamingConnectionRef` is cleared only in `notifyConnectionClosed`, after those waits. The 5 s is a worst case.
- *Interleaved writers (x-concurrency-3).* `close(..., true, code)` is invoked from the response thread on high latency (`BlockNodeStreamingConnection.java:227-233`; `highLatencyThreshold=30s`, `highLatencyEventsBeforeSwitching=5`), ResendBlock for an unavailable block (416-432) and BehindPublisher (459-492). `sendEndStream` and `closeRequestClient` (409-426, `call::completeRequests`) run on the per-task virtual-thread executor with no lock, while a worker write may be mid-message. Helidon locks per fragment, so an EndStream DATA frame or END_STREAM can land between fragments of the worker's message. With defaults (CN soft message limit 2 MB; BN `maxFrameSize` and `initialWindowSize` 8_388_608, `WebServerHttp2Config.java:27,30`) a normal request is one frame, so this needs a depleted window (a slow BN, the same condition that drives the high-latency close) or an oversized item. Once END_STREAM is written the worker's remaining fragments throw from the HALF_CLOSED_LOCAL check, which matches tracked #25054.

**Failure scenarios.** (a) Black-holed BN: after the third timeout the worker spends a further ~2 s on EndStream, logs an `IllegalConnectionStateTransition` stack, and the monitor is held for seconds more before the next BN becomes active. (b) High-latency close while the worker is blocked mid-message: the BN cannot parse either message, logs a stream error in place of a clean `EndStream(TIMEOUT)`, and the earliest/latest block hint is lost.

**Impact.** Delay and noise on a connection that is going away; no block loss (unacked blocks are re-streamed). The mis-attributed observer failure is the one functional effect. Lifecycle-race class of hiero-consensus-node#28495 / unmerged PR #28531; whether that diff covers these paths was not checked.

**Recommendation.** Move to CLOSING (CAS) before any I/O so nested or concurrent closes are no-ops, and have `updateConnectionState(expected, new)` return false on an expected-state mismatch before the transition check. Do not attempt EndStream when the close reason is TIMEOUT or CONNECTION_ERROR. Route EndStream and half-close through the single sender from finding 3 (for example a "close requested (code)" field the worker acts on after the current request, with a bounded wait before a hard close). Run the blocking parts of close off the receive and monitor threads.

**Test.** Black-hole test: assert no `IllegalConnectionStateTransition` in logs and measure wall time from third timeout to the next connection ACTIVE. BN simulator that delays acks beyond `highLatencyThreshold` and throttles reads, with multi-megabyte items: assert the BN always receives a well-formed EndStream as the last message.

---

### 16. Repeated header for the in-progress block swaps the queue under the forwarder

**Id:** bn-publisher-handler-11 · **Repo:** BN (trigger in CN) · **Severity:** low · **Status:** confirmed

- **Code.** `PublisherHandler.java:558-569` calls `blockIsEnding`/`resetState` only when `isCurrentlyMidBlock(n) && n != header.number()`. A repeated header falls through with the action still ACCEPT (`getActionForCurrentlyStreaming`, `LiveStreamPublisherManager.java:1173-1181`); `handleAccept` (808-815) builds a new deque and `registerQueueForBlock` (306-319) clears the collected proof/end marker and replaces the mapping without telling messaging. The forwarder (1519-1575) drains what is left of the old deque, then forwards the new one from the header. `sendBlockItems` (1633-1639) derives `isStartOfNewBlock` from the first item, so downstream sees header(N), partial, header(N), full block. Verification supersedes the session (`BN:…/verification/session/BlockSessionHandler.java:115-124`, with a dedicated metric); `BlockStreamSubscriberSession` (709-718) forwards any batch whose number equals `nextBlockToSend` with no check for a second header.
- **Trigger.** The CN's `resetForBlockStart(true)` after a send timeout (`BlockNodeStreamingConnection.java:1155-1168`; finding 3). Variant: if the timeout is on the BlockEnd request (:884) the whole block including proof was sent; the entire body is forwarded twice. Reachability caveat: if the cancel closes the socket the retry never reaches the BN.
- **Impact.** Live subscribers that do not treat a new header as a reset receive a truncated block followed by the same block; wasted forwarding. No storage corruption, since persistence follows verification results. Partly intentional per comments at PublisherHandler.java:559-562 and LiveStreamPublisherManager.java:309-314.
- **Recommendation.** Prefer disallowing restart on the same stream (BN answers EndOfStream; CN opens a new stream after a timeout). Note that calling `blockIsEnding` alone would not fix what subscribers see: it also sends no abandon signal, so the same header/partial/header pattern already occurs whenever any publisher drops mid-block and another resends. The real gap is an "abandoned block" signal in messaging/subscriber handling.
- **Test.** Simulator sends header(N) plus half the items, then header(N) plus the full block, proof and EndOfBlock on the same stream with a live subscriber attached; assert the subscriber receives exactly one well-formed block N.

---

### 17. Manager publishes the active connection after activating it, with no liveness re-check

**Ids:** x-concurrency-4, cn-streaming-connection-9 · **Repo:** CN · **Severity:** low (reported medium) · **Status:** partially-confirmed (race real; window narrow and bounded)

- **Code.** `tryUpdateNewStreamingConnection` calls `newConnection.updateConnectionState(ACTIVE)`, which synchronously starts the worker and calls `node.onActive`, and only then `activeStreamingConnectionRef.set(newConnection)` (`CN:…/streaming/BlockNodeConnectionManager.java:1225-1226`). `notifyConnectionClosed` clears with `compareAndSet(connection, null)` (460-464). If the connection reaches CLOSED before the set (worker's first `doWork` closes with BLOCK_NODE_BEHIND; BN answers the first request with EndOfStream; transport error), the CAS misses and the monitor stores a CLOSED connection. `isMissingActiveStreamingConnection` is a null check (696-698); `checkActiveStreamingConnectionStalled` only logs (864-885); `hasActiveStreamingConnection` is `ref != null` and feeds the freeze path (`Hedera.java:1873, 1879`). The code knows the hazard elsewhere: the observer path inserts before activation with a comment (1279-1294) and `BlockNode.onActiveStreaming` has a closed-before-registration undo (`BlockNode.java:383-395`).
- **Reach.** The closer must get through EndStream send, an executor round trip and client/executor shutdown while the monitor sits between two statements; it needs a preemption of several milliseconds.
- **Impact.** One CN streams nothing while reporting an active connection. It self-heals via the buffer action stage (50 % of 150 = 75 unacked blocks, ~150 s at 2 s blocks), a higher-priority candidate (835-856), a config update or the 24 h `streamResetPeriod`. With `minAcksRequiredPerBlock=1` no observer compensates. A freeze in that window would wait on BN acks instead of skipping. No block loss.
- **Recommendation.** Publish before activating, or re-check after the set (`if terminal -> compareAndSet(newConnection, null)`), and make the missing-connection test treat a terminal connection as missing. Compare against PR #28531.
- **Test.** Connection whose worker closes immediately plus a latch delaying the monitor between activation and the set; assert a new node is selected on the next tick.

---

### 18. Per-node and global active-connection counters leak on an onActive/onClose interleaving

**Id:** x-concurrency-11 · **Repo:** CN · **Severity:** low · **Status:** confirmed

- **Code.** `onActiveStreaming` (`CN:…/streaming/BlockNode.java:362-396`) does `getAndSet(connection)` (364), then `connectionHistories.put` (377) and counter increments (380-381), then an undo that fires only if the connection is CLOSED and `compareAndSet(connection, null)` succeeds (385-386). If `onCloseSteaming` (485-507) runs between 364 and 377 it nulls the reference, finds no history entry (492) and skips the decrements; `onActiveStreaming` then increments and its undo CAS fails. Both counters stay +1 and the history entry never gets a close timestamp, so `pruneOldHistory` (439-465) never removes it and it occupies one of `MAX_HISTORY_ENTRIES = 5`. The observing path (400-413 vs 514-525) has the same shape. The window widens when an old connection is being replaced (367-373).
- **Impact.** The counters feed only gauges (`BlockNodeConnectionManager.java:551-552`) and `toString`; they do not gate selection, and the cool-down is still applied. Effect: an over-reading active-connection gauge (what operators would alert on) and a stuck history slot, permanent until restart.
- **Recommendation.** Derive the counters from state (count of non-null references), or do reference set, history insert and counter update under one small per-`BlockNode` lock shared with `onClose`.
- **Test.** Call `onActive` and `onClose` for the same connection from two threads in a tight loop; assert both counters return to zero and no history entry lacks a close timestamp.

---

### 19. Back pressure is not released if the mode stops qualifying while the handle thread is waiting

**Id:** x-liveness-12 · **Repo:** CN · **Severity:** low · **Status:** confirmed

- **Code.** `isBackpressureEnabled()` re-reads live config and returns `streamMode == BLOCKS && writerMode == GRPC`. `disableBackPressureIfRecovered` returns immediately when it is false (`CN:…/streaming/BlockBufferService.java:1297-1301`), before `disableBackPressure()` (1318, 1324-1330), whose only other caller is `shutdown()` (238). `ensureNewBlocksPermitted` (722-746) gates only on `isStreamingEnabled()` (`writerMode != FILE`) and does an untimed `cf.get()`. `pruneBuffer` (905, 958) reads the same flag and starts dropping unacked blocks. Config is swapped at runtime on the handle thread (`CN:…/app/workflows/handle/steps/SystemFileUpdates.java:194` -> `ConfigProviderImpl.java:110-124`, which also re-reads node-local `application.properties`).
- **Scenario.** Node explicitly configured `writerMode=GRPC`. The 1 s worker installs the future after round R passed the check (`HandleWorkflow.java:319`); round R carries a change GRPC -> FILE_AND_GRPC or a `streamMode` change away from BLOCKS. Round R+1 parks forever while the buffer drains; only restart releases it. A node already parked cannot handle the update, so a mode change cannot serve as an emergency release. A change to `writerMode=FILE` does not hang.
- **Mitigations.** Defaults (`streamMode=BLOCKS`, `writerMode=FILE_AND_GRPC`, BlockStreamConfig.java:42-46) mean back pressure is off and no future is ever installed; hiero-block-node#4029 states back pressure will not be enabled at cutover; the window is one round; a runtime `streamMode` change is not really supported (HandleWorkflow caches it, :295).
- **Recommendation.** Complete any pending future whenever back pressure is found disabled (move the check after the release, or call `disableBackPressure()` in that branch).
- **Test.** Saturate in GRPC mode until the future is installed, switch `writerMode` to FILE_AND_GRPC through the config provider, run the worker tick, assert `ensureNewBlocksPermitted` returns.

---

### 20. Proof completion polls a pending block before writing it

**Id:** gap-x-concurrency-2-3 · **Repo:** CN · **Severity:** low (reported medium) · **Status:** partially-confirmed ("streams nothing until restart" overstated for a multi-publisher network)

- **Code.** `finishProofWithSignature` (`CN:…/blocks/impl/BlockStreamManagerImpl.java:1436`, `synchronized`, common pool) does `pendingBlocks.poll()` (1473-1474) and only then builds the proof, writes it and calls `closeCompleteBlock` (1521-1522) with no try/catch; `markPendingBlockProofComplete` (1533) follows.
  - (a) Anything thrown after the poll other than the caught `IllegalStateException` propagates: realistically `UncheckedIOException` from `FileBlockItemWriter.closeCompleteBlock` (437-462), which runs first in `FileAndGrpcBlockItemWriter` (60-75), so `blockBufferService.closeBlock` is skipped. The block is gone from the queue, its `BlockState` is never closed, the pending count stays one too high, and remaining pending blocks wait for a later signature. The `exceptionally` handler (1146-1182) only logs. The reported "freeze then waits the full 60 s" figure was not verified.
  - (b) The `IllegalStateException` branch (1495-1509) deliberately drops an unprovable block: `flushIncompleteBlock()` does not close the buffer block (`GrpcBlockItemWriter.java:161-167`); the count is decremented there.
- **Effect.** The worker cannot advance past open block k by itself (`maybeAdvanceBlock` requires `isClosed`, `BlockNodeStreamingConnection.java:911-918`; stall detection only logs). It is not stuck until restart, though: any `BlockAcknowledgement > currentBlockStreaming` (278-321) or a SkipBlock for k (383-394) jumps it forward once the BN gets k from another CN, after which k is pruned as acked. A permanent stall needs this CN to be the BN's only source of k. In FILE_AND_GRPC the on-disk file for k has no proof and no `.mf`.
- **Triggers.** A local disk fault exactly at proof-close (such a node also fails at its next `openBlock`), or an internal proof-generation invariant violation. Rare, single-node.
- **Recommendation.** Peek, write, close, then poll; on failure leave the block at the head for retry or remove it from the buffer explicitly. In the `IllegalStateException` branch remove or mark abandoned the buffer block. Write the gRPC leg independently of the file leg.
- **Test.** `BlockItemWriter` whose proof write throws once for block k; assert k is retried or removed from the buffer, `pendingBlockProofsFuture` completes and k+1.. still stream.

---

### 21. Buffer byte counter drifts upward

**Id:** cn-block-buffer-11 · **Repo:** CN · **Severity:** low · **Status:** partially-confirmed (mechanism real; claimed end state not realistically reachable)

- **Code.** `bufferSizeInBytes` (`CN:…/streaming/BlockBufferService.java:148`) is a `LongAdder` used for `maxBytesExceeded` (937) and the buffer-bytes metric. (1) `openBlock` on an existing unclosed block replaces the `BlockState` without subtracting its bytes (357-367); no production caller was found that opens the same unclosed number twice. (2) `addItem` adds to the global counter (399) before the per-block add (401; `BlockState.java:181`) and before the closed check that throws; the pruner removes a block and subtracts its size as read at that instant (977-981) with no shared lock.
- **Reach.** Path 2 needs an unclosed block pruned at the instant an item is added: drop mode only (never with back pressure, 958), buffer over `maxBlocks=150`, window a few instructions wide, one item's bytes per hit against `maxBytes=15g`. Saturation and back-pressure decisions use bytes recomputed from live blocks (1004-1026) and are unaffected. Counter resets on shutdown (246).
- **Impact.** A slightly inflated metric and a theoretical wart.
- **Recommendation.** Recompute the total from live blocks in the prune pass, or add to the global counter after the block add and subtract on replacement.
- **Test.** Writer appending while the pruner runs in drop mode with a tiny `maxBlocks`; assert the counter equals the sum of live block sizes at quiescence.

---

### 22. Pending-block recovery sharp edges

**Id:** cn-block-production-11 · **Repo:** CN · **Severity:** low · **Status:** partially-confirmed (four mechanical claims true; scenarios narrowed)

- **Stray entry disables recovery.** `loadContiguousPendingBlocks` calls `requireNonNull(entry.listFiles(filter))` for every direct child of `blockFileDir` (`CN:…/streaming/FileBlockItemWriter.java:227-262`). `listFiles` returns null for a regular file or an unreadable directory; the NPE is swallowed with a WARN (`CN:…/blocks/impl/BlockStreamManagerImpl.java:771-783`) and `hasCheckedForPendingBlocks` (732) prevents a retry in that process. Default layout has only directories there (`block-<acct>`, `buffer`), so an external artifact or a permissions problem is required. Cost: blocks flushed at fatal shutdown never get proofs (same gap class as #25389).
- **Gate.** Recovery runs only when `hintsEnabled && hasLastFrozenTime()` (725-733), unrelated to what produces `.pnd` files at HEAD (the fatal flush). Bites only on a network that has never frozen.
- **Stale files never removed.** The loop breaks at the first non-contiguous number without deleting; `cleanUpPendingBlock` is called only for recovered blocks (1506, 1530). Disk hygiene only.
- **Truncation.** Recovery opens `N.blk.gz` with truncate semantics (`FileBlockItemWriter.java:372`). A complete `N.blk.gz` coexisting with `N.pnd.*` realistically arises only from a crash between `closeCompleteBlock` (1524) and `cleanUpPendingBlock` (1530); identical items are rewritten, but the old `N.mf` marker then sits beside a truncated, in-progress file until a new proof arrives.
- **No chain validation.** Recovered hashes are not compared with state (807-818). The "diverged ISS content overwrites a good file" scenario needs an exact block-number coincidence plus a good-fork restart state; very unlikely.
- **Recommendation.** Filter to directories or scan only the node-scoped directory; compare the recovered previous hash with state's last block hash; never overwrite a completed block file; delete or quarantine non-recoverable pending files; remove the `hasLastFrozenTime` gate.
- **Test.** Place a regular file in `blockFileDir` and assert recovery still runs; restart with a stale pending file whose `previousBlockHash` does not match state and assert it is rejected and removed.

---

### 23. RECORDS mode: the old connection manager and buffer are never shut down on reconnect

**Id:** gap-cn-wrb-precutover-stream-12 · **Repo:** CN · **Severity:** low · **Status:** confirmed

- **Code.** `initializeDagger` (`CN:…/app/Hedera.java:1559-1577`), run on every state init including RECONNECT, calls `blockNodeConnectionManager().shutdown()` on the old component only when `isBlockStreamEnabled()`, i.e. `streamMode != RECORDS` (1431-1433). The manager is a Dagger singleton whose provider constructs and starts it unconditionally (`CN:…/blocks/BlockStreamModule.java:56-76`); `start()` (`BlockNodeConnectionManager.java:246-281`) is gated only on `writerMode != FILE` (default FILE_AND_GRPC) and starts the buffer worker, the block-nodes.json watcher and the `bn-conn-monitor` thread. Other shutdown sites use the right predicate (`newPlatformStatus`, 748-798; `Hedera.shutdown`, 1256), so this is an inconsistency.
- **Effect.** After a reconnect in RECORDS mode with a gRPC writer, the previous manager's monitor thread, config watcher, buffer worker and any BN connection stay alive beside the new ones; the old buffer is not persisted. The leak does not require WRB streaming; WRB adds stranded unacked contents (the "wrb" writer always binds to the component's buffer, 116-131; open WRBs are left by the BEHIND cancellation, `BlockRecordManagerImpl.java:927`). Whether the old connection stays parked on an open WRB was not traced. Each further reconnect adds another set until process restart.
- **Reach.** Not under defaults (`streamMode=BLOCKS`). Pre-cutover/WRB phase only; disappears after cutover. The jumpstart properties set `streamMode=RECORDS` but no `streamWrappedRecordBlocks` or `writerMode` setting was found there.
- **Recommendation.** Key the rebuild shutdown on `streamToBlockNodes()`; make manager start explicit rather than a side effect of injection.
- **Test.** RECORDS + `streamWrappedRecordBlocks=true` node; force a reconnect; count `bn-conn-monitor` threads and open publish streams.

---

### 24. Observing connections are closed with IDLE_RECEIVE on wake after more than 30 s without a closed block

**Id:** gap-x-quiescence-idle-windows-4 · **Repo:** CN (BN behaviour involved) · **Severity:** low (reported medium) · **Status:** partially-confirmed. Not reachable at defaults: observers exist only when `blockStream.buffer.minAcksRequiredPerBlock > 1` (default 1, `BlockBufferConfig.java:62`; #28398 proposes 3), and `quiescence.enabled` defaults to false.

- **Code.** The observer's `latestAckUpdateMillis` is bumped only when its ack watermark strictly rises (`CN:…/streaming/BlockNodeObservingConnection.java:101-116`) or when last produced equals highest acked (279-331, at 289-300). `lastProducedBlockNumber` advances in `openBlock`, so with N+1 open across a quiet window the refresh is skipped; the observer sends `AcknowledgeOnly(N+1)` every `blockPeriod` (303-321), which the BN does not answer because it replies only if `requestedBlockNumber <= latestAcked` (`BN:…/publisher/PublisherHandler.java:484-523`). When N+1 closes, `isIdle` (226-272) sees `lastBlockClosed` above both marks and `millisSinceLastAck` equal to the whole window; if that exceeds `maxObserverIdleSeconds` = 30 (`BlockNodeConnectionConfig.java:90`) it closes with IDLE_RECEIVE and EndStream TIMEOUT. `isIdle()` runs before `sendAckRequest()` on a 10 ms worker tick, normally before any BN ack round trip.
- **Corrections.** A likely race per connection, not a certainty: the BN broadcasts acks to all handlers, so an observer survives if the BN acks N+1 from a faster CN first. Up to `minAcks` observers close per CN. `IDLE_RECEIVE` has `CoolDownType.NONE` and the monitor rebuilds within about a second; the `idealObserversCoolDownSeconds` gate applies only when exactly one observer is missing. Closed observers' watermarks stay counted for 60 s. Does not apply to freeze (the freeze round closes the block). Triggers are quiescence, a consensus stall, or a node not handling rounds.
- **Impact.** A WARN per observer, an EndStream TIMEOUT to healthy BNs, a reconnect burst and a few seconds' delay in the multi-ack watermark after each pause. No block loss.
- **Recommendation.** Measure idleness from when the unacked block closed (reset the timestamp when `lastBlockClosed` advances). Do not send `AcknowledgeOnly` for a block that is still open.
- **Test.** Observer with highest ack N, N+1 open for 60 s of mock time, close N+1, deliver the ack 100 ms later; assert the connection stays open. HAPI: `minAcksRequiredPerBlock=2` with quiescence, quiesce 60 s, submit a transaction, assert no IDLE_RECEIVE close.

---

### 25. Heartbeat changes the platform quiescence command without updating `lastQuiescenceCommand`

**Id:** gap-x-quiescence-idle-windows-5 · **Repo:** CN · **Severity:** low (reported medium) · **Status:** partially-confirmed. Not reachable at defaults (`quiescence.enabled=false`, `QuiescenceConfig.java:17`); outside the CN->BN protocol except that it produces empty blocks.

- **Stale command.** The signature callback sends a platform command and starts the heartbeat only when the status differs from `lastQuiescenceCommand` (`CN:…/blocks/impl/BlockStreamManagerImpl.java:172, 1125-1143`). `QuiescedHeartbeat` (`CN:…/app/quiescence/QuiescedHeartbeat.java:98-138`) sends BREAK_QUIESCENCE or DONT_QUIESCE and stops without updating that field, which stays QUIESCE. The callback runs `finishProofWithSignature` -> `blockFullySigned` (1089-1094, 1525-1528) before evaluating status, so a block whose own transactions were the only pipeline content evaluates to QUIESCE: nothing is sent, the heartbeat is not restarted, and the node stays awake producing an empty block every 2 s until a callback observes a non-QUIESCE status. The same pattern is in `BlockRecordManagerImpl.maybeQuiesce` (708-722). Which ordering dominates in the ordinary transaction-driven wake could not be determined by reading; if the first post-wake block contains the waking transaction, stuck-awake is the normal outcome.
- **Ingest trigger.** A transaction failing ingest pre-check increments the pre-flight count for the duration of the check (`CN:…/app/workflows/ingest/IngestWorkflowImpl.java:73-76`, decremented at 130-133); a heartbeat tick (1 s) landing inside it yields BREAK_QUIESCENCE with nothing entering the pipeline. One latched node emits a single break event and the network stays quiesced; the awake state needs enough nodes latched to reach consensus.
- **Dropped pending block.** The path at 1495-1509 skips `blockFullySigned`; if the dropped block held relevant transactions the count is never subtracted and the node returns DONT_QUIESCE (`QuiescenceController.java:196-204, 260-261`) until RECONNECT_COMPLETE or restart. Error-only path.
- **`heartbeatFuture`.** A plain non-volatile field (42-43) written by `start()` and `stop()` on different threads. No harmful interleaving found.
- **Impact.** All failures leave the node awake, which is the behaviour with the feature off. The opt-in feature is silently ineffective; no block loss, stall or corruption.
- **Recommendation.** One owner of the command: route the heartbeat's command through the same compare-and-set, or reset `lastQuiescenceCommand` when it stops. Guard `start`/`stop`. Call `blockFullySigned` or an explicit "abandoned" method on the dropped-proof path. Count only transactions that passed pre-check toward BREAK_QUIESCENCE.
- **Test.** Fake platform: callback -> QUIESCE; heartbeat tick with pending>0 -> BREAK; callback with QUIESCE; assert the platform ends in QUIESCE with a running heartbeat.

---

### 26. GRPC-mode ISS block capture assumes a block node never acknowledges the ISS block

**Id:** gap-cn-iss-fatal-path-6 · **Repo:** CN · **Severity:** low · **Status:** confirmed. Requires non-default `writerMode=GRPC` and `failureBlockStaging.issBlockStagingEnabled=true` (default false; `precedingBlocks` default 0).

- **Code.** The assumption is stated at `CN:…/blocks/failure/IssBufferBlockReader.java:28-33`, `CN:…/config/data/FailureBlockStagingConfig.java:20-24` and `CN:…/blocks/failure/IssDetectionStagingCoordinator.java:252-258`. But CN acks are by block number only: `handleAcknowledgement` reads `blockNumber()` and nothing in the streaming package compares a root hash. The BN acks every connected publisher on persistence from any source (`BN:…/publisher/LiveStreamPublisherManager.java:620-631`). `updateAcknowledgementHighWatermark` is a plain max (`BlockBufferService.java:614-643`). `pruneBuffer` (935-957) treats any block at or below the watermark as acked and removes it without consulting `isClosed()` once older than `ackedBlocksToRetain` = 10 (about 20 s). So a diverged CN still connected to a shared BN prunes its own open ISS-fork blocks.
- **Partial capture.** `reconstruct` (173-195) snapshots whatever items are present with no closed check; `stageOnce` (267-280) writes upload markers and records the round in `stagedRounds`, so the failure path does not retry with the complete block.
- **Scenario.** Detection takes 25 s; the BN has acked 12 honest blocks past the ISS block; the diverged node has pruned it; `captureToDir` logs "ISS round is not in the block buffer" and the failure path finds the same.
- **Impact.** Loss of triage artefacts for a node that has already diverged, mainly context blocks, slow detection and the CATASTROPHIC_FAILURE fallback; detection-time capture normally runs within seconds. No effect on streaming or block integrity. Nearest tracked: CN#24506; CN#28398 would reduce but not remove false acks.
- **Recommendation.** Do not prune blocks that are not closed; do not count an ack toward a local block unless its root hash matches; pin the ISS block and its context until staged when a fatal ISS is first recorded; mark a round staged only when the captured block was closed or the flush has run.
- **Test.** Open blocks 10-15 without closing, deliver `acknowledgeBlock(30)`, run the prune task, assert 10-15 are still present; then run `captureToDir` for a round in block 10.

---

### 27. Historic zip mover can archive a staging file mid-rewrite, unvalidated

**Id:** gap-x-concurrency-2-1 · **Repo:** BN · **Severity:** low (reported medium) · **Status:** partially-confirmed (race real; probability far lower than implied). Same missing guard as finding 9.

- **Code.** The notification thread rewrites staging files truncate-in-place (`BN:…/historic/BlockFileHistoricPlugin.java:355-365, 447-462`) with no check of `availableStagedBlocks`, `inProgressZipRanges` or `availableBlocks`. The single `FilesHistoricZipMove` thread (596-676) reads each file lazily in `ZipBlockArchive.createZip` (`BN:…/historic/ZipBlockArchive.java:83-110`); for ZSTD `BlockStagingFileAccessor.getBytesFromPath` returns raw `in.readAllBytes()` and the CRC is computed over whatever was read, so a short (even 0-byte) read gives a self-consistent STORED entry. The mover then links the zip, deletes staging files, adds the batch to `availableBlocks` and sends `PersistedNotification(last, HISTORY)`. Duplicate successes are reachable as in finding 9; `OrderingRules.waitsForOrder` releases any block at or below lastVerified+1. Defaults (`FilesHistoricConfig.java:37-41`): ZSTD, 10^4 blocks per zip, `stagedBlockNotificationsEnabled=false`; recent tier retention 96_000 blocks.
- **Scenario.** The last block of a batch verifies from the publisher; the mover starts. A backfill copy of that block also verifies; the notification thread truncates the staging file; the mover reads it between truncate and close and archives partial bytes. About 53 hours later the recent tier deletes the good copy and this BN advertises a block it cannot serve.
- **Reach.** A window of a few milliseconds, once per batch (about every 5.5 h at 2 s blocks), tail blocks only; verifier's rough estimate about 1e-3 per batch even with systematic duplicates (an estimate, not a measurement). Silent, one block on one BN, recoverable from peers.
- **Lesser effects.** A duplicate arriving after zipping leaves an orphan staging file that is re-added at every start (init, 137-139); it costs extra iterations in `attemptZipping` but does not block later batches. A rewrite racing the mover's delete can record a staged block whose file is gone (plausible, not traced).
- **Recommendation.** Temp-name + fsync + rename for staging writes; skip blocks already staged, in progress or zipped; validate each entry (decompress and parse, or compare with the verified root hash) before the zip is linked; dedupe duplicate successes in verification.
- **Test.** Stage a full batch, block the mover after k files, send a second `VerificationNotification` for a not-yet-read block with a slow output stream, release; parse every entry of the resulting zip.

---

### 28. BackfillPlugin and CloudStorageDownloadPlugin are unintentionally non-gating on the 32-slot notification ring

**Id:** gap-x-concurrency-2-5 · **Repo:** BN · **Severity:** low (reported medium) · **Status:** partially-confirmed (premises true; impact bounded and self-healing)

- **Code.** Gating is decided by `handler.isGating()` (`BN:…/messaging/BlockMessagingFacilityImpl.java:997-1005`); the boolean passed to `register*` is `cpuIntensiveHandler`. `ApplicationStateNotificationHandler` overrides `isGating()` to false (`BN:block-node/spi-plugins/src/main/java/org/hiero/block/node/spi/blockmessaging/ApplicationStateNotificationHandler.java:49-52`). Both plugins implement it and `BlockNotificationHandler` on one object and register `this` for both (`BackfillPlugin.java:53, 201-202`; `BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/CloudStorageDownloadPlugin.java:32-33, 137-138`), with no `isGating()` override. `VerificationServicePlugin.java:86-91` documents this exact trap and uses a separate handler; that fix (3bf4b2ce, #4148) covered verification only. Ring size is `messaging.blockNotificationQueueSize=32`. Ring events are mutable holders with non-volatile fields and the dispatch lambda reads each getter twice (733-737), so a lapped reader can see a different event or pass null (logged NPE; processor continues).
- **Impact.** Needs the plugin's dedicated thread to fall 32+ events behind trivial handlers; rare. Backfill: a missed failed-persist notification skips the immediate re-queue and leaves `pendingBackfillBlocks` high; the 60 s gap scan is the fallback (the reported "forever if below the scan window" was not verified). `BackfillPersistenceAwaiter` is separate and gating. Cloud download: the awaiter is fed through the plugin object, so a missed notification runs to `persistWaitTimeoutMs` (90 s) and reports TIMED_OUT. No block loss; nothing on the CN publish/ack path. Not tracked (closest BN#3615 / epic #3612, #4114).
- **Recommendation.** Override `isGating()` to true in both plugins or split the app-state handler as verification does. Read each slot field once into a local. Consider making the gating decision an explicit `register*` argument.
- **Test.** Register a handler implementing both interfaces, block it, publish 40 notifications, release, assert all 40 arrive in order.

---

### 29. First verified block on an empty node advances `lastVerifiedBlock` before its own notification is sent

**Id:** gap-x-concurrency-2-6 · **Repo:** BN · **Severity:** low · **Status:** confirmed (a narrow one-time race; "deterministic" in the original report was wrong)

- **Code.** `lastVerifiedBlock` starts at -1 (`BN:…/verification/VerificationServicePlugin.java:94-97`) and stays there on an empty-store node until the first verification. `ResultOrderingManager.apply` CASes -1 -> thisBlock in the ordering stage (`BN:…/verification/session/ResultOrderingManager.java:33-49, 59-68`), before the result handler sends; `OrderingRules.waitsForOrder` (88-106) then releases N+1 at once. Steady state is the reverse (send at `SessionResultHandler.java:279`, advance at 284-286). Sessions run on separate virtual threads. Downstream does not restore order: the recent tier writes each success as it arrives, and the publisher manager's ack clamp (`LiveStreamPublisherManager.java:715-728`) does not cover a block already in verification (its queue entry is removed when the proof is forwarded, :1588; the comment at 724-726 admits it "cannot account for pre-existing gaps"). Defaults: `firstOrderedBlock=0`, `allSourcesRequireOrdering=true`.
- **Scenario.** Fresh BN; a CN pipelines N and N+1. Session N CASes -1 -> N and is descheduled before `outbox.send`; N+1 is released, sent, persisted and cumulatively acked before N is on disk. If the BN dies between the two writes, the CN (with `minAcksRequiredPerBlock=1`) may already have pruned N.
- **Impact.** At most once per process start with empty stores, first one or two blocks; durable harm needs a crash in a millisecond window, and backfill or the upload-bucket recovery (#4029) can fill the hole. Accepted by the authors in comments (ResultOrderingManager.java:63-68, 73-76). Family of hiero-block-node#1478, #3996/#3998, #4056.
- **Recommendation.** Initialise the expected block in one place before any session can be released (first accepted header under the admission lock), or set `lastVerifiedBlock` to `first - 1` so the normal send-then-advance rule applies to the first block.
- **Test.** Empty node: submit N and N+1 concurrently with a hook delaying N's result handler; assert notifications come out as N, N+1.

---

### 30. Batches of a block whose header batch was rejected are appended to an older unfinished publisher session

**Id:** gap-x-concurrency-2-7 · **Repo:** BN · **Severity:** low · **Status:** partially-confirmed (missing guard real; trigger much narrower than reported)

- **Code.** `validateAndProcess` rejects a start batch with a null header or `hashAlgorithm != SHA2_256` by sending a failure only (`BN:…/verification/VerificationServicePlugin.java:353-372`); it does not cancel the active publisher session. Later non-start batches go to `activePublisherSession()`, the latest admitted publisher session without end-of-block whatever its number (`BN:…/verification/session/ActiveSessionsBuffer.java:118-127`), and `processPublisherLiveItems` never compares `blockItems.blockNumber()` with the session's (`BN:…/verification/session/BlockSessionHandler.java:94-117`). With no active session the batches are dropped.
- **Reach.** From the live path a missing or mis-numbered header cannot reach verification: `PublisherHandler` parses the header itself (537-569) and the forwarder derives start flag and number from it. Only the hash-algorithm rejection remains. `blockStream.digestType` is a network-wide CN property (default SHA_256, `BlockStreamConfig.java:91-92`); on a uniformly SHA_384 network no session ever exists and batches are dropped after a per-block UNSUPPORTED_STREAM_FORMAT failure. Cross-block contamination needs a SHA2_256 partial block M immediately followed by a non-SHA2_256 header: a mid-stream digest switch during an abandoned block, or a misbehaving publisher.
- **Impact.** A spurious failure for M, probably BAD_BLOCK_PROOF (not traced through the hasher); M is rescheduled for resend, which it needed anyway; a publisher holding M unacknowledged may be ended (mis-attribution class tracked as BN#3436). No block lost or corrupted. Worth noting independently: a BN rejects every block from a network running `digestType=SHA_384`.
- **Recommendation.** Compare the batch block number with the session's before offering; cancel the active publisher session on a rejected start batch.
- **Test.** Start block M (no end), send block N with a SHA2_384 header followed by body and end batches; assert no notification for M other than CANCELLED_INCOMPLETE.

---

### 31. Forwarder ignores interruption on shutdown and polls before send

**Id:** bn-publisher-manager-14 · **Repo:** BN · **Severity:** low · **Status:** partially-confirmed (code facts hold; negligible practical impact)

- **Shutdown spin.** `shutdown()` (`BN:…/publisher/LiveStreamPublisherManager.java:397-427`) calls `cancel(true)` on the forwarder future, but the loop (1517-1607) exits only on `batchForwardLimit` (default `Long.MAX_VALUE`, `PublisherConfig.java:49`) and `waitForDataReady` (1246-1255) deliberately swallows `InterruptedException`. The virtual thread keeps waking every 5 ms. Because `shutdown()` clears `queueByBlockMap` it forwards nothing, and it dies when `BlockNodeApp.shutdown` calls `System.exit(0)`. Matters only for embedded/test use or a forwarder caught mid-send.
- **Poll before send.** The batch is removed with `poll()` (1536) before `sendBlockItems` (1550, 1559), intentionally per the comment. If the send threw, the batch would be lost, the restarted task would continue the block without it, and the block would fail verification, possibly ending the supplier with BAD_BLOCK_PROOF (classification not traced). But messaging `sendBlockItems` is a blocking Disruptor `publishEvent` (`BN:…/messaging/BlockMessagingFacilityImpl.java:414-427`) with no realistic throwing path before the publish. Latent.
- **No drain on stop.** Completed blocks are not drained and acks are not awaited; harmless for durability because CNs retain and re-stream unacknowledged blocks.
- **Recommendation.** Check `stopped` and the interrupt flag in the loop; peek, send, then poll; on graceful stop stop accepting headers, drain completed blocks and wait a bounded time for persisted notifications.
- **Test.** Stop/restart the plugin in a loop under load and assert no forwarder threads remain; inject a one-off exception from `sendBlockItems` mid-block and assert the block is re-requested.

---

### 32. `BlockNodeApp.shutdown()` is not idempotent and guards only `IOException`

**Id:** bn-server-runtime-11 · **Repo:** BN · **Severity:** low (reported medium) · **Status:** partially-confirmed (three premises confirmed; claimed self-wait hang refuted; an init-time variant added)

- **Confirmed.** `shutdown()` (`BN:block-node/app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java:338-369`) sets the state unconditionally (340), so concurrent callers both run the stop sequence (mostly benign: both end in `System.exit(0)`). Only `IOException` is caught (365): a `RuntimeException` from `serviceBuilder.stopAll()` (344) or `metricRegistry().close()` (360) skips `System.exit`, leaving a live process in SHUTTING_DOWN with web servers stopped. It runs on the caller's thread after a 500 ms park. `VerificationServicePlugin.start()` can call it from inside the parallel start stream (`BN:…/verification/VerificationServicePlugin.java:163-168`). Fatal shutdowns exit with code 0.
- **Refuted / overstated.** Individual plugin and facility stops are each wrapped in `catch(Throwable)` (384-389). The claimed hang when called from a messaging handler thread is not supported: `BlockMessagingFacilityImpl.stop()` (904-960) ungates, halts and interrupts handlers before `Disruptor.shutdown()`, and the disruptors have no DSL-registered consumers. The `ZipBlockArchive` call sites (188, 245, 394) showed no hang path. Whether Helidon's `WebServer.stop()` actually throws was not verified.
- **Added variant.** `shutdown()` called from a plugin's `init()` (`BlockFileHistoricPlugin` :199 and via `ZipBlockArchive` at 159-160; `BlockFileRecentPlugin` :176) runs before the web server is built (BlockNodeApp:249-255); `ServiceBuilderImpl.stopAll()` (309-316) dereferences `generalWebserver` unconditionally and most likely NPEs (field initial value not confirmed), so the app dies by an uncaught exception from the constructor. A comment at BlockFileHistoricPlugin:197-198 acknowledges the wart.
- **Impact.** A slower or less clean restart of a BN that was already going down. The Helm liveness probe (`/healthz/livez`, period 10 s, failureThreshold 3; `BN:charts/block-node-server/values.yaml:299-305`) restarts such a pod in about 30 s; elsewhere it needs an operator.
- **Recommendation.** CAS-guard the transition; run the stop sequence on a dedicated thread with an overall deadline followed by `Runtime.halt`; catch `Throwable` around each step; forbid `shutdown()` from `init()`/`start()` in favour of throwing; exit non-zero on fatal paths.
- **Test.** Fault-inject an `IOException` in the historic archive read path during streaming and assert the process exits within a bound; call `shutdown()` from two threads; trigger the init-time root-directory failure.

---

### 33. Dashboard panel "Wrapped Record File Block Hashes Gap Detection" queries the back-pressure gauge

**Id:** gap-x-ops-readiness-signals-6 · **Repo:** CN · **Severity:** low (reported medium) · **Status:** confirmed. Observability only.

- **Evidence.** `CN:hedera-node/infrastructure/grafana/dashboards/production/hedera-node/block-stream-v80.json:16402-16406` defines panel-77 with that title and the description "0 = No gaps / 1= Gap exists in wrapped block hashes"; its expr at :16426 is `max by(node) (blockStream_buffer_backPressureState{...})`, byte-identical to the Buffer State panel (:54). Mappings (16469-16487): 0 "No Gaps", 1 "Gap Detected", -1 "Unknown"; values 2 and 3 are unmapped. The older `block-stream.json` has the same defect (9219-9243, 9291-9296). The real gauge `blockStream_recordHashes_hasGaps` exists (`CN:…/app/metrics/BlockStreamMetrics.java:238-252`, set from `CN:…/app/records/impl/WrappedRecordFileBlockHashesDiskWriter.java:154, 179, 188, 238`) and is referenced by no panel. The queried gauge means 0=disabled, 1=action-stage, 2=recovering, 3=active (BlockStreamMetrics.java:169-170).
- **Effect.** During cutover preparation a real hole in a node's wrapped record hashes file shows green "No Gaps", and a buffer action-stage episode shows red "Gap Detected". Gaps are still logged at INFO (WrappedRecordFileBlockHashesDiskWriter.java:144-150). Last touched by #28396, which did not fix it; not tracked (nearest #26787).
- **Recommendation.** Point the panel at `blockStream_recordHashes_hasGaps` in both dashboards, document the three `recordHashes` gauges, and alert on `hasGaps == 1` for the cutover window.
- **Test.** Dashboard lint in CI: flag panels with different titles and identical expressions, and exported gauges referenced by no panel.

---

## Low-severity unverified items

None. Every finding supplied for this section, including all low-severity ones, received a verification pass and is covered above.
