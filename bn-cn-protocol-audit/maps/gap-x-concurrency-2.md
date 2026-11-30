# Concurrency map, pass 2: CN proof completion, CN config/stats, BN verification, BN recent/historic persistence

Scope: classes on the protocol path that the first concurrency pass did not cover.
Citations: `CN:` = hiero-consensus-node (HEAD 5c0d5a8c), `BN:` = hiero-block-node (HEAD 232ca055).
Path prefixes used below:

- `CN:BSM` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/BlockStreamManagerImpl.java`
- `CN:streaming/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:Hedera` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/Hedera.java`
- `BN:verif/` = `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/`
- `BN:recent/` = `BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/`
- `BN:historic/` = `BN:block-node/blocks-file-historic/src/main/java/org/hiero/block/node/blocks/files/historic/`
- `BN:msg` = `BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging/BlockMessagingFacilityImpl.java`

Note: the BN verification plugin at this HEAD is a session-buffer design (ActiveSessionsBuffer + per-block
CompletableFuture chain). The "single current session + gating item handler" layout referenced in the assignment
(":155-190") no longer exists; line numbers below are for the current code.

---

## 1. CN BlockStreamManagerImpl: block close, pending proofs, proof completion

### 1.1 Thread inventory

| Thread | What it runs | Evidence |
|---|---|---|
| Handle thread (platform consensus-round handler) | `startRound`, `writeItem*`, `endRound` (closes block, enqueues PendingBlock, requests signature), `flushOpenAndPendingBlocksForTriage` at round boundaries | CN:BSM:658-747, 928-1216 |
| `ForkJoinPool.commonPool()` workers (hashing pipeline) | `ParallelTask` (serialise item), `SequentialTask` (hash leaf + `writer.openBlock` / `writer.writePbjItemAndBytes`) | executor is the common pool: CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/platform/PlatformModule.java:39-40; cast CN:BSM:342; tasks CN:BSM:1672-1786 |
| `ForkJoinPool.commonPool()` workers (signature callback) | `attempt.signatureFuture().thenAcceptAsync(...)` with no executor argument, so the default async pool: `finishProofWithSignature`, key-witness publication, quiescence command | CN:BSM:1081-1145 |
| Platform status thread | `notifyFatalEvent`, `awaitFatalShutdown` (CATASTROPHIC_FAILURE), `hintsService.cancelSignings()` (BEHIND) | CN:Hedera:776-811 |
| State-hash notification thread | `notify(StateHashedNotification)` completes `endRoundStateHashes[round]` | CN:BSM:1988-1993 |
| `quiesced-heartbeat` scheduler thread | `QuiescedHeartbeat.heartbeat` | CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/quiescence/QuiescedHeartbeat.java |

### 1.2 Shared state and guards

| State | Guard | Writers / readers |
|---|---|---|
| `writer`, `worker`, `blockNumber`, hashers, `lastBlockHash` (plain fields) | none; "handler-owned". Visibility to FJP tasks comes from task submission; `worker.sync()` joins the last SequentialTask | handle thread writes; SequentialTask reads `writer` and the hashers (CN:BSM:1731-1753); status thread reads/writes `writer`/`worker` in the fatal flush when `!roundInProgress` (CN:BSM:2011-2013, 2048-2074) |
| `pendingBlocks` (`ConcurrentLinkedQueue<PendingBlock>`) | adds under `pendingBlockProofsFutureLock`; poll/iterate under `synchronized(this)` | handle thread adds (CN:BSM:834-850, 1061); common pool polls (CN:BSM:1473-1474); status/handle thread drains (CN:BSM:2098-2112) |
| `pendingBlockProofCount`, `pendingBlockProofsFuture`, `...Requested` | `pendingBlockProofsFutureLock` | CN:BSM:834-875, 2121-2143 |
| `latestBlockSigningFuture/Number` | `latestBlockSigningFutureLock` | CN:BSM:2145-2168 |
| `endRoundStateHashes` (CHM) | none | handle thread put/remove/join (CN:BSM:683, 968-973), notification thread complete |
| `fatalShutdownRequested`, `roundInProgress` (volatile), `fatalShutdownFuture` | `fatalShutdownLock` for the one-shot flush | CN:BSM:280-293, 2038-2079 |
| `lastQuiescenceCommand` (AtomicReference) | CAS | common pool only (CN:BSM:1126-1129) |

Lock order (the only nesting that exists): `fatalShutdownLock` -> `this` (monitor) -> `pendingBlockProofsFutureLock`.
`finishProofWithSignature` takes `this` then `pendingBlockProofsFutureLock` (via `markPendingBlockProofComplete`);
the handle thread never takes `this` on the normal path, only `pendingBlockProofsFutureLock`. No inversion found.
Caveat: `futureToComplete.complete(null)` (CN:BSM:874) runs dependents synchronously while the caller still holds the
manager monitor (it is called from inside `finishProofWithSignature`). The only dependent is the freeze wait's
`thenCompose(... blockNodeAcknowledgementsFuture ...)` (CN:Hedera:1815-1817), which is non-blocking today.

### 1.3 Block close and proof sequence

```mermaid
sequenceDiagram
    participant H as Handle thread
    participant FJ as commonPool (hash/write tasks)
    participant S as BlockHashSigner (hinTS/TSS)
    participant CB as commonPool (signature callback)
    participant W as BlockItemWriter N
    participant BUF as BlockBufferService
    H->>FJ: writeItem(header..) -> ParallelTask + SequentialTask
    FJ->>W: openBlock(N), writePbjItemAndBytes(...)
    W->>BUF: openBlock(N), addItem(N,...)
    H->>FJ: writeItem(footer); worker.sync() joins last task (BSM:1056-1057)
    H->>H: addPendingBlock(N, writer) ; writer = null (BSM:1061-1076)
    H->>S: sign(rootHash N) (BSM:1079)
    S-->>CB: signatureFuture completes
    CB->>CB: synchronized finishProofWithSignature (BSM:1436)
    loop every pending block <= N, queue order
        CB->>W: write proof item; closeCompleteBlock (BSM:1523-1524)
        W->>BUF: addItem(proof); closeBlock(k)
        CB->>CB: markPendingBlockProofComplete(k)
    end
```

Facts the rest of the pipeline relies on:

- One writer per block. It is touched by FJP task threads until `worker.sync()` at CN:BSM:1057, then handed to the
  `PendingBlock` and only touched under the manager monitor (proof write/close, triage flush). It is never touched by
  two threads at once on the normal path.
- Closes reach `BlockBufferService.closeBlock` in block-number order: the queue is FIFO in block order (recovered
  pending blocks are enqueued before the current block, CN:BSM:725-733), and the drain loop is under the monitor
  (CN:BSM:1473). A signature for block N closes every pending block <= N (indirect state proofs for the earlier ones).
- Exception: a pending block whose indirect proof cannot be built (`IllegalStateException` only) is dropped without
  being closed in the buffer (CN:BSM:1495-1509); later blocks are then closed above an open one.
- The loop polls before it writes (CN:BSM:1474 vs 1523-1533). Anything thrown after the poll other than the caught
  `IllegalStateException` from `generateStateProof` leaves the block out of the queue, its writer open and
  `pendingBlockProofCount` one too high; the exception lands in the `exceptionally` logger (CN:BSM:1146-1182).
- Signature callbacks with an empty signature only log at DEBUG (CN:BSM:1083-1087); the block stays pending until a
  later block is signed.

### 1.4 Fatal triage flush (CATASTROPHIC_FAILURE)

`notifyFatalEvent` sets the volatile flag; `awaitFatalShutdown(10 s)` (SHUTDOWN_TIMEOUT, CN:Hedera:242) either flushes
directly on the status thread when `!roundInProgress`, or waits for the handle thread to reach a round boundary and
then drains pending blocks only (CN:BSM:2005-2032). The flush is one-shot under `fatalShutdownLock`; `worker.sync()`
is deliberately outside the manager monitor; only the pending drain takes the monitor (CN:BSM:2038-2079).

- Racing signature callbacks are excluded by the monitor; a callback after the drain finds no block and returns
  (CN:BSM:1449-1452).
- `roundInProgress` is check-then-act on the status thread. A round that starts just after the check sees
  `fatalShutdownRequested` first and blocks on `fatalShutdownLock`, so `writer`/`worker` are not mutated concurrently
  by `startRoundInternal`. Any handle-thread use of `worker` outside `startRound..endRound` would be unguarded; I did
  not find one.
- `writeItem` and `prngSeed` return early once the flag is set (CN:BSM:1222, 1397).

### 1.5 BEHIND and reconnect

- BEHIND cancels all signings (CN:Hedera:807-811). Cancelled futures only log (CN:BSM:1147-1151). Pending blocks and
  the open writer stay in the old manager.
- Reconnect rebuilds the whole Dagger component, so a new manager, buffer and connection manager (CN:Hedera:1563-1577,
  1618). Late callbacks for the old manager act on the old buffer only. `hintsService` is shared across components.
- Pending-block recovery from disk runs once per manager, only if `hintsEnabled` and the platform state has a
  last-frozen time (CN:BSM:725-733).

### 1.6 Writer hand-off details (FILE_AND_GRPC, the default)

- `FileAndGrpcBlockItemWriter` re-reads `streamToBlockNodes && !streamWrappedRecordBlocks` on every call
  (`openBlock`, each item, `closeCompleteBlock`): CN:streaming/FileAndGrpcBlockItemWriter.java:47-75.
  `streamWrappedRecordBlocks` is a `@NetworkProperty`, default `false`
  (CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:92-95). The decision
  is not latched per block.
- `closeCompleteBlock` closes the file first, then the gRPC buffer block; a file exception skips the buffer close.
- `BlockBufferService.addItem` / `closeBlock` silently return when the block state is absent or closed
  (CN:streaming/BlockBufferService.java:393-396, 422-425); `openBlock` replaces an existing open state (357-367).

### 1.7 Quiescence command

`lastQuiescenceCommand` CAS and the `platform.quiescenceCommand` call are not atomic (CN:BSM:1126-1131); the heartbeat
issues its own platform command without updating `lastQuiescenceCommand`, and `QuiescedHeartbeat.heartbeatFuture` is a
plain field written from common-pool threads and from the scheduler thread. `TctProbe` captures the `State` passed to
`endRound` (CN:BSM:1137-1141). Quiescence is off by default (`QuiescenceConfig.enabled=false`).

### 1.8 Config knobs (defaults)

| Knob | Default | Where |
|---|---|---|
| `blockStream.streamMode` | BLOCKS | BlockStreamConfig:42 |
| `blockStream.writerMode` | FILE_AND_GRPC (node property) | :45 |
| `blockStream.blockPeriod` / `roundsPerBlock` | 2s / 1 | :51-54 |
| `blockStream.streamWrappedRecordBlocks` | false (network property) | :92-95 |
| `blockStream.quiescedHeartbeatInterval` | 1s | :72 |
| `hedera.nowFrozenWriteTimeout` | 60s | HederaConfig:95 |
| fatal flush wait | 10s constant | CN:Hedera:242 |
| `quiescence.enabled` | false | QuiescenceConfig:17 |

---

## 2. CN BlockNodeConfigService, BlockNodeStats, StreamingConnectionStatistics

- `BlockNodeConfigService`: one platform daemon thread `BlockNodesConfigWatcher` blocks in `WatchService.take()` and
  publishes an immutable `VersionedBlockNodeConfigurationSet` through an `AtomicReference`; the monitor thread only
  reads it (`latestConfiguration()`, used at CN:streaming/BlockNodeConnectionManager.java:719). Publication is safe.
  Version counter is an `AtomicInteger`.
- `shutdown()` (caller: connection manager shutdown, or the watcher itself on interrupt / closed watch service /
  invalid key) sets the config to `null` and closes the watch service. A watcher mid-`loadConfiguration` can publish
  a config after `shutdown()` nulled it; harmless because the manager is inactive by then.
- Same-instance `shutdown()` then `start()`: the old watcher wakes with `ClosedWatchServiceException` and calls
  `shutdown()` again, which would CAS the new activation off and close the new watch service. Production never
  restarts the same instance (the Dagger component is rebuilt, CN:Hedera:1563-1577), so this is latent only.
- `BlockNodeStats`: EndOfStream / BehindPublisher windows are `ConcurrentLinkedQueue<Instant>` pruned from the head;
  latency map is a `ConcurrentHashMap`; the consecutive-high-latency counter is guarded by a monitor. Writers are the
  response thread and the worker (`recordBlockProofSent`), reader is the monitor (`getEndOfStreamCount`). No lost
  update that changes a decision; counts can be off by one transiently.
- `StreamingConnectionStatistics`: all `Atomic*`; `recordBlockSent` uses `set`, so `lastBlockSent` regresses after a
  ResendBlock rewind (cosmetic).

No reportable interleaving found in this group beyond what earlier passes already listed.

---

## 3. BN verification plugin

### 3.1 Components

| Component | Role | Location |
|---|---|---|
| `VerificationServicePlugin` | ingress: item ring (publisher), unvalidated ring (backfill, cloud), notification ring (persisted), app-state (TSS data, stored blocks) | BN:verif/VerificationServicePlugin.java |
| `BlockSessionHandler` | starts a session per block, supersedes an unfinished publisher session | BN:verif/session/BlockSessionHandler.java |
| `ActiveSessionsBuffer` | two lanes (publisher = high, others = low), one limit, eviction under `evictionLock` | BN:verif/session/ActiveSessionsBuffer.java |
| `CompletableVerificationSession` | chain `BlockHasher -> BlockVerifier -> ResultOrderingManager`, then `whenComplete(SessionResultHandler)` | BN:verif/session/CompletableVerificationSession.java:112-146 |
| `ResultOrderingManager` / `OrderingRules` | holds a success until `block <= lastVerified + 1` | BN:verif/session/ResultOrderingManager.java:33-49, OrderingRules.java:88-97 |
| `SessionResultHandler` | sends the notification, then advances `lastVerifiedBlock` | BN:verif/session/SessionResultHandler.java:233-262 |
| `VerificationOutbox` | `blockMessaging.sendBlockVerification`, swallows exceptions | BN:verif/VerificationOutbox.java |
| `NativeVerificationLibrary` | every TSS call under one process-wide fair `ReentrantLock` | BN:verif/NativeVerificationLibrary.java:44, 65 |

### 3.2 Thread inventory

| Thread | Runs |
|---|---|
| `MessageHandler:VerificationServicePlugin` on the item ring (gating) | `handleBlockItemsReceived` -> `processPublisherLiveItems`; may cancel a superseded session and run its result handling inline |
| `MessageHandler:...` on the unvalidated ring (gating) | `handleBackfilled` -> `processBackfilledItems`; admission may evict (cancel) another session inline |
| `MessageHandler:...` on the notification ring (gating) | `handlePersisted` (removes a failed block from `recentlyVerifiedBlocks`) |
| App-state handler thread on the notification ring (non-gating) | `handleTssDataUpdate`, `handleStoredBlocksUpdate` -> `updateLastVerifiedBlock` |
| Virtual threads, executor `VerificationSession` | one per session: hash, verify (TSS lock), order wait, result handling |
| `messageForwarder` single thread | the actual `publishEvent` onto the 32-slot notification ring (BN:msg:537-565) |

Registration: BN:verif/VerificationServicePlugin.java:130, 159-161. Gating is decided by `handler.isGating()`, not
by the boolean passed to `register*` (that argument is "cpuIntensive"): BN:msg:997-1005;
`GatingHandler` default `true`, `ApplicationStateNotificationHandler` default `false`
(BN:block-node/spi-plugins/src/main/java/org/hiero/block/node/spi/blockmessaging/GatingHandler.java:33,
ApplicationStateNotificationHandler.java:50).

### 3.3 Session state machine

```mermaid
stateDiagram-v2
    [*] --> Hashing: start() (supplyAsync on virtual thread)
    Hashing --> Hashing: poll deque every 200 us until end-of-block batch
    Hashing --> Verifying: end-of-block batch hashed
    Verifying --> Ordering: proof valid
    Ordering --> Ordering: park 500 us while block > lastVerified + 1
    Ordering --> Success: block <= lastVerified + 1 (or unordered source / below firstOrderedBlock / nothing verified yet)
    Success --> Complete: send success, then CAS lastVerified -> lastVerified + 1
    Hashing --> Failed: parse / format / missing item
    Verifying --> Failed: bad proof / missing data
    Hashing --> Cancelled: cancel()
    Verifying --> Cancelled: cancel()
    Ordering --> Cancelled: cancel() (eviction)
    Failed --> Complete: send failure
    Cancelled --> Complete: send CANCELLED or CANCELLED_INCOMPLETE on the cancelling thread
    Complete --> [*]: removed from its lane by the next admission
```

- Exactly one notification per session: the chain future completes once (normally, exceptionally, or by `cancel`),
  and `whenComplete` runs the result handler once (BN:verif/session/CompletableVerificationSession.java:140-146).
  A stage still running after a cancel has its result discarded.
- `cancel()` sets the shared flag after cancelling the chain (line 173); stages poll the flag.
- A new header from the publisher while the previous publisher session has not received its end-of-block cancels
  that session (`CANCELLED_INCOMPLETE`, logged only by the publisher manager:
  BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:557-559)
  and starts a new one (BN:verif/session/BlockSessionHandler.java:94-117).
- A non-start batch with no active publisher session is dropped silently (same method, line 107-116).
- A publisher session that fails by itself mid-block stays `latestPublisherSession` until the next admission; later
  batches of that block are offered to its dead deque.

### 3.4 Ordering guarantee and its holes

`lastVerifiedBlock` (one `AtomicLong`) has three writers:

1. `ResultOrderingManager.checkValidNextExpectedBlock`: if negative, CAS to the block that just reached ordering,
   before that block's notification is sent (BN:verif/session/ResultOrderingManager.java:59-68).
2. `SessionResultHandler.handleResult`: after sending, if `verified > lastVerified`, CAS `lastVerified -> lastVerified + 1`
   (not to the verified number) (BN:verif/session/SessionResultHandler.java:252-259).
3. `updateLastVerifiedBlock`: roll forward to the highest stored block from app state, at start and on every
   `StoredBlocksNotification` (BN:verif/VerificationServicePlugin.java:158, 207-234).

With defaults (`firstOrderedBlock=0`, `allSourcesRequireOrdering=true`):

- Normal case: N+1 is released only after N's `outbox.send` returned and the CAS ran; `outbox.send` only enqueues on
  the single-thread forwarder (BN:msg:537-565), which preserves submission order. So first-time successes are emitted
  in block order.
- `outbox.send` does not wait for ring space. The class comment in `VerificationOutbox` says it does; the forwarder's
  unbounded executor queue absorbs it.
- A result at or below `lastVerified + 1` is never held, and there is no per-block dedupe. A second session for a
  block that has already been released emits a second success, possibly after higher blocks (order N, N+1, N).
- Empty node: writer 1 runs before the send, so a later block can pass the ordering check and be sent first.
- With `allSourcesRequireOrdering=false` or blocks below `firstOrderedBlock`, writer 2 bumps `lastVerified` by one for
  a block that may be far ahead, so `lastVerified` no longer names a verified block.
- A failed or missing block N holds every later session in the 500 us poll loop until N arrives or the buffer is full
  and the policy evicts (`activeSessionsBufferSize=101`).

### 3.5 Eviction lock

`ActiveSessionsBuffer.admit` runs clear-completed, optional eviction, insertion under `evictionLock`
(BN:verif/session/ActiveSessionsBuffer.java:84-104). Called from the item-ring thread and the unvalidated-ring
thread. Eviction cancels inline, which sends the failure through the forwarder (non-blocking) and calls
`BadBlockDumper.attemptDump` with no items (no I/O). `activePublisherSession()` is lock-free and read after the lane
copy in `snapshot()`, so a session still receiving items is never selected. No lock other than `evictionLock` is
taken on this path, so no ordering problem.

### 3.6 Knobs (defaults)

| Knob | Default | Where |
|---|---|---|
| `verification.activeSessionsBufferSize` | 101 (min 13) | BN:verif/VerificationConfig.java:30 |
| `verification.recentlyVerifiedBlocksBufferSize` | 100 | :29 |
| `verification.firstOrderedBlock` | 0 | :31 |
| `verification.allSourcesRequireOrdering` | true | :32 |
| hasher poll | 200 us | BN:verif/hasher/BlockHasher.java:48 |
| ordering poll | 500 us | BN:verif/session/ResultOrderingManager.java:42 |
| `messaging.blockItemQueueSize` / `blockNotificationQueueSize` / `unvalidatedBlockQueueSize` | 512 / 32 / 32 | BN:block-node/facility-messaging/.../MessagingConfig.java:43-45 |
| `messaging.waitStrategy` | BLOCKING | :46 |

---

## 4. BN persistence: blocks-file-recent and blocks-file-historic

### 4.1 Recent tier

- One gating handler thread `MessageHandler:BlocksFilesRecent` runs `handleVerification`: write the block file in
  place (`Files.newOutputStream`, truncate), add to `availableBlocks`, tell app state, send `PersistedNotification`,
  then run retention on the same thread (BN:recent/BlockFileRecentPlugin.java:314-371, 434-454).
- There is no `handlePersisted` in this plugin at this HEAD. Retention is count based only:
  `excess = availableBlocks.size() - blockRetentionThreshold` (default 96,000), delete from `availableBlocks.min()`
  upward, at most 1,000 per run (lines 327-357). It does not look at what the historic tier has zipped.
- Readers (`block()`), any thread: check `availableBlocks`, then create a hard link under `links/` and read through
  it (BN:recent/BlockFileBlockAccessor.java). Delete during read is safe (the link keeps the inode). A rewrite of the
  same block truncates the shared inode under the reader (already reported by an earlier pass).
- `totalBytesStored` is incremented on every write, including a rewrite, without subtracting the old size.
- Success is reported after the stream is closed; there is no fsync (already reported).

### 4.2 Historic tier

Threads: gating handler thread `MessageHandler:Blocks Files Historic` (`handleVerification`), and the single
`FilesHistoricZipMove` executor thread (`BatchToZipFileMover.run`).

```mermaid
sequenceDiagram
    participant N as Notification thread (historic)
    participant Z as FilesHistoricZipMove thread
    participant FS as staging/ and zip dirs
    N->>FS: write staging file k in place (truncate), availableStagedBlocks.add(k)
    N->>N: attemptZipping(): batch [b, b+9999] fully staged and not in progress?
    N->>Z: submit BatchToZipFileMover(batch)
    Z->>FS: for each k: read raw staging bytes, CRC, write STORED zip entry (zipwork/)
    Z->>FS: delete old zip if any, hard-link new zip into place
    Z->>FS: delete staging files, availableStagedBlocks.remove(k)
    Z->>Z: availableBlocks.add(batch), totalZipFiles++, PersistedNotification(batchLast, HISTORY), cleanup()
```

Shared state: `availableStagedBlocks`, `availableBlocks` (concurrent range sets), `inProgressZipRanges` (deque;
check-then-add only on the notification thread, removed by the mover in `finally`), `totalZipFiles`,
`totalBytesStored` (atomics). No lock anywhere; the staging files themselves are the unguarded shared resource.

- The mover reads each staging file's raw compressed bytes with no validation and computes the CRC over whatever it
  read (BN:historic/BlockStagingFileAccessor.java `getBytesFromPath`, BN:historic/ZipBlockArchive.java:83-110).
- A second success notification for a block rewrites its staging file in place at any time
  (BN:historic/BlockFileHistoricPlugin.java:447-462); nothing checks whether the block is already staged, being
  zipped, or already in a zip.
- A staging file written after its batch was zipped is never zipped or deleted; `init` re-adds it on restart
  (lines 137-139). If a whole batch is re-staged, the batch is zipped again and `totalZipFiles` is incremented again
  (line 681), which inflates the retention count used by `cleanup()` when `blockRetentionThreshold > 0`.
- A batch that fails to zip is resubmitted on every later verification notification (lines 356-366, 498-508).
- Defaults: 10^4 blocks per zip, `blockRetentionThreshold=0` (keep all), `stagedBlockNotificationsEnabled=false`, so
  the historic tier emits one `PersistedNotification` per batch, for the batch's last block, source HISTORY
  (BN:historic/FilesHistoricConfig.java:36-41, plugin lines 684-688).

### 4.3 Who acks

`LiveStreamPublisherManager.handlePersisted` advances the ack watermark on any successful `PersistedNotification`
above the current watermark, whichever plugin sent it (lines 586-647 of the manager). The watermark is monotonic, so
duplicate or out-of-order persisted notifications do not regress it.

### 4.4 Accidental non-gating handlers on the notification ring

`BackfillPlugin` and `CloudStorageDownloadPlugin` implement both `BlockNotificationHandler` and
`ApplicationStateNotificationHandler` on one object and do not override `isGating()`, so they inherit `false` and
their block-notification registration is non-gating on the 32-slot ring
(BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:53, 201-202;
BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/CloudStorageDownloadPlugin.java:137-138).
The verification plugin documents this trap and avoids it with a separate handler object
(BN:verif/VerificationServicePlugin.java:86-91).

---

## 5. Failure-path summary

| Event | What happens |
|---|---|
| CN: exception after `pendingBlocks.poll()` in proof completion | block is out of the queue, writer never closed, count leaked; freeze waits the full 60 s; in gRPC modes the buffer block stays open |
| CN: `streamWrappedRecordBlocks` changes while a block is open | buffer block left open (false -> true) or block absent from the buffer (true -> false) |
| CN: BEHIND | signings cancelled, pending blocks stay unproven in the old manager |
| CN: CATASTROPHIC_FAILURE | open block to `.open.gz`, pending blocks to `.pnd.gz` + proof json, at most 10 s wait for the handle thread |
| BN: new header mid-session | old session cancelled (`CANCELLED_INCOMPLETE`, logged), new session started |
| BN: block N fails or is missing | later sessions poll at 2 kHz each until N verifies or they are evicted at 101 sessions |
| BN: duplicate success for a block | second verification notification, second in-place write in recent and in historic staging |
| BN: duplicate success after the batch is zipped | stray staging file, never cleaned |
| BN: duplicate success while the batch is being zipped | mover can store a partial staging file in the zip |

---

## 6. Addendum (second read-through): WRB writers, hand-off rules, verified interleavings

`CN:BRM` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/records/impl/BlockRecordManagerImpl.java`

### 6.1 Wrapped-record-block (WRB) writers share the same buffer but not the same completion rules

When `blockStream.streamWrappedRecordBlocks=true` (default `false`, network property, but cached once in the record
manager constructor at CN:BRM:305) every closed record block is forwarded as a block to `BlockBufferService` through a
fresh `GrpcBlockItemWriter` (CN:BRM:876-893).

| Aspect | TSS block stream (BSM) | WRB (BRM) |
|---|---|---|
| Open + content | FJP SequentialTask (CN:BSM:1749-1753) | handle thread (CN:BRM:882-885) |
| Proof + close | common pool, `synchronized(this)`, FIFO queue (CN:BSM:1436-1474) | common pool `thenAcceptAsync`, per-block, no lock, no queue (CN:BRM:919-924, 965-988) |
| Order of `closeBlock` calls into the buffer | block order | completion order of independent RSA futures; N+1 may close before N |
| Rescue of an unsigned block | signature of any later block proves it indirectly | none: one future per block, failure only logs (CN:BRM:925-936) |
| Signer not ready | block is not closed at all (`shouldCloseBlock`, CN:BSM:1600-1602) | `sign` throws, converted to failed futures (CN:BRM:950-962; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/tss/DualBlockHashSigner.java:60-63); buffer block stays open |
| Freeze wait | `pendingBlockProofsFuture` | `noOpenWrbWritersFuture`; a stuck writer holds it for the full `hedera.nowFrozenWriteTimeout` (60 s) (CN:BRM:446-462, CN:Hedera:1812-1817) |

The streaming worker cannot pass an open block (see cn-streaming-connection.md), so one WRB that never gets its
signature list stops the node's stream at that block until restart.

`FileAndGrpcBlockItemWriter` reads `streamToBlockNodes && !streamWrappedRecordBlocks` live on every call
(CN:streaming/FileAndGrpcBlockItemWriter.java:45-75) while the record manager uses the value cached at construction.
The two sides therefore disagree from the moment the network property changes until the node restarts:

| Live change | Block-stream leg (live read) | WRB leg (cached) | Buffer effect until restart |
|---|---|---|---|
| false -> true | stops forwarding at once, mid-block | still off | open block N never gets more items or a close; pending blocks never get their proof or close; nothing new is streamed |
| true -> false | starts forwarding at once; items for the block that was open are dropped (`addItem` on absent state returns, CN:streaming/BlockBufferService.java:393-396) | still on | two producers `openBlock`/`closeBlock` into one buffer keyed only by block number |

### 6.2 Interleavings checked and found safe (CN)

- Two signature callbacks (N, N+1) on the common pool: both take the monitor; whichever runs first drains every
  pending block up to its own number in queue order; the other finds its hash absent and returns (CN:BSM:1443-1452).
- Handle thread `addPendingBlock` (tail add, `pendingBlockProofsFutureLock` only) during a drain on the common pool:
  the drain only polls blocks `<= signed number`; the stream passed to the state-proof generator is weakly consistent
  but a block added later is never needed for an earlier proof.
- `SequentialTask` reads the manager's `writer` field at run time (CN:BSM:1749-1753). The handle thread sets
  `writer = null` only after `worker.sync()` joined the last task (CN:BSM:1056-1076), and assigns the next writer
  before the next header task is submitted (CN:BSM:691, 743-744).
- Fatal flush on the status thread: `worker.sync()` outside the monitor, pending drain inside it (CN:BSM:2038-2079).
  `writer`/`worker`/`blockNumber` are plain fields read on the status thread; visibility relies on the volatile
  `roundInProgress` write at the end of the previous `endRound`.

### 6.3 Interleavings checked and found safe (BN verification)

- Exactly one notification per session: `cancel(true)` on the chain future and normal completion are mutually
  exclusive; `whenComplete` runs the handler once (BN:verif/session/CompletableVerificationSession.java:140-146,
  163-182).
- Two sessions for the same block N released together: both send success (duplicate), both try
  `CAS(lastVerified -> lastVerified + 1)`; one fails and logs; `lastVerified` is not advanced twice
  (BN:verif/session/SessionResultHandler.java:252-259).
- Notification order = order of `outbox.send` calls, because every send is a task on the single `messageForwarder`
  thread (BN:msg:537-565). A blocked ring blocks that one thread, never the caller.
- `evictionLock` is the only lock on the admission path and is never held while waiting on the ring.
- Gating handlers registered after disruptor start begin at the cursor (`addGatingSequences`), non-gating ones are
  set to the cursor explicitly (BN:msg:997-1005).

### 6.4 Interleavings that are not safe (reported as findings)

1. CN proof loop polls before it writes; any exception other than the caught `IllegalStateException` strands the
   polled block (CN:BSM:1473-1533).
2. CN indirect-proof failure path drops the block without closing it in the buffer (CN:BSM:1495-1509,
   `flushIncompleteBlock` in CN:streaming/GrpcBlockItemWriter.java:164-193 does not close).
3. CN WRB completion has no ordering and no rescue (6.1).
4. CN live/cached read of `streamWrappedRecordBlocks` (6.1).
5. BN historic mover reads staging files that the notification thread can truncate and rewrite at the same time
   (BN:historic/BlockFileHistoricPlugin.java:447-462 vs 609 and BN:historic/BlockStagingFileAccessor.java
   `getBytesFromPath`).
6. BN first-block race while `lastVerifiedBlock < 0` (BN:verif/session/ResultOrderingManager.java:59-68 runs before
   the send at BN:verif/session/SessionResultHandler.java:249).
7. BN publisher batches of a block whose header batch was rejected are appended to an older unfinished publisher
   session (BN:verif/VerificationServicePlugin.java:353-372 with BN:verif/session/BlockSessionHandler.java:94-117).
8. BN BackfillPlugin / CloudStorageDownloadPlugin are non-gating on the 32-slot notification ring (4.4) and read
   ring slots with two unsynchronised getter calls (BN:msg:733-737).
9. BN ordering and hashing waits are sleep-polls (500 us / 200 us) with no wake-up.
