# BN internal path: messaging -> verification -> persistence -> acknowledgement

Scope: what happens to a published block inside the Block Node after the publisher plugin has accepted it, up to the
`BlockAcknowledgement` written back to consensus nodes. BN HEAD 232ca055, CN HEAD 5c0d5a8c. Everything below was read
from production sources (`src/main`). Paths are relative to the repo root; `BN:` = hiero-block-node, `CN:` =
hiero-consensus-node. Abbreviations used for long paths:

| Short | Path |
|---|---|
| `MSG` | `BN:block-node/facility-messaging/src/main/java/org/hiero/block/node/messaging` |
| `VER` | `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification` |
| `REC` | `BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent` |
| `HIS` | `BN:block-node/blocks-file-historic/src/main/java/org/hiero/block/node/blocks/files/historic` |
| `PUB` | `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher` |
| `SPI` | `BN:block-node/spi-plugins/src/main/java/org/hiero/block/node/spi` |
| `APP` | `BN:block-node/app/src/main/java/org/hiero/block/node/app` |
| `ASF` | `BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state` |

---

## 1. One-paragraph answer to the central question

A `BlockAcknowledgement(N)` means: *some* block provider plugin reported `PersistedNotification(N, succeeded=true)`
after the verification plugin reported the block verified, and the publisher manager knows of no in-flight/resend
block at or below N. It does **not** mean fsync-durable, does **not** mean replicated, and does not identify *which*
tier stored the block. In the default plugin profile the provider is `blocks-file-recent`, whose "persisted" is
"`OutputStream.close()` returned on a file opened directly at its final path" (`REC/BlockFileRecentPlugin.java:434-448`).
There is no `FileChannel.force`, no temp-file + atomic rename, and no directory sync anywhere in the BN block
persistence code (the only `ATOMIC_MOVE` in `block-node/*/src/main` is the app-state JSON file,
`ASF/ApplicationStateFacilityPlugin.java:656`). So:

- BN **process** crash after the ack: block survives (page cache), unless the crash hit *during* the write of a later
  block, in which case that later (unacked) block is left truncated at its final path and is treated as stored on
  restart (see section 7.1).
- BN **host/kernel/power** crash after the ack: the acked block (and any block written in the last dirty-page flush
  interval, typically up to ~30 s) may be zero-length/truncated on disk. On restart it is listed as available purely
  from its file name. The CN (default `minAcksRequiredPerBlock=1`, `ackedBlocksToRetain=10`,
  `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockBufferConfig.java:60-62`) has pruned or
  will prune it from its buffer; it ignores `block_root_hash` in the ack entirely.

---

## 2. Components and responsibilities

| Component | Role | Key file |
|---|---|---|
| `LiveStreamPublisherManager.MessagingForwarderTask` | single forwarder; pushes item batches of the one "current" block into the item ring; holds the proof back until `EndOfBlock` was received | `PUB/LiveStreamPublisherManager.java:1504-1639` |
| `BlockMessagingFacilityImpl` | three LMAX Disruptor rings + per-handler platform threads + one "messageForwarder" executor | `MSG/BlockMessagingFacilityImpl.java` |
| `VerificationServicePlugin` | gating item-ring consumer; starts a session per block, hashes, verifies proof(s), orders successes, emits `VerificationNotification` | `VER/VerificationServicePlugin.java` |
| `BlockFileRecentPlugin` | notification-ring consumer; writes each verified block to `files.recent.liveRootPath`, emits `PersistedNotification` (priority 2000, carries root hash) | `REC/BlockFileRecentPlugin.java` |
| `BlockFileHistoricPlugin` | notification-ring consumer; writes each verified block a second time to `historic/staging`, zips batches of 10^4 in background, emits `PersistedNotification` (priority 1000) only on failure or per zip batch | `HIS/BlockFileHistoricPlugin.java` |
| Cloud plugins (optional profiles) | `cloud-storage-expanded` (priority 0) and `cloud-storage-archive` (1000) also emit `PersistedNotification` | `BN:block-node/cloud-storage-expanded/.../ExpandedCloudStoragePlugin.java:447-509` |
| `LiveStreamPublisherManager` | notification-ring consumer; turns `PersistedNotification` into acks for *all* connected publishers, turns failed `VerificationNotification` into resend/EndOfStream | `PUB/LiveStreamPublisherManager.java:478-656` |
| `ApplicationStateFacilityPlugin` | union of provider block ranges -> `storedBlocks`; TSS data; publishes StoredBlocks/AvailableBlocks/TssData notifications on the same notification ring | `ASF/ApplicationStateFacilityPlugin.java:471-563` |
| `BlockStreamSubscriberSession.LiveBlockHandler` | non-gating item-ring consumer; streams *unverified* live items to subscribers | `BN:block-node/stream-subscriber/.../BlockStreamSubscriberSession.java:700-741` |

Default helm profile (`BN:charts/block-node-server/values.yaml:115`): backfill, block-access-service,
block-verification, blocks-file-historic, blocks-file-recent, facility-app-state, facility-messaging, health,
roster-bootstrap-rsa, roster-bootstrap-tss, server-status, stream-publisher, stream-subscriber. Cloud plugins only in
`plugin-profile-all.yaml` / `plugin-profile-rfh.yaml`. Heap: `-Xms10G -Xmx10G` (`values.yaml:208`).

---

## 3. Messaging facility

### 3.1 Rings

| Ring | Event | Size (default) | Producer | Publish call | Consumers |
|---|---|---|---|---|---|
| block items | `BlockItems` batch | `messaging.blockItemQueueSize=512` | SINGLE | `sendBlockItems` -> `ringBuffer.publishEvent` on the caller thread (`MSG/BlockMessagingFacilityImpl.java:414-415`), blocks when full | verification (gating); each live subscriber (non-gating) |
| notifications | `VerificationNotification`, `PersistedNotification`, NewestBlockKnownToNetwork, NextExpectedPublisherBlock, PublisherStatusUpdate, TssData, AddressBookHistory, StoredBlocks, AvailableBlocks | `messaging.blockNotificationQueueSize=32` | SINGLE (the `messageForwarder` thread) | every `sendXxx` goes through `forward()` = `messageForwarder.submit(...)` (`:537-546`); the runnable then calls `publishEvent` | all `BlockNotificationHandler`s and `ApplicationStateNotificationHandler`s |
| unvalidated blocks | `BackfilledBlockNotification` (whole block) | `messaging.unvalidatedBlockQueueSize=32` | MULTI | direct `publishEvent` on caller thread (`:591-595`) | verification |

Config: `MSG/MessagingConfig.java:43-47`. Wait strategy `BLOCKING` (default), `PHASED_BACKOFF`, `SLEEPING`
(`MSG/MessagingWaitStrategy.java`). Helm overrides: nano 128/16/16, mini 512/32/32, mid-size 1024/64/64, rfh
256/256/256 (`BN:charts/block-node-server/values-overrides/*.yaml`).

### 3.2 Threading

- One **platform daemon thread per registered handler per ring** (`registerHandler`, `:976-1013`), named
  `MessageHandler:<name>`. Each wraps a `BatchEventProcessor`.
- One **`messageForwarder`** platform thread: `ThreadPoolExecutor(1,1, LinkedBlockingQueue)` with an **unbounded** queue
  (`APP/DefaultThreadPoolManager.java:97`). It is the sole producer of the notification ring. Senders of notifications
  never block; the forwarder blocks in `publishEvent` when the 32-slot ring is full.
- `cpuIntensiveHandler` argument is ignored everywhere.

### 3.3 Gating / slow-consumer policy

- `GatingHandler.isGating()` defaults to `true` (`SPI/blockmessaging/GatingHandler.java`). Gating handlers'
  sequences are added to the ring's gating set: the producer cannot lap them, i.e. **the slowest gating handler
  bounds the whole ring**.
- `BlockNotificationHandler` has no non-gating variant in use: every notification handler is gating. Registered on the
  notification ring in the default profile: files-recent, files-historic, backfill (twice), app-state,
  verification (two registrations: block-notification + app-state handler), publisher manager; in other profiles
  also cloud-storage-archive, cloud-storage-expanded, cloud-storage-download and state-management
  (grep `registerBlockNotificationHandler` under `block-node/*/src/main`).
- `NoBackPressureBlockItemHandler` (subscribers): non-gating; starts at ring cursor; drops batches until the first
  `isStartOfNewBlock`; evicted via `onTooFarBehindError()` when more than 80% of the ring behind (`:480-486`).
- Handler exceptions: `LoggingExceptionHandler` logs ERROR, increments `messaging_handler_failures`, and **skips the
  message** (`:1083-1123`). There is no retry and no health signal.

### 3.4 Back-pressure reality (important)

```
publisher onNext -> per-block deque -> MessagingForwarderTask -> [item ring 512] -> verification.handleBlockItemsReceived
                                                                                     (only offers to an unbounded
                                                                                      ConcurrentLinkedDeque: never blocks)
verification session (virtual thread) -> outbox.send -> forward() [UNBOUNDED executor queue, never blocks]
                                       -> messageForwarder thread -> [notification ring 32] -> handlers (all gating)
```

Consequences:
1. The item ring practically never fills, because its only gating consumer does O(1) work per batch
   (`VER/session/BlockSessionHandler.java:113-136`).
2. A slow or stuck notification handler fills the 32-slot ring, which blocks the forwarder thread, which lets the
   unbounded executor queue grow. Each queued `VerificationNotification` pins a whole `BlockUnparsed`
   (up to `server.maxMessageSizeBytes = 131_072_000` bytes, `BN:block-node/app-config/.../ServerConfig.java:40`).
3. The comment in `VER/VerificationOutbox.java:12-17` ("when messaging has no room for it, the send waits and every
   later block waits in the ordering stage") is not what the code does: `sendBlockVerification` returns immediately
   (`MSG/BlockMessagingFacilityImpl.java:552-565`), so `lastVerifiedBlock` keeps advancing and nothing upstream slows
   down. The only limiter is the CN's own unacked-buffer saturation.
4. Roughly 4-6 notification-ring events are produced per live block (verification, persisted from recent,
   StoredBlocks + AvailableBlocks updates from app-state because the range end changes per block
   (`ASF/ApplicationStateFacilityPlugin.java:538-563`), NextExpectedPublisherBlock), so a 32-slot ring holds about
   6-8 blocks of slack: a handler stuck for roughly 12-16 s at 2 s blocks stops acknowledgements for every CN.

---

## 4. Verification plugin

### 4.1 Ingress

- Live: `handleBlockItemsReceived` (`VER/VerificationServicePlugin.java:255-268`), source `PUBLISHER`, on the
  verification item-ring thread.
- Backfill / cloud download: `handleBackfilled` (`:283-306`) on the separate unvalidated-ring thread; whole block.
- `validateAndProcess` (`:356-376`): on start-of-block, first item must be a `BlockHeader` whose `number` equals
  `BlockItems.blockNumber` and whose `hashAlgorithm == SHA2_256`; otherwise an immediate failure notification
  (`MISSING_MANDATORY_ITEM` / `UNSUPPORTED_STREAM_FORMAT`) and no session.

### 4.2 Session pipeline (per block)

`VER/session/CompletableVerificationSession.java:134-168`:

```
CompletableFuture.supplyAsync(BlockHasher, virtual-thread executor)
   .thenApply(BlockVerifier)
   .thenApply(ResultOrderingManager)
   .whenComplete(SessionResultHandler)
```

All four stages run on one virtual thread per session (`VerificationSession` executor,
`VER/VerificationServicePlugin.java:108-110`); a cancelled session's result handler runs on the cancelling thread.

1. **BlockHasher** (`VER/hasher/BlockHasher.java:176-214`): polls the session's `ConcurrentLinkedDeque<BlockItems>`,
   parking 200 us when empty (`:48,182`); streams SHA-256 leaf hashes into per-category tree hashers (input, output,
   consensus headers, state changes, trace data, 8 extension subtrees); accumulates *all* items in memory
   (`accumulatedBlockItems`) to build the `BlockUnparsed` handed to persistence. Unknown item fields are handled by
   the mod-20 forward-compat rule (`:334-388`). On end-of-block requires header + footer + >= 1 proof, three 32-byte
   footer hashes, then computes the root (`:414-477`). No timeout: an incomplete live block is ended only by a new
   block start (supersede) or by the publisher plugin's stall handling.
   - Side effect before verification: for block 0, when no TSS data is present, a `LedgerIdPublication` transaction
     found in the block is installed as the node's TSS data and persisted (`:268-275`,
     `VER/VerificationDataProvider.java:136-163`).
2. **BlockVerifier** (`VER/verifier/BlockVerifier.java:60-136`): builds one verifier per *recognised* proof
   (unrecognised proof kinds are skipped with a WARNING); zero verifiers => `MISSING_MANDATORY_ITEM`; **every**
   verifier must pass.
   - `signedBlockProof` -> `TSSVerifier` (`VER/verifier/TSSVerifier.java:70-108`): `TSS.verifyTSS(ledgerId,
     signature, rootHash)` through a **single process-wide fair `ReentrantLock`**
     (`VER/NativeVerificationLibrary.java:44,84-91`); `ledgerId` from the current `TssData` (app-state: bootstrap file
     / roster-bootstrap-tss plugin / block-0 publication); no TSS data => `MISSING_VERIFICATION_DATA`.
   - `signedRecordFileProof` -> `RSAProofVerifier` (`VER/verifier/RSAProofVerifier.java:112-235`): keys from the
     address-book era covering the block number (open-ended last era, `ASF/AddressBookHistoryLookup.java:63-75`);
     signatures from unknown node ids are skipped; any *present* signature from a known node that fails => reject;
     **accepts when `validCount > 0`** (`:211`), i.e. one valid RSA signature, no stake/1/3 threshold (todo 2808).
   - `blockStateProof` -> `StateProofVerifier`: reconstructs the signed block root from merkle paths, requires a
     leaf matching the computed root hash, then TSS-verifies.
   - There is no restriction of proof kind by source or block number, and no check that
     `footer.previousBlockRootHash` equals the root hash of the block the BN stored as N-1.
3. **ResultOrderingManager** (`VER/session/ResultOrderingManager.java:45-61`, rules in
   `VER/session/OrderingRules.java:97-106`): a success waits (500 us park loop) while
   `subjectToOrdering && lastVerified >= 0 && block >= firstOrderedBlock && block > lastVerified + 1`. Failures are
   never ordered. At a cold start (`lastVerified < 0`) the first success adopts its own number as `lastVerified`.
4. **SessionResultHandler** (`VER/session/SessionResultHandler.java:115-294`): success => `outbox.send(success)`,
   add to `recentlyVerifiedBlocks` (100), CAS `lastVerified -> lastVerified + 1`. Failure => failure notification;
   it is flagged *informational* when the block number is in `recentlyVerifiedBlocks`.

`lastVerifiedBlock` is initialised from the end of the last stored range (`VER/VerificationServicePlugin.java:158,
219-234`) and rolled forward on `StoredBlocksNotification`.

### 4.3 Active sessions buffer and eviction

`VER/session/ActiveSessionsBuffer.java:101-121`, policy `VER/session/OrderAwareEvictionPolicy.java`:
limit `verification.activeSessionsBufferSize=101` across a high-priority lane (publisher) and a low-priority lane
(everything else). An admission never waits: it clears completed sessions, and if still full evicts one
(stuck-highest first; then low priority; then the high-priority session at position `max(3, limit/11)` = 9th from
the top). The session still receiving its block is never evicted. An evicted session reports `CANCELLED`, which the
publisher manager turns into a scheduled resend (`PUB/LiveStreamPublisherManager.java:554-556`). Overload is
therefore converted into "ask the CN to send the block again", not into back-pressure.

### 4.4 Session state machine

```mermaid
stateDiagram-v2
    [*] --> Hashing: start-of-block batch (session started + admitted)
    Hashing --> Hashing: more batches (deque poll / 200us park)
    Hashing --> Failed: parse error, duplicate/missing mandatory item, bad footer hash size, unsupported item
    Hashing --> Cancelled: superseded by next block start (CANCELLED_INCOMPLETE) / plugin stop
    Hashing --> Verifying: end-of-block batch -> root hash computed
    Verifying --> Failed: BAD_BLOCK_PROOF / MISSING_VERIFICATION_DATA / no recognised proof
    Verifying --> Ordering: all recognised proofs pass
    Ordering --> Ordering: block > lastVerified+1 (500us park)
    Ordering --> Cancelled: evicted from full buffer (CANCELLED)
    Ordering --> Succeeded: block <= lastVerified+1
    Succeeded --> [*]: VerificationNotification(success, block, rootHash); lastVerified++
    Failed --> [*]: VerificationNotification(failure, type, informational?)
    Cancelled --> [*]: VerificationNotification(failure CANCELLED|CANCELLED_INCOMPLETE)
```

### 4.5 Verification config (`VER/VerificationConfig.java:37-43`)

| Key | Default | Meaning |
|---|---|---|
| `verification.recentlyVerifiedBlocksBufferSize` | 100 | window for "informational" failures (no resend) |
| `verification.activeSessionsBufferSize` | 101 (min 13) | max concurrent sessions, both lanes |
| `verification.firstOrderedBlock` | 0 | blocks below are released unordered |
| `verification.allSourcesRequireOrdering` | true | backfill/cloud successes also wait for order (rfh override: false) |
| `verification.dumpEnabled` / `dumpDirectoryPath` / `dumpRetentionDays` | false / `/opt/hiero/block-node/verification/dumps` / 7 | bad-block dumps |

---

## 5. Persistence

### 5.1 blocks-file-recent (the tier whose notification produces the ack by default)

`handleVerification` runs on the plugin's own notification thread (`REC/BlockFileRecentPlugin.java:314-371`):

1. `writeBlockToLivePath` (`:381-416`): checks first item is a header whose number matches; computes final path
   `liveRootPath/<nested digits>/<number>.blk.zstd`; `Files.createDirectories`; then
   `writeBlockOrFail` (`:434-454`): `Files.newOutputStream(finalPath)` (CREATE + TRUNCATE_EXISTING, same inode if the
   file exists) -> zstd -> `BufferedOutputStream(16384)` -> protobuf write -> flush -> close. **No fsync, no temp
   file, no rename, no cleanup of a partial file on `IOException`.**
2. On success: `availableBlocks.add`, `applicationStateFacility.addAvailableBlockRange`, then
   `sendBlockPersisted(PersistedNotification(N, true, 2000, source, rootHash))`. On any failure:
   `PersistedNotification(N, false, 2000, source, EMPTY)`.
3. Retention on the same thread, after every successful verification: if `availableBlocks.size() >
   blockRetentionThreshold` delete up to 1000 lowest blocks (`:327-358`).

Startup (`init`, `:158-198`): deletes the `links` directory, then walks `liveRootPath` and adds **every file whose
name ends in `.blk.zstd`** to `availableBlocks` (`:551-573`). No size check, no decompression, no parse, no hash.
Reads go through a hard link to the block file (`REC/BlockFileBlockAccessor.java:63`).

Config (`REC/FilesRecentConfig.java:24-27`): `files.recent.liveRootPath=/opt/hiero/block-node/data/live`,
`compression=ZSTD`, `maxFilesPerDir=3`, `blockRetentionThreshold=96_000` (0 = keep forever).

The class javadoc (`:55-85`) still describes an "unverified" directory with move-on-verify; no such code exists.

### 5.2 blocks-file-historic

`handleVerification` (`HIS/BlockFileHistoricPlugin.java:352-363`): on success writes the same block again
(second protobuf serialisation + second zstd compression) to `rootPath/staging/...` with the same
no-fsync/no-atomic pattern (`:447-462`); `PersistedNotification(false)` on any failure; `PersistedNotification(true)`
per block only if `files.historic.stagedBlockNotificationsEnabled=true` (default false). Then `attemptZipping`:
when a full aligned batch of `10^powersOfTenPerZipFileContents` (default 10^4) staged blocks exists, a background
single-thread executor builds the zip in `zipwork/` (STORED, no fsync, `HIS/ZipBlockArchive.java:83-118`),
hard-links it into place, deletes the work file, **deletes the staging files** (`:645-671`), then sends
`PersistedNotification(lastBlockOfBatch, true, 1000, HISTORY)` and runs retention.

Config (`HIS/FilesHistoricConfig.java:36-41`): `rootPath=/opt/hiero/block-node/data/historic`, `compression=ZSTD`,
`powersOfTenPerZipFileContents=4`, `blockRetentionThreshold=0`, `maxFilesPerDir=3`,
`stagedBlockNotificationsEnabled=false`.

### 5.3 What "persisted" means per provider

| Provider | priority | success notification | failure notification | root hash in notification |
|---|---|---|---|---|
| files-recent | 2000 | per block after close() | per block | yes |
| files-historic | 1000 | per zip batch (source HISTORY) or per staged block if enabled | per block (staging) | no |
| cloud-storage-expanded | 0 | per block after upload | after retries exhausted / evicted from retry buffer | no |
| cloud-storage-archive | 1000 | per upload task | per upload task | no |

---

## 6. Acknowledgement

### 6.1 `LiveStreamPublisherManager.handlePersisted` (`PUB/LiveStreamPublisherManager.java:586-656`)

Runs on the publisher manager's notification thread. The notification's `blockProviderPriority` is never read.

Success, for block `B`:
1. `checkForStalledHandlers(B)`; if `B > lastPersisted` add to `persistedAheadOfAck`; `blocksToResend.remove(B)`.
2. If `B > lastPersisted`: prune resend entries older than `producer.staleResendPruneBuffer=100`;
   `ack = correctForResendAndStreaming(B)` = `min(B, lowest in-flight queued block - 1, lowest active/scheduled
   resend - 1)` (`:715-728`); if `ack > lastPersisted`: set `latestAckedBlock(ack, rootHash if ack == B else EMPTY)`,
   `lastPersisted = ack`, and `handlers.values().parallelStream().forEach(h -> h.sendAcknowledgement(ack, hash))`
   - a blocking fork/join on the common pool; the notification thread is held until every handler's
   `replies.onNext` returns (`PUB/PublisherHandler.java:299-335, 778-805`).
3. `ensureNextGreaterThanPersisted(B)`.

Failure with `blockSource == PUBLISHER` (from **any** provider): `endAllHandlersAndClearTracking(B,
PERSISTENCE_FAILED)` (`:649-650, 673-700`): every publisher gets `EndOfStream(PERSISTENCE_FAILED)`, all tracking maps
are cleared, `nextUnstreamedBlockNumber = B`. The plugin is not marked unhealthy (todo 2240/2236).

Acks are cumulative high-watermarks and are broadcast to every connected publisher, including `AcknowledgeOnly`
observers. `SKIP_AND_ACK` (duplicate header within `producer.duplicateBlockSkipWindow=5` of `lastPersisted`) and
`AcknowledgeOnly` send `ack(lastPersisted)` immediately (`PUB/PublisherHandler.java:1111-1133, 484-520`).

On startup `lastPersistedBlockNumber = storedBlocks.getLast().rangeEnd()` (`:905-915`), i.e. derived from file
names found on disk (section 5.1).

### 6.2 `handleVerification` (failures only, `:478-561`)

Only handled when `source == PUBLISHER && lastPersisted < block < nextUnstreamed`.

| FailureType | Resend scheduled | Streams |
|---|---|---|
| `BAD_BLOCK_PROOF` | yes (unless informational) | supplier only: `EndOfStream(BAD_BLOCK_PROOF)` |
| `UNABLE_TO_PARSE`, `MISSING_MANDATORY_FIELD`, `MISSING_MANDATORY_ITEM`, `UNSUPPORTED_STREAM_FORMAT` | yes | none ended |
| `MISSING_VERIFICATION_DATA`, `UNKNOWN_ERROR`, `UNRECOGNIZED_PROOF_TYPE`, `UNSUPPORTED_HAPI_VERSION`, `UNSUPPORTED_ITEM_TYPE` | no | all ended with `ERROR`, tracking cleared |
| `CANCELLED` | yes | none ended |
| `CANCELLED_INCOMPLETE` | no | none |

### 6.3 End-to-end sequence (happy path, default profile)

```mermaid
sequenceDiagram
    participant CN
    participant PH as PublisherHandler
    participant FWD as MessagingForwarderTask
    participant IR as item ring (512)
    participant V as Verification session (vthread)
    participant MF as messageForwarder (unbounded queue)
    participant NR as notification ring (32)
    participant R as files-recent thread
    participant H as files-historic thread
    participant PM as PublisherManager notif thread
    CN->>PH: BlockItems(header..), ..., BlockItems(..proof), EndOfBlock(N)
    PH->>FWD: per-block deque
    FWD->>IR: batches (proof withheld until EndOfBlock seen)
    IR-->>V: offer to session deque (hash while streaming)
    Note over IR: same batches go to live subscribers, unverified
    FWD->>IR: proof batch (isEndOfBlock=true)
    V->>V: root hash, verify proof(s) (global TSS lock), wait for order
    V->>MF: VerificationNotification(success, block N)  (returns at once)
    MF->>NR: publish
    NR-->>R: handleVerification -> zstd write to final path (no fsync)
    NR-->>H: handleVerification -> second zstd write to staging (no fsync)
    R->>MF: PersistedNotification(N, true, 2000, hash)
    MF->>NR: publish
    NR-->>PM: handlePersisted -> correctForResendAndStreaming
    PM->>CN: BlockAcknowledgement(N, rootHash) to all handlers (parallelStream)
    Note over CN: acknowledgeBlock: watermark=N; root hash ignored; prune after 10 more acked blocks
```

---

## 7. Failure paths

### 7.1 Crash / shutdown

- There is no JVM shutdown hook in `block-node/*/src/main` (grep `addShutdownHook`: none); `BlockNodeApp.shutdown`
  is only reached through `HealthFacility.shutdown` callers. A SIGTERM (pod restart, rolling upgrade) therefore ends
  the JVM without stopping plugins. When shutdown *is* called, messaging `stop()` interrupts handler threads
  (`MSG/BlockMessagingFacilityImpl.java:905-961`); the write uses an interruptible channel stream.
- Either way a write in progress leaves a **partial `.blk.zstd` at the final path**. On restart it is counted as
  stored (5.1), `lastPersisted` and `lastVerified` start at it, the handshake/`SKIP_AND_ACK` path acknowledges it to
  the first CN that offers it, backfill sees no gap, and `block()` hands out an accessor whose `blockBytes` returns
  the truncated bytes (ZSTD_PROTOBUF format is passed through unvalidated) or null. The historic staging copy has
  the same exposure and later gets baked into a zip.
- Power/kernel crash: any block acked within the OS write-back window can be lost or truncated; same restart
  behaviour.

### 7.2 Persistence failure (disk full, I/O error)

- files-recent: partial file stays at the final path; `PersistedNotification(false)` -> every publisher gets
  `EndOfStream(PERSISTENCE_FAILED)`; verification's `recentlyVerifiedBlocks` drops the block
  (`VER/VerificationServicePlugin.java:323-331`). CNs reconnect and resend N; the loop repeats per attempt. The BN
  keeps accepting connections and never reports unhealthy.
- files-historic staging or a cloud plugin fails while files-recent succeeded: block N is acked (recent) **and**
  all publishers are disconnected with `PERSISTENCE_FAILED` (historic/cloud), in either order.
- files-recent fails while a cloud plugin succeeded: block N is acked (cloud success) and publishers are
  disconnected (recent failure).

### 7.3 Verification failure after items were forwarded

- Items (including the bad proof) were already published on the item ring; live subscribers have been sent the
  whole block and a `BlockEnd`. There is no retraction message. When the block is later resent and verified, the
  subscriber session skips it because `blockNumber < nextBlockToSend`
  (`BN:block-node/stream-subscriber/.../BlockStreamSubscriberSession.java:707-709`).
- Sessions for N+1.. sit in the ordering stage until N is resent and verified; no acks meanwhile. If more than 101
  sessions pile up the highest stuck ones are evicted and scheduled for resend too.

### 7.4 Slow verification / late proof

- No per-session timeout. The publisher plugin's stall logic (`producer.MaxFutureBlocksBeforeStalled=3`) is what
  ends a block whose proof never arrives; a new header supersedes the active session (`CANCELLED_INCOMPLETE`).
- TSS verifications of live blocks queue FIFO behind backfill/cloud sessions on the single fair lock.

### 7.5 Slow / stuck notification handler

- Any gating handler stuck => ring full after ~32 events => forwarder blocked => no `VerificationNotification`
  reaches files-recent, no `PersistedNotification` reaches the publisher manager => **acks stop for all CNs** while
  the publisher keeps accepting blocks and verification keeps succeeding; whole blocks accumulate in the unbounded
  forwarder queue. Stall vectors: synchronous disk writes in recent/historic handlers, retention deleting up to 1000
  files inline, ack fan-out blocked on one publisher socket (HTTP/2 `flowControlTimeout=10_000 ms`,
  `BN:block-node/app-config/.../WebServerHttp2Config.java:26`), any future plugin.
- A handler that throws loses that one notification silently (3.3). files-recent catches `RuntimeException` itself
  (`REC/BlockFileRecentPlugin.java:367-370`) but not `Error` (e.g. `OutOfMemoryError` while serialising/compressing a
  large block), which reaches the ring's exception handler and is skipped. A lost `VerificationNotification` in
  files-recent means block N is never written and never acked, yet `lastVerified` already advanced; later blocks are
  written and the ack clamp (`correctForResendAndStreaming`) does not know about N, so N+1's persisted notification
  acks through N+1.

---

## 8. Invariants the code relies on (and where they are not enforced)

1. "Persisted implies readable later": relies on the OS and on no crash during write; not enforced (no fsync, no
   atomic rename, no startup validation).
2. "A file named `<N>.blk.zstd` is block N, complete and verified": relied on at startup; not enforced.
3. "Successes reach persistence in block order": enforced by the ordering stage for PUBLISHER; for other sources
   only when `allSourcesRequireOrdering=true`.
4. "An ack for N means every block <= N is stored": enforced only against gaps the publisher manager itself knows
   (in-flight queue, resend sets); the code comment at `PUB/LiveStreamPublisherManager.java:724-727` says so.
5. "Only one provider's verdict matters": not true; any provider success acks and any provider failure for a
   PUBLISHER block disconnects everyone.
6. "Notification senders are back-pressured by the ring": not true since the forwarder executor was introduced.
7. "A block that verified is the canonical block N": depends on proof policy; the RSA path accepts one signature and
   there is no previous-hash linkage check against the stored chain.

---

## 9. Metrics worth alerting on (existing)

`messaging_notification_queue_percent_used`, `messaging_item_queue_percent_used`, `messaging_handler_failures`
(`MSG/BlockMessagingFacilityImpl.java:110-131`); verification active sessions / evictions / superseded
(`VER/metrics/SessionHandlerMetrics.java`); `files_recent_persistence_time_latency_ns`
(`REC/BlockFileRecentPlugin.java:107-110`); publisher `latestBlockNumberAcknowledged`. Missing: forwarder queue
depth, verify-to-ack latency histogram, fsync latency (no fsync), startup integrity results.
