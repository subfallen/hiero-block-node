# Gap map: optional BN plugins on the notification / ack path

Scope: three BN areas no earlier map covered, all of which sit on the 32-slot notification ring that also carries
the `PersistedNotification` that produces `BlockAcknowledgement` to consensus nodes.

- (A) `state-management-hashgraph` (live state, beta)
- (B) `cloud-storage-expanded` and `cloud-storage-archive` (S3 uploaders that emit `PersistedNotification`)
- (C) `facility-app-state` (`block-ranges.json`, stored/available ranges, `nextExpectedBlock`, TSS / address book files)

Path prefixes: `SM/` = `BN:block-node/state-management-hashgraph/src/main/java/org/hiero/block/node/state/management/`,
`CE/` = `BN:block-node/cloud-storage-expanded/src/main/java/org/hiero/block/node/cloud/storage/expanded/`,
`CA/` = `BN:block-node/cloud-storage-archive/src/main/java/org/hiero/block/node/cloud/storage/archive/`,
`AS/` = `BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/`,
`LSPM` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java`.

Not verified: the `com.hedera.bucky:bucky-client:0.1.0` S3 client jar was not available locally, so its connect / read
timeouts and internal retries are unknown. Everything said about "how long a failing upload takes" is bounded by that.

## 0. Where each plugin is enabled

| Plugin | In app `blockNodePlugins` (`BN:block-node/app/build.gradle.kts:117-140`) | Helm profiles (`BN:charts/block-node-server/values-overrides/plugin-profile-*.yaml`, `values.yaml:115`) |
|---|---|---|
| `facility-app-state` | yes | every profile (default, lfh, rfh, all, minimal) |
| `stream-publisher` | yes | default `values.yaml`, lfh, all. Not in rfh / minimal |
| `cloud-storage-expanded` | yes | rfh, all. Operator doc tells LFH operators to append it to `plugins.names` (`BN:docs/block-node/operations/cloud-storage-expanded-plugin.md:41-53`) |
| `cloud-storage-archive` | yes | rfh, all |
| `state-management-hashgraph` | **no** | none. Described as beta (`BN:docs/block-node/architecture/architecture-overview.md:86`) |

So the combinations that put a cloud uploader on a CN-facing node are `plugin-profile-all` and "LFH + appended
`cloud-storage-expanded`" (the documented way to add S3 backup). `rfh` has no `stream-publisher`, so nothing there reaches
a CN. `state-management-hashgraph` needs a custom image today.

## 1. Shared mechanics (recap, needed to read the rest)

- `registerBlockNotificationHandler(handler, cpuIntensive, name)`: the boolean is `cpuIntensiveHandler` and is ignored;
  every notification handler is **gating** on the notification ring (`messaging.blockNotificationQueueSize=32`), each on
  its own platform thread (see `bn-messaging-verify-persist-ack.md` 3.2-3.3). The three plugins here pass `true` (SM:278)
  or `false` (CE:229, CA:226, AS:187); it makes no difference.
- `sendBlockPersisted` never blocks the caller (unbounded forwarder queue in front of the ring).
- `LSPM.handlePersisted` (LSPM:585-656):
  - `succeeded=true`: for any source and any provider, if `blockNumber > lastPersistedBlockNumber` the manager computes
    `blockToAcknowledge` and sends `BlockAcknowledgement` to every handler (LSPM:606-634).
    **`blockProviderPriority` is never read** and there is no notion of "which provider" or "how many providers".
  - `succeeded=false && blockSource == PUBLISHER`: `endAllHandlersAndClearTracking(blockNumber, PERSISTENCE_FAILED)`
    (LSPM:648-650, 673-700): `nextUnstreamedBlockNumber.set(blockNumber)`, `publishExpectedBlock(blockNumber)`, all
    handlers get `EndOfStream(PERSISTENCE_FAILED)`, all queues / proofs / resend sets cleared.
  - `succeeded=false` with any other source: ignored.

## 2. (A) state-management-hashgraph

### 2.1 Components

| Piece | Role | Where |
|---|---|---|
| `StateManagementPlugin` | owns a `VirtualMapStateLifecycleManager`; applies each verified block's `state_changes`; lag-1 attestation | SM/StateManagementPlugin.java |
| `StateChangeApplier` | wire-level walk of `StateChanges` items into `BinaryState` (map put / delete, singleton, queue) | SM/StateChangeApplier.java:130-170, 205-233 |
| `StateManagementConfig` | one knob: `state.management.snapshotRecentPath = /opt/hiero/block-node/data/state/snapshot/recent` | SM/StateManagementConfig.java:10-13 |
| catch-up executor | single platform thread `StateManagement-catchup` | SM:282 |

Three state versions (SM:187-197): (3) mutable, (2) `hashingImmutable` (sealed, un-hashed, awaiting attestation),
(1) `attested` (reader-visible). Block N's `BlockFooter.startOfBlockStateRootHash` must equal the root hash of (2)
(= post-(N-1)); then (2) becomes (1), N is applied to (3), and `copyMutableState()` seals a new (2) (SM:765-858).

### 2.2 Threading and what runs on the notification thread

`handleVerification` (SM:315-354) runs on the plugin's `MessageHandler:` thread, which gates the ring. For the next
expected block it does, synchronously, under the fair `applyLock` (SM:176, 327):

1. `extractStartOfBlockStateRootHash` (parse footer) (SM:770).
2. `rootHashOf(hashingImmutable)` -> `state.getRoot().getHash()` (SM:780, 923-935): this is where the whole
   post-(N-1) VirtualMap copy is hashed ("computed inline when the next block's footer needs it", SM:193-194).
3. `applier.applyBlock(mutable, block)`: one pass over every item, a VirtualMap put / remove per state change (SM:837).
4. `lifecycleManager.copyMutableState()` (SM:850): VirtualMap fast copy (subject to the virtual pipeline's own
   flush back-pressure).

The code itself says the cost is unknown: "their cost on a full-size state is not yet measured (#4031)" (SM:325-326).
There is no deadline, no hand-off queue and no "skip if behind" for the in-order block.

The catch-up thread (`applyFromHistory`, SM:623-655) takes the same lock once per block and does a blocking
`historic.block(i).blockUnparsed()` read plus the same apply inside it. The lock is fair, so a live notification waits
for at most one catch-up block (read + parse + hash + apply) before it can even decide to drop the block.

### 2.3 State machine

```mermaid
stateDiagram-v2
    [*] --> Inert: init() cannot create lifecycle manager (SM:214-222)
    [*] --> Halted: snapshot dir unreadable / name mismatch (SM:441-492)
    [*] --> CatchingUp: start() -> requestCatchUp (SM:277-283)
    CatchingUp --> Ready: sweep reached availableBlockSet().max() (SM:707-708)
    CatchingUp --> NotReady: history hole / fetch failed (SM:709-718)
    NotReady --> CatchingUp: live block ahead of expected -> requestCatchUp (SM:337-344)
    Ready --> Ready: in-order live block applied inline (SM:346)
    Ready --> CatchingUp: live block ahead of expected
    CatchingUp --> Halted: footer hash mismatch / missing footer / apply failed / RuntimeException (SM:776, 785, 798, 847, 609)
    Ready --> Halted: same
    Halted --> [*]: terminal until restart
```

### 2.4 Failure paths

| Event | Behaviour | Effect on ack path |
|---|---|---|
| `applyHalted` set | `handleVerification` returns at SM:317 | none; handler becomes a no-op |
| `RuntimeException` in apply | caught, halt (SM:600-612) | none after the throw |
| `Error` (OOM, etc.) | escapes to ring `LoggingExceptionHandler`; event skipped; plugin not halted, mutable state possibly half-applied; next block's footer check then halts | one event |
| slow hash / apply / copy | handler thread busy; its ring sequence stops | ring (32) fills; `messageForwarder` blocks; **no handler receives anything, including the publisher manager's `PersistedNotification`** -> acks stop for every CN |
| block ahead of expected | dropped, catch-up requested (SM:337-344) | waits for `applyLock` first (<= one catch-up block) |
| any failure | never calls `serverHealth().shutdown` or any health facility; only `state_apply_halted`, `state_ready`, `state_block_lag`, `state_apply_latency_ms` gauges (SM:230-250) | none |

Restart: the plugin only ever **loads** a snapshot (`lifecycleManager.loadSnapshot`, SM:456). There is no call that
writes one (the only `lifecycleManager.*` calls are `loadSnapshot`, `getLatestImmutableState`, `getMutableState`,
`copyMutableState`). So after every restart it replays from the operator-provided snapshot directory (highest numeric
name under `snapshotRecentPath`, SM:519-532) or from genesis, on the catch-up thread, contending per block with the
live handler as above. With no snapshot and history not starting at block 0 it halts at the first block (SM:782-794).

Independence from ack latency: none. The only isolation is "halted = no-op". It cannot be enabled today without
putting hash + apply + copy on a gating thread.

## 3. (B) cloud-storage-expanded

### 3.1 Flow

```mermaid
sequenceDiagram
    participant V as verification
    participant R as notification ring (32)
    participant E as ExpandedCloudStoragePlugin (handler thread)
    participant VT as virtual thread per block
    participant S as scheduler "CloudExpanded" (1 thread)
    participant M as LiveStreamPublisherManager
    V->>R: VerificationNotification(N, block, source)
    R->>E: handleVerification (CE:350-372)
    E->>VT: completionService.submit(SingleBlockStoreTask)
    VT->>VT: zstd compress whole block to byte[] then s3.uploadFile (SingleBlockStoreTask:~95-125)
    alt upload ok
        S->>R: drainTick every 100 ms: PersistedNotification(N, true, priority 0, source) (CE:113, 465, 509)
        R->>M: handlePersisted -> ack if N > lastPersisted
    else upload fails (UploadException / IOException / RuntimeException)
        VT->>VT: retryBuffer.stage(N, compressed) ; may evict oldest
        S-->>R: nothing for N yet (CE:466-471)
        S->>R: evicted block X: PersistedNotification(X, false, 0, source of X) (CE:481-496)
    end
    loop every retryIntervalSeconds
        S->>VT: RetryUploadTask for entries with nextEligible <= now (CE:539-557)
        alt retry ok
            S->>R: PersistedNotification(N, true, ...)
        else failed and age >= retryMaxAgeSeconds
            S->>R: PersistedNotification(N, false, 0, original source) (CE:627-633)
        end
    end
```

### 3.2 Config (`cloud.storage.expanded.*`, CE/ExpandedCloudStorageConfig.java:64-77)

| Knob | Default | Used for |
|---|---|---|
| `endpointUrl`, `bucketName`, `regionName`, `accessKey`, `secretKey` | blank | blank -> WARNING, `s3Client == null`, every upload silently skipped at TRACE (CE:205-228, 351-353) |
| `objectKeyPrefix` | blank | key `{prefix}/AAAA/BBBB/CCCC/DDDD/EEE.blk.zstd` |
| `storageClass` | `STANDARD` (only value) | |
| `uploadTimeoutSeconds` | 60 | **only** the `awaitTermination` budget in `stop()` (CE:276, 301). It is not a per-upload timeout |
| `retryEnabled` | true | if false a failed upload is a terminal failure immediately |
| `retryIntervalSeconds` | 10 | retry tick period and per-entry back-off (CE:253-254, RetryBuffer `recordFailure`) |
| `retryMaxAgeSeconds` | 60 | entry dropped (terminal failure) at the first failed retry whose age >= this |
| `retryMaxPendingBlocks` | 30 | at capacity a new failure evicts the longest-buffered entry -> terminal failure for the evicted block |
| (constant) `DRAIN_INTERVAL_MS` | 100 | latency added to every success notification (CE:113) |

### 3.3 Threads

- Handler thread: O(1) per notification (submit). Does not block the ring.
- One virtual thread per block, **no concurrency cap, no timeout** (CE:244-245, 363). Each holds the `BlockUnparsed`,
  a `ByteArrayOutputStream` and the compressed `byte[]`.
- `CloudExpanded` scheduler: drain tick (100 ms fixed delay) and retry tick (10 s fixed rate). Sole publisher of
  notifications. Results in one drain are sorted by block number; across drains order is not enforced (CE:137-143).

### 3.4 What an S3 outage does (defaults, ~0.5 blocks/s assumed)

1. Every first attempt fails after whatever the bucky client takes to fail. The block is staged with
   `nextEligible = now`, so the next retry tick (<= 10 s) retries it.
2. From the first tick at which an entry's age is >= 60 s, each failed retry is `EXHAUSTED` ->
   `PersistedNotification(N, false, 0, PUBLISHER)`. With one block every 2 s that is about 5 terminal failures per 10 s tick.
3. Independently, once 30 entries are buffered (about 60 s at 0.5 blocks/s), each newly failed block evicts the oldest
   -> one terminal failure per new block.
4. Each terminal failure with source `PUBLISHER` makes the manager end **every** publisher with
   `EndOfStream(PERSISTENCE_FAILED)` and wipe in-flight block tracking (LSPM:648-650).
5. On `stop()`, everything still buffered is flushed as failures (CE:329-341), though messaging has usually stopped.

So from roughly 60-70 s into an S3 outage, and for as long as it lasts, every CN connected to this BN is ejected every
2-10 s, while local persistence is healthy. On the CN, `PERSISTENCE_FAILED` is "close + 15 s cool down; more than 5
EndOfStream in 30 s -> 30 s cool down" (see `x-liveness.md`, `cn-streaming-connection.md`). The operator doc states the
coupling as intended behaviour (`BN:docs/block-node/operations/cloud-storage-expanded-plugin.md:9-14`).

Backfilled blocks carry `source = BACKFILL`, so their upload failures are ignored by the manager.

### 3.5 Can an S3 success alone produce an ack?

Yes. `PersistedNotification(N, true, 0, source)` from this plugin is indistinguishable, to the manager, from the one
`blocks-file-recent` sends. Whichever arrives first with `N > lastPersistedBlockNumber` produces the ack; the later one
is a no-op. The cloud notification has an empty `blockRootHash` (4-arg constructor, CE:509), so an ack produced by it
carries an empty root hash (LSPM:623-625).

Normally local persistence wins (local write on its handler thread vs. network PUT + up to 100 ms drain delay). If the
local write fails and S3 succeeds, the order is: local failure -> `PERSISTENCE_FAILED` to everyone; then S3 success ->
`lastPersistedBlockNumber = N` and `latestAckedBlock = N`. Reconnecting CNs are told (via `EndOfStream.block_number`,
`SKIP_AND_ACK` and later acks) that N is persisted. The BN does not hold N locally: `availableBlockSet()` does not
contain it, subscribers and `block-access-service` cannot serve it, and this plugin never calls `addStoredBlockRange`.

## 4. (B) cloud-storage-archive

### 4.1 Pipeline

- Blocks are grouped into tar objects of `10^groupingLevel` blocks (default `groupingLevel=5` -> 100,000 blocks per
  object, CA/CloudStorageArchiveConfig.java:16; `groupSize` at CA/CloudStorageArchivePlugin.java:~216).
- `handleVerification` (CA/CloudStorageArchivePlugin.java:233-251) runs on the gating handler thread but only polls
  futures (`isDone` then `get`), routes the block into an unbounded `LinkedBlockingQueue` / maps, and submits tasks to
  the shared virtual-thread executor. It does not do S3 I/O.
- `BlockUploadTask` (one per group, virtual thread): `createMultipartUpload`, then `blockQueue.take()` per block, tar-encode,
  concat into a growing `byte[]`, and upload a part whenever the buffer reaches `partSizeMb` (default 10 MiB,
  range 5-2047). After each part: one `PersistedNotification(lastBlockInPart, true, 1000, sourceOfLastBlock)` and
  `addStoredBlockRange(first..last)` (CA/BlockUploadTask.java:262-288). `completeMultipartUpload` happens only after
  the whole group (CA/BlockUploadTask.java:203-205).
- Out-of-order / gap blocks go to "temp archives" (`TempArchiveUploadTask`, up to `maxConcurrentTempArchives=4`,
  `gapBufferSize=5`), later merged by `ConsolidationTask`. A temp segment sends one success notification for its last
  block when the segment is completed (CA/TempArchiveUploadTask.java:231-241).
- `StartupRecoveryTask` (virtual thread, at start and after any task failure) lists the bucket and resumes hanging
  multipart uploads. While `recoveryFuture != null` every verified block is put in `blocksStash` (unbounded, whole
  `BlockUnparsed`) (CA/CloudStorageArchivePlugin.java:757-762).

### 4.2 Config (`cloud.storage.archive.*`, CA/CloudStorageArchiveConfig.java:13-26)

`groupingLevel=5` (1-6), `partSizeMb=10` (5-2047), `maxConcurrentTempArchives=4` (1-16), `gapBufferSize=5` (1-10),
`storageClass=STANDARD`, `endpointUrl` / `regionName` / `accessKey` / `secretKey` / `bucketName` / `objectKeyPrefix` blank.
Any blank required value -> plugin inactive with a WARNING (CA/CloudStorageArchivePlugin.java:206-215). Notification
priority constant 1000 (CA/CloudStorageArchivePlugin.java:67), unused by any consumer. No timeouts, no retry counts,
no back-off knobs.

### 4.3 Notifications it emits

| Trigger | Notification | Where |
|---|---|---|
| part uploaded | `(lastBlockInPart, true, 1000, source of that block)` | CA/BlockUploadTask.java:278-282 |
| final part uploaded | `(lastBlock, true, ...)` | CA/BlockUploadTask.java:357-361 |
| part upload fails (`S3ResponseException` / `IOException`) | `(first block not yet durable, false, 1000, its source)`; task returns FAILED | CA/BlockUploadTask.java:292-296, 306-320, 345-350 |
| block cannot be tar-encoded | `(first non-durable block, false, 1000, source or UNKNOWN)`; task throws | CA/BlockUploadTask.java:185-194 |
| `createMultipartUpload` / `completeMultipartUpload` fails | **no notification**; exception recorded in the future | CA/BlockUploadTask.java:143-147, 203-205 |
| temp segment part / complete fails | `(firstBlock of segment, false, 1000, source of last block)` | CA/TempArchiveUploadTask.java:165-168, 185-205 |
| temp segment done | `(lastBlock, true, 1000, lastSource)` | CA/TempArchiveUploadTask.java:216-241 |

Consequences:

- A success notification means "the bytes are in an uploaded part of a multipart upload that is not completed". Such
  a part is not a readable object. With the default group size the object for a live group becomes readable only when
  100,000 blocks have been uploaded (about 2.3 days at 2 s per block), or after recovery + consolidation.
- One failed part upload (throttling, timeout, 5xx) on a live block -> one `PERSISTENCE_FAILED` to all CNs. Then
  `checkCompletedUpload` -> `triggerMidRunRecovery` -> new `StartupRecoveryTask`, with no back-off; if that fails,
  the next verification notification submits another (CA/CloudStorageArchivePlugin.java:269-275, 478-486, 1055-1070).
  If the resumed task fails again on its next part, another failure notification follows. There is no retry buffer here.
- A temp-segment failure names the segment's first block, which may be far below the ack watermark; the manager then
  sets `nextUnstreamed` to it and publishes it as the next expected block until the next header corrects it
  (LSPM:676-677, 1133-1143).
- Memory: `blocksStash` (during recovery), `currentBlockQueue`, temp queues and `tempOverflowStash` are unbounded and
  hold whole blocks. `S3UploadUtils.concat` re-allocates the part buffer per block.

## 5. (C) facility-app-state

### 5.1 State it owns

| State | In memory | Persisted | When |
|---|---|---|---|
| `storedBlocks` (grow-only `ConcurrentBlockRangeSet`) | AS/ApplicationStateFacilityPlugin.java:145 | `app.state.blockRangesFilePath = /opt/hiero/block-node/application-state/block-ranges.json` | when `storedBlocks.size()/1000` crosses a boundary since the last persist (constant `BLOCK_RANGE_PERSIST_INTERVAL = 1000`, AS:125, 265-271), checked every `app.state.updateScanInterval = 500` ms (min 100) after `updateInitialDelay = 0`; and in `stop()` (AS:261) |
| `providerBlocks` (per provider) -> available | AS:143 | written into the same file but **never read back** (`loadBlockRanges` restores only `storedBlocks`, AS:764-777) | |
| `nextExpectedBlock` | volatile long, `-1` initially (AS:163) | not persisted | set only by `LSPM.publishExpectedBlock` |
| `nextExpectedPublisherBlock` | AtomicLong, max-only (AS:167, 374-376) | not persisted | from `NextExpectedPublisherBlockNotification` (LSPM:392) |
| TSS data | `currentTssData` | `tss-bootstrap-roster.json` | on each accepted update, and in `stop()` |
| address book history | `addressBookState` | `rsa-bootstrap-roster.json` | same |

`replaceFile` (AS:650-665): temp file + `ATOMIC_MOVE` (fallback non-atomic), **no fsync** of file or directory.
All persist + notify work runs on one `ApplicationStateDispatcher` thread; a failed write is logged at WARNING and the
notification is still sent (AS:612-638).

`stored` as exposed = `mergeRanges(storedBlocks, liveAvailable)` (AS:529-537). Nothing ever removes a range from
`storedBlocks`: `removeAvailableBlockRange` only touches the provider's set (AS:481-486). Writers: every provider's
`addAvailableBlockRange` (AS:471-477), the archive plugin's `addStoredBlockRange` (S3 ranges), and the file at start.

### 5.2 Start-up after a crash

Order (`BN:block-node/app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java:167-172, 249-251, 308, 409`):
init all (providers scan disk and call `addAvailableBlockRange` in `init()`), start messaging, start app-state
(`loadApplicationState` then `refreshBlockRanges`, AS:197-204), then start the other plugins.

So at `StreamPublisherPlugin.start()` (`.../StreamPublisherPlugin.java:182-190`):

```
storedBlocks() = ranges in block-ranges.json  UNION  what each provider found on disk  (UNION S3 ranges, later)
latestKnownBlock = storedBlocks.getLast().rangeEnd()            (LSPM:909-915)
lastPersistedBlockNumber = latestKnownBlock
nextUnstreamedBlockNumber = latestKnownBlock + 1  (or earliestManagedBlock)   (LSPM:916-932)
```

- **File older than disk** (the normal crash case: file is up to 999 blocks and one `stop()` behind, and `stop()` does
  not run on SIGTERM per the runtime map): harmless on a node with local providers, because the union with the disk
  scan restores the tip. The file is not what bounds the tip.
- **File claims more than the providers hold**: the claim wins. There is no reconciliation of `storedBlocks` against
  providers. Ways to get there: the data volumes (`live-storage`, `archive-storage`) are separate PVCs from
  `application-state-storage` (`BN:charts/block-node-server/values.yaml:222-280`), so losing / restoring / re-creating a
  data volume leaves the old claims; an operator deleting block files; ranges registered for S3-only blocks by the
  archive plugin; a crash where the ranges file reached disk but the last unsynced block files did not.
  Effects: the manager reports and acknowledges up to the stale tip (`SKIP_AND_ACK` within
  `duplicateBlockSkipWindow`, `END_DUPLICATE` below it, LSPM:1115-1122); verification moves `lastVerifiedBlock` to
  the stale tip (`.../VerificationServicePlugin.java:158, 219-233`); backfill treats the range as known and does not
  fetch it, except for the part above the peers' head (`.../BackfillPlugin.java:385-389, 499-514`).
  `serverStatus.lastAvailableBlock` stays truthful (it uses `availableBlockSet()`), so the node reports
  `nextExpectedBlock` far above `lastAvailableBlock + 1`.

### 5.3 `nextExpectedBlock` after restart

`initializeBlockNumbers` sets `nextUnstreamedBlockNumber` but does not call `publishExpectedBlock`; the only callers
are `updateNextUnstreamedAndExpected` (a successful CAS) and `endAllHandlersAndClearTracking` (LSPM:677, 1153-1159).
So after a restart `ApplicationStateFacility.nextExpectedBlock()` is `-1` until a header is accepted for exactly
`nextUnstreamed`, or a persisted notification moves `nextUnstreamed` (LSPM:646, 1133-1143).
`serverStatus` then returns `nextExpectedBlock = -1` (`.../ServerStatusServicePlugin.java:100-104, 344-349`;
`nextExpectedPublisherBlock` is also `-1` at start).

On the CN, `-1` is "within range" (`CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeConnectionManager.java:1378-1397`:
only `< -1` or `!= -1 && < earliest` is out of range) and it sorts as "wanted <= latestProduced" (`:421-425`). A BN
that restarted far behind is therefore never given the out-of-range cool down from its status; it is found only by
connecting and getting `BehindPublisher` / `TOO_FAR_BEHIND`.

### 5.4 TSS / address book persistence failures

| Case | Behaviour |
|---|---|
| write of TSS / RSA / ranges file fails | WARNING; in-memory value kept; notification still sent (AS:612-638). After restart the node comes up with the older file |
| `tss-bootstrap-roster.json` unreadable / unparsable at start | WARNING, ignored (AS:691-703) |
| `block-ranges.json` unreadable / invalid range | WARNING, whole file ignored (AS:764-791) |
| `rsa-bootstrap-roster.json` unreadable / unparsable / invalid single book | `IllegalStateException` -> startup aborts (AS:711-724, 748-751) |
| update arriving after `stop()` shut the dispatcher | kept in memory, sync dropped (AS:311-320); `stop()` does a final flush (AS:253-261) |

`updateTssData` installs only data with a ledger id and a strictly later `validFromBlock` (AS:297-300).
`updateAddressBookHistory` installs only a different and newer history, and updates `knownPublishers` on the caller's
thread before returning (AS:414-446).

## 6. Invariants the code relies on (and where they do not hold)

1. "A successful `PersistedNotification` means this node can serve the block" - not true for either cloud plugin.
2. "A failed `PersistedNotification` with source PUBLISHER means the block is not stored" - not true when the failure
   comes from an optional secondary store.
3. "`storedBlocks().getLast().rangeEnd()` is the newest block this node holds" - true only while `storedBlocks` was
   never fed anything the providers do not hold.
4. "Notification handlers return quickly" - the state plugin does hash + apply + copy inline.
5. "The next expected block is known after start" - it is `-1` until the manager's first successful CAS.

## 7. Addenda from the second pass (re-verified against HEAD 232ca055)

- Archive recovery "Case 2" (a hanging multipart upload is resumed and the list of completed archives is unknown)
  registers the whole prefix as stored: `addStoredBlockRange(BlockRangeSet.of(0, nextBlockToQueue - 1))`
  (CA/CloudStorageArchivePlugin.java:524-528). Completed tar ranges and temp archives found in the bucket are registered
  the same way (CA/CloudStorageArchivePlugin.java:494-498, 514-518). `storedBlocks` is therefore "local providers UNION
  whatever the bucket listing implies", it is grow-only, and it is the input of: the publisher manager's start-up seed
  (LSPM:909-932), verification's `lastVerifiedBlock` roll-forward
  (`BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/VerificationServicePlugin.java:219-233`)
  and backfill's known ranges (`BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:206-211, 387`).
  Recovery is asynchronous (virtual thread, completed on a later verification notification), so on the first start
  after a volume loss the manager is usually seeded before the bucket ranges arrive; on the next start they come from
  `block-ranges.json`.
- `persistBlockRangesIfDue` compares `storedBlocks.size()` (a block count, `ConcurrentBlockRangeSet.size()` sums range
  sizes) in units of 1000, so the file is rewritten once per 1000 newly stored blocks (about 33 minutes at 2 s per block),
  not every 500 ms; 500 ms is only how often the check runs (AS:263-269).
- `cloud-storage-expanded` failure notifications name a block that is at least `retryMaxAgeSeconds` old (or the oldest
  of 30 buffered). `endAllHandlersAndClearTracking` does `nextUnstreamedBlockNumber.set(thatBlock)` and
  `publishExpectedBlock(thatBlock)` (LSPM:676-677), so on every such failure `serverStatus.nextExpectedBlock` steps back
  by about 30 blocks until the next header or success notification moves it forward again (LSPM:1133-1143).
- `state-management-hashgraph` time under `applyLock` per block = footer parse + `getRoot().getHash()` of the sealed
  copy + one put / remove per state change + `copyMutableState()`. Hashing a `VirtualMap` copy is incremental (dirty
  paths only), so the cost scales with the number of state changes in the previous block, plus whatever flush
  back-pressure the virtual pipeline applies inside `copyMutableState()`. Neither is bounded or measured in this repo
  (SM:325-326). The live handler falls behind only when that sum exceeds the block interval; at that point the 32-slot
  ring is the only buffer.
