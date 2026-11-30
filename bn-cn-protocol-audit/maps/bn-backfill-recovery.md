# BN block recovery map: backfill, gap detection, CN-bucket download, and interplay with live publishing

Scope: how a Block Node (BN) obtains blocks it did not receive from the live CN publish stream, and how those
paths interact with the publisher plugin, verification ordering, persistence and the CN's connection manager.
All citations are to production code at BN HEAD 232ca055 and CN HEAD 5c0d5a8c. `BN:` paths are relative to
`hiero-block-node/`, `CN:` paths to `hiero-consensus-node/`.

Abbreviations used below:

- `BF/` = `BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/`
- `CSD/` = `BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/`
- `VER/` = `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/`
- `PUB/` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`
- `ASF` = `BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java`
- `CNS/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`

---

## 1. The three ways a block enters a BN

| Source (`BlockSource`) | Ingress | Ring | Verification lane | Ordered release? |
|---|---|---|---|---|
| `PUBLISHER` (live CN stream) | `PublisherHandler` -> `LiveStreamPublisherManager` forwarder -> `sendBlockItems` | block-item ring (512) | HIGH_PRIORITY | always |
| `BACKFILL` (peer BN, `subscribeBlockStream` closed range) | `BackfillRunner.sendBlocksForPersistence` -> `sendBackfilledBlockNotification` (BF/BackfillRunner.java:324-338) | unvalidated-block ring (32) | LOW_PRIORITY | only if `verification.allSourcesRequireOrdering=true` (default true) |
| `CLOUD_STORAGE` (S3 bucket "the CNs upload to", PR #4102) | `BucketPoller.submit` -> `sendBackfilledBlockNotification(..., CLOUD_STORAGE)` (CSD/BucketPoller.java:328-333) | unvalidated-block ring (32) | LOW_PRIORITY | same as BACKFILL |

All three converge on the same pipeline: `VerificationServicePlugin` (hash -> proof verify -> ordering ->
`VerificationNotification`) -> storage plugins (`handleVerification` writes the block) -> `PersistedNotification`
-> everyone who cares (publisher manager acks CNs; backfill/cloud awaiters release). There is no source that
bypasses verification (VER/VerificationServicePlugin.java:283-306; a `PUBLISHER`-tagged backfill notification is
dropped, :290-294).

Ring sizes: `messaging.blockItemQueueSize=512`, `blockNotificationQueueSize=32`, `unvalidatedBlockQueueSize=32`
(BN:block-node/facility-messaging/.../MessagingConfig.java:43-45). `sendBackfilledBlockNotification` publishes on the
caller's thread and blocks while the ring is full (BlockMessagingFacilityImpl.java:591-595).

---

## 2. Shared state every recovery path depends on

### 2.1 "available" vs "stored" block sets (Application State Facility)

- `providerBlocks`: per-provider live sets; union = **available** (blocks this node can serve now).
- `storedBlocks`: **add-only** `ConcurrentBlockRangeSet` (ASF:145). `addAvailableBlockRange` adds to both
  (ASF:471-477); `removeAvailableBlockRange` removes only from the provider set (ASF:481-494). There is no
  code path that removes from `storedBlocks` (only `addStoredBlockRange`, ASF:335, called by the cloud archive
  plugin). It is persisted to `block-ranges.json` every 1000 newly stored blocks and on stop (ASF:125, 265-271)
  and restored on start (ASF:764-791).
- Consequence: "stored" means "was durably handled once, never fetch again". Gap detection, verification's
  ordering baseline, the publisher's start point and the bucket poller all key off the **stored** set.

Consumers:

| Consumer | What it reads | Code |
|---|---|---|
| Backfill gap scan | `stored ∪ available` | BF/BackfillPlugin.java:385-388 |
| Verification `lastVerifiedBlock` roll-forward | `storedBlocks.getLast().rangeEnd()` | VER/VerificationServicePlugin.java:219-234 |
| Publisher manager initial `lastPersisted` / `nextUnstreamed` | `storedBlocks.getLast().rangeEnd()` at plugin start | PUB/LiveStreamPublisherManager.java:905-934 |
| Bucket poller `lastStored()` | end of last stored range | CSD/BucketPoller.java:154-157 |
| `serverStatus` first/last | **available** min/max | BN:block-node/server-status/.../ServerStatusServicePlugin.java:97-118 |
| `serverStatusDetail.availableRanges` (what backfilling peers consume) | **available** ranges | same file :139-160 |

### 2.2 Verification ordering (the contiguity gate)

Pipeline per session: `BlockHasher -> BlockVerifier -> ResultOrderingManager -> SessionResultHandler`
(VER/session/CompletableVerificationSession.java, `start()`).

`OrderingRules.waitsForOrder` (VER/session/OrderingRules.java:97-106): a successful result **waits** iff
`subjectToOrdering && lastVerifiedBlock >= 0 && blockNumber >= firstOrderedBlock && blockNumber > lastVerifiedBlock + 1`.

- `subjectToOrdering`: PUBLISHER always; BACKFILL/CLOUD_STORAGE iff `verification.allSourcesRequireOrdering`
  (default `true`; docs say keep true on Tier 1) (OrderingRules.java:68-73; VER/VerificationConfig.java:36-40).
- `firstOrderedBlock` default `0`.
- The wait is a 500 µs park loop with **no timeout**; it ends only by cancellation/eviction
  (VER/session/ResultOrderingManager.java:45-61).
- `lastVerifiedBlock` moves three ways:
  1. **Adoption**: if it is `< 0`, the first result of any source to reach ordering sets it to its own block
     number (ResultOrderingManager.java:72-80).
  2. **+1 per success** above it: `compareAndSet(lastVerified, lastVerified + 1)` (SessionResultHandler.java:284-291).
     Note it is incremented by one, not set to the verified block number.
  3. **Roll-forward** to the highest stored block on every `StoredBlocksNotification` and at start
     (VerificationServicePlugin.java:158, 207-234).
- Blocks at or below `lastVerifiedBlock` never wait (this is what makes historical backfill unordered).
- Active sessions buffer: `activeSessionsBufferSize=101` shared across lanes; admission evicts when full, preferring
  stuck low-priority sessions with the highest block (VerificationConfig.java:14-25; ActiveSessionsBuffer.admit).

### 2.3 Publisher manager counters

- `lastPersistedBlockNumber` (highest contiguous ack), `nextUnstreamedBlockNumber` (next header it will ACCEPT).
- Init: empty store or `latest < earliestManagedBlock` -> `nextUnstreamed = earliestManagedBlock` (default 0);
  else `latest + 1` (LiveStreamPublisherManager.java:905-934). `node.earliestManagedBlock` default `0`
  (BN:block-node/app-config/.../NodeConfig.java:22).
- Header decision `getActionForHeader` (:1099-1130): `<= lastPersisted` -> SKIP_AND_ACK (within
  `duplicateBlockSkipWindow=5`) or END_DUPLICATE; `< nextUnstreamed` -> SKIP (or, once after restart, accept a
  block below `earliestManagedBlock`, :1203-1217); `== nextUnstreamed` -> ACCEPT; `> nextUnstreamed` -> **SEND_BEHIND**.
- `handlePersisted` for **any** source (:586-656): adds to `persistedAheadOfAck`, clears a pending resend, acks
  `correctForResendAndStreaming(blockNumber)` (clamped below in-flight / resend blocks only, :715-728; the comment
  admits it "cannot account for pre-existing gaps"), then `ensureNextGreaterThanPersisted(blockNumber)` advances
  `nextUnstreamed` and publishes it to app state as `nextExpectedBlock` (:1133-1170). So backfill/cloud progress
  moves the number CNs see in `serverStatus.nextExpectedBlock`.
- `nextExpectedBlock` in app state is `-1` after a restart until the first CAS (`publishExpectedBlock` is only
  called from the CAS and the reset, :677, :1158).

---

## 3. Backfill plugin

### 3.1 Components

| Class | Responsibility |
|---|---|
| `BackfillPlugin` | lifecycle, periodic gap scan, on-demand trigger, live-tail dedup (high-water mark), historical backoff, failure re-queue |
| `GapDetector` | pure function: stored ranges -> typed gaps (HISTORICAL / LIVE_TAIL) |
| `BackfillTaskScheduler` (x2) | bounded `ArrayBlockingQueue<Gap>` + single worker drain |
| `BackfillRunner` (x2) | per-gap loop: plan availability -> select peer -> fetch chunk -> dispatch -> await persistence |
| `BackfillFetcher` (x3: historical, live-tail, autonomous scan) | peer clients, `serverStatusDetail` range discovery, batch fetch with retries, health/backoff |
| `PriorityHealthBasedStrategy` | pick peer: earliest available start -> lowest `priority` -> lowest health score -> random |
| `BackfillPersistenceAwaiter` (x2) | latch per block, released by BACKFILL-sourced `PersistedNotification` or failed `VerificationNotification` |
| `BlockStreamSubscribeUnparsedClient` (base module) | closed-range `subscribeBlockStream` call, validates block numbers are exactly `start, start+1, ...` |

### 3.2 Configuration (`@ConfigData("backfill")`, BF/BackfillConfiguration.java:38-62)

| Property | Default | Bounds | Meaning |
|---|---|---|---|
| `startBlock` | 0 | >=0 | lower bound of the gap scan (NOT `earliestManagedBlock`) |
| `endBlock` | -1 | >=-1 | upper cap, -1 = none |
| `blockNodeSourcesPath` | "" | | JSON `BlockNodeSource` file; blank/missing/unparsable -> plugin does nothing (BackfillPlugin.java:166-189) |
| `scanInterval` | 60000 ms | >=100 | fixed-rate gap scan |
| `initialDelay` | 15000 ms | >=5 | first scan |
| `fetchBatchSize` | 10 | 1..1024 | blocks per chunk |
| `delayBetweenBatches` | 1000 ms | >=100 | unconditional sleep after every persisted chunk |
| `maxRetries` | 3 | 1..10 | fetch attempts per chunk AND persistence-wait rounds per chunk |
| `initialRetryDelay` | 5000 ms | >=500 | linear retry delay (`delay * attempt`); also first peer backoff |
| `perBlockProcessingTimeout` | 1000 ms | >=500 | per-block persistence wait per round |
| `grpcOverallTimeout` | 900000 ms | >=10000 | max per batch request |
| `grpcInactivityTimeout` | 60000 ms | >=1000 | max silence within a batch request |
| `maxIncomingBufferSize` | 104857600 | | |
| `maxProtobufMessageSizeBytes` | 131072000 | | |
| `enableTLS` | **false** | | peer channel is plaintext h2c by default |
| `greedy` | **true** | | scan upper bound = peers' newest block instead of own newest |
| `historicalQueueCapacity` | 20 | 1..1000 | |
| `liveTailQueueCapacity` | 10 | 1..100 | |
| `healthPenaltyPerFailure` | 1000.0 | | score = failures*penalty + avg ms/block |
| `maxBackoffMs` | 300000 | >=30000 | cap for peer backoff and historical-gap backoff |

Helm: default `values.yaml` loads the plugin but leaves the sources commented out (so backfill is inert);
`values-overrides/lfh-values.yaml` (Tier 1 production example) sets `BACKFILL_GREEDY=true` and a sources path, does not set
`BACKFILL_START_BLOCK`, and shows `BLOCK_NODE_EARLIEST_MANAGED_BLOCK: "110000000"` commented out;
`rfh-values.yaml` sets batch 128, scan 10 s, delay 2 s, `VERIFICATION_ALL_SOURCES_REQUIRE_ORDERING=false`.

### 3.3 Threads

| Thread | Created | Runs |
|---|---|---|
| `BackfillPluginRunner` (single, scheduled, platform) | BackfillPlugin.java:257-263 | `runGapScan` every `scanInterval`; uses `autonomousFetcher` only |
| `BackfillHistoricalExecutor` (single, platform) | :232-233 | drains historical queue, one gap at a time |
| `BackfillLiveTailExecutor` (single, platform) | :234-235 | drains live-tail queue, one gap at a time |
| messaging notification thread(s) | - | `handlePersisted`, `handleVerification`, `handleNewestBlockKnownToNetwork`, awaiter callbacks; handlers are registered **non-gating** (:201, :298-300) |

Each scheduler owns its own `BackfillFetcher` (own HTTP/2 connections and own health map) because the Helidon
client is not thread-safe (:96-99, :237-240). Health/backoff knowledge is therefore not shared between the three fetchers.

### 3.4 Gap scan (`detectAndScheduleGaps`, BackfillPlugin.java:375-437)

1. `known = cachedStoredRanges ∪ liveAvailable` (:385-388).
2. `peerMax` (greedy only) = last end of the union of all reachable peers' `availableRanges` above
   `availableMax` (:487-493, BackfillFetcher.java:128-173). One `serverStatusDetail` RPC per peer per scan.
3. If stored ranges reach past `peerMax` they are distrusted above `availableMax` (:499-514).
4. `endCap` = greedy ? `peerMax` (or store max if no peer is ahead) : store max; capped by `endBlock` (:468-478).
5. `liveTailBoundary` = empty store ? `earliestManagedBlock - 1` : last stored block (:407-409).
6. `GapDetector.findTypedGaps(ranges, startBlock, boundary, endCap)` (BF/GapDetector.java:72-95): holes at or below
   the boundary are HISTORICAL, above are LIVE_TAIL, straddling holes are split.
7. HISTORICAL: skipped while in per-gap exponential backoff (base `scanInterval`, doubling, cap `maxBackoffMs`;
   reset when the gap shrinks) (:442-460), and skipped entirely while the historical worker is running (:544-550).
8. LIVE_TAIL: dedup through `liveTailHighWaterMark` under `liveTailLock` (:560-593): reserve
   `max(mark, gapEnd)`; if `gapEnd <= previousMark` skip; if `gapStart <= previousMark` trim start to
   `previousMark + 1`; roll the reservation back if the queue rejects.

### 3.5 On-demand trigger

`PublisherHandler.handleEndStreamBehind` (PUB/PublisherHandler.java:936-942): when a **publisher** sends
`EndStream(TOO_FAR_BEHIND, latestBlock)` with `latestBlock > lastPersisted`, the manager emits
`NewestBlockKnownToNetworkNotification(latestBlock)` (LiveStreamPublisherManager.java:381-387).
`BackfillPlugin.handleNewestBlockKnownToNetwork` (:686-706) schedules LIVE_TAIL `[max(lastKnown+1, startBlock), min(latest, endBlock)]`.
The number comes straight from the publisher's message; it is not cross-checked against peers.

When is that EndStream sent? CN side (CNS/BlockNodeStreamingConnection.java:442-492): on `BehindPublisher(n)` the CN
rewinds to `n+1` if it is still buffered, otherwise closes with `TOO_FAR_BEHIND` (when `n+1 < earliestAvailable`) or
`ERROR`. But the CN normally filters BNs before connecting: `isBlockNodeWithinRange` rejects a BN whose
`serverStatus.nextExpectedBlock` is below the CN's earliest buffered block, and accepts `-1`
(CNS/BlockNodeConnectionManager.java:1357-1397). So the on-demand trigger fires mainly on the first contact after a
BN restart (status still `-1`), not continuously while the BN stays behind.

### 3.6 Per-gap execution (`BackfillRunner.backfillGap`, BackfillRunner.java:98-155)

```mermaid
stateDiagram-v2
    [*] --> Plan: getAvailabilityForRange(gap)\n(1 serverStatusDetail per peer not in backoff)
    Plan --> Select
    Select --> Exhausted: no candidate and replan empty
    Select --> Select: no candidate, replan non-empty (RETRY)
    Select --> Fetch: peer + chunk [start, min(start+batch-1, peerRangeEnd, gapEnd)]\n(block 0 is always a chunk of its own)
    Fetch --> Select: 0 blocks -> markFailure(peer), replan (RETRY/EXHAUSTED)
    Fetch --> Dispatch: >=1 block (partial chunks allowed)
    Dispatch --> Await: trackBlock + sendBackfilledBlockNotification per block
    Await --> Sleep: all persisted
    Await --> Await: some pending, round < maxRetries (re-track, park initialRetryDelay*round)
    Await --> GiveUp: still pending after maxRetries rounds
    Sleep --> Select: sleep(delayBetweenBatches); current = chunkEnd+1
    Exhausted --> [*]: return lastSuccessfulBlock
    GiveUp --> [*]: return lastSuccessfulBlock
    Select --> [*]: current > gapEnd
```

- Peer selection (BF/PriorityHealthBasedStrategy.java:37-147): the earliest start `>= currentBlock` that any peer can
  serve wins, so blocks no peer has are **silently skipped** within the run (`selection.startBlock` may exceed
  `currentBlock`). Among peers that can serve that start: minimum `priority` number, then not-in-backoff, then lowest
  health score, then random. If the best-priority candidates are all in backoff the result is empty even when a
  worse-priority peer could serve; the following replan (which omits peers in backoff) corrects that.
- Fetch (`fetchBlocksFromNode`, BackfillFetcher.java:302-376): up to `maxRetries` attempts against the **same** peer,
  resuming after the blocks already received, linear sleeps of `initialRetryDelay * attempt` (5 s, 10 s). The client
  enforces contiguous block numbers and both timeouts (base/client/BlockStreamSubscribeUnparsedClient.java:196-229,
  267-329). No request-level flow control; a chunk is fully buffered in heap before dispatch.
- Health (BackfillFetcher.java:386-486): full chunk -> failures reset to 0; partial chunk -> blocks/latency
  recorded, failure count unchanged, no backoff; zero blocks -> `markFailure` (backoff
  `initialRetryDelay * 2^(failures-1)`, cap `maxBackoffMs`, client evicted). Verification or persistence
  outcomes of the fetched blocks are **not** fed back into peer health. All health is cleared whenever a
  scheduler's queue drains (BF/BackfillTaskScheduler.java:127-136).
- Await (`sendChunkAndAwaitPersistenceWithRetries`, BackfillRunner.java:287-312): send once, then up to
  `maxRetries` rounds; each round waits `perBlockProcessingTimeout` per still-pending block sequentially. With
  defaults a chunk that cannot persist costs about 10x1 s x3 + 5 s + 10 s = 45 s before the gap is abandoned.
- Completion (`GapProcessor.accept`, BackfillPlugin.java:720-742): for LIVE_TAIL, if
  `lastSuccessfulBlock < gapEnd` the high-water mark is lowered to `lastSuccessfulBlock` so the next scan re-detects
  the remainder. Only `InterruptedException` and `ParseException` are caught here; the drain loop has `finally`
  but no `catch` (BackfillTaskScheduler.java:118-137).

### 3.7 Failure feedback from notifications (BackfillPlugin.java:632-683)

- BACKFILL `PersistedNotification(succeeded=false)`: re-queue that single block as a LIVE_TAIL gap; if the queue
  rejects it, lower the high-water mark to `block - 1`.
- BACKFILL `VerificationNotification(success=false)`: metric + pending counter only; the awaiter latch is completed
  as failed (BF/BackfillPersistenceAwaiter.java:180-198), the runner burns the remaining rounds and abandons the gap.

### 3.8 Throughput bound

One chunk at a time per scheduler, fetch then wait for persistence then `delayBetweenBatches`. Upper bound
`fetchBatchSize / (fetch + persist + delayBetweenBatches)`: defaults give < 10 blocks/s; the `@Min(100)` on the delay
caps even an aggressive config. CN block period default is 2 s (CN:hedera-node/hedera-config/.../BlockStreamConfig.java:53),
i.e. 0.5 blocks/s, so tip catch-up after an outage of duration D takes roughly D/20 with defaults. Full history of
~10^8 blocks at 10 blocks/s is ~115 days.

---

## 4. Cloud storage download plugin (PR #4102)

### 4.1 Configuration (`@ConfigData("cloud.storage.download")`, CSD/CloudStorageDownloadConfig.java:32-43)

| Property | Default | Meaning |
|---|---|---|
| `endpointUrl`, `regionName`, `bucketName`, `accessKey`, `secretKey` | "" | all required; any blank -> plugin idle (CSD/CloudStorageDownloadPlugin.java:105-122) |
| `objectKeyPrefix` | "" | network folder |
| `pollIntervalMs` | 10000 | fixed delay between polls |
| `aheadThresholdBlocks` | 10 | probe block = `lastStored + threshold` |
| `downloadWindow` | 10 | parallel downloads per window |
| `persistWaitTimeoutMs` | 90000 | per submitted block |
| `requestTimeoutMs` | 10000 | per S3 request (response headers) |

The plugin is only in `plugin-profile-all.yaml`; not in the default, LFH or RFH profiles.

### 4.2 Algorithm

```mermaid
sequenceDiagram
    participant P as BucketPoller (single thread, every 10 s)
    participant S3 as Bucket {prefix}/{nodeId}/block/....blk.zstd
    participant M as Messaging (unvalidated ring)
    participant V as Verification (LOW lane, ordered)
    participant St as Storage plugins
    P->>P: last = max(end of last STORED range, completedUpTo)
    P->>S3: LIST exact key of block last+10 in folder of random roster node A
    alt absent
        P->>S3: LIST same key in folder of a second random node B
    end
    alt found in folder X
        loop windows of 10 from last+1 to last+10
            P->>S3: GET up to 10 objects in parallel (virtual threads), zstd-decompress, parse, check header number
            loop each block in order
                P->>M: BackfilledBlockNotification(source=CLOUD_STORAGE)
                M->>V: verify (TSS / RSA proof)
                V->>St: VerificationNotification(success)
                St-->>P: PersistedNotification (any source ends the wait)
            end
        end
        P->>P: pull complete -> probe again immediately for last+20 ...
    else not found / any block unusable, failed or timed out
        P->>P: end this poll; retry next interval with fresh random nodes
    end
```

Key facts:

- Node folders come only from `TssData.currentRoster` (CSD/BucketPoller.java:118-127; address-book fallback is a
  TODO #4080). No TSS roster -> every poll is skipped (:181-182).
- Only the tail is recovered: the pull always starts at `lastStored + 1`; internal (historical) holes are never
  pulled.
- Source folder is chosen by the presence of the **probe** block only; every block of the range is read from that
  one folder; a missing or bad block ends the pull (trying other folders is a TODO, :293, :342).
- The object is read with `readAllBytes()` after zstd wrapping and parsed with an `Integer.MAX_VALUE` size limit
  (:396-405): no bound on decompressed size.
- Trust: blocks go through normal verification; a pulled block that fails verification ends the pull
  (`Outcome.FAILED`), nothing is persisted.
- No coordination with `BackfillPlugin`: both can fetch the same tail blocks concurrently; whichever copy
  verifies first is persisted, the other is verified and written again.
- The producer of this bucket layout is not in the CN repo at HEAD 5c0d5a8c: the CN's own file writer produces
  `<n>.blk.gz` plus `.mf` markers (CNS/FileBlockItemWriter.java:63-69, 155-157, 452-453). The BN doc states each CN
  uploads `.blk.zstd` with a single PUT into `{prefix}/{nodeId}/block/...` (BN:docs/block-node/configuration.md:520-523).

---

## 5. End-to-end flows

### 5.1 BN falls behind while a CN is connected (CN still has the blocks)

`header N+k (k>1)` -> SEND_BEHIND -> `BehindPublisher(lastPersisted)` (PUB/PublisherHandler.java:874-887) -> CN rewinds
to `lastPersisted+1` if buffered (CNS/BlockNodeStreamingConnection.java:473-479). CN limits: at most
`maxBehindPublishersAllowed=3` per `behindPublisherTimeFrame=30s`, ignoring repeats for
`behindPublisherIgnorePeriod=5s`, else `EndStream(RESET)` (CN BlockNodeConnectionConfig.java:60-62).

### 5.2 BN is behind further than the CN buffer (the common restart case)

CN buffer retention: acked blocks are pruned except the newest `ackedBlocksToRetain=10` below the highest ack
(CNS/BlockBufferService.java:900-921; CN BlockBufferConfig.java:52-63: `maxBlocks=150`, `minAcksRequiredPerBlock=1`).
With a 2 s block period a BN that another BN has out-acked by more than ~20 s cannot be served by that CN.

```mermaid
sequenceDiagram
    participant CN
    participant BN as BN publisher plugin
    participant BF as BN backfill (live-tail)
    participant Peer as Peer BN
    Note over BN: restart, stored up to N, app-state nextExpectedBlock = -1
    CN->>BN: serverStatus -> nextExpectedBlock = -1 (treated as "in range")
    CN->>BN: PublishStream header X (X >> N+1)
    BN-->>CN: BehindPublisher(N)
    CN-->>BN: EndStream(TOO_FAR_BEHIND, latest=X), close, 15 s node cool-down
    BN->>BF: NewestBlockKnownToNetwork(X)
    BF->>Peer: serverStatusDetail, subscribeBlockStream [N+1 .. N+10] ...
    Peer-->>BF: blocks
    BF->>BN: verify(ordered) -> persist -> PersistedNotification(BACKFILL)
    Note over BN: lastPersisted, nextUnstreamed and published nextExpectedBlock advance with backfill
    loop every scanInterval (60 s) while greedy
        BF->>Peer: peerMax? fetch [last+1 .. peerMax]
    end
    CN->>BN: serverStatus -> nextExpectedBlock = B+1
    alt B+1 >= CN earliest buffered (about tip-10)
        CN->>BN: PublishStream from B+1 (live again)
    else
        Note over CN,BN: out of range: CN applies cool-down and does not connect; no EndStream, so no on-demand trigger
    end
```

After the first contact the BN is driven only by the periodic greedy scan (or the bucket poller). Between scans it
drifts up to `scanInterval / blockPeriod` = 30 blocks behind its peers; the CN can only resume it while it is within
about 10 blocks.

### 5.3 Fresh BN (empty store)

- `nextUnstreamed = earliestManagedBlock` (default 0). Any CN header above it gets SEND_BEHIND with
  `BehindPublisher(-1)`; the CN wants to send block 0, does not have it, ends with TOO_FAR_BEHIND.
- If `earliestManagedBlock = M > 0`: the first header below M after start is accepted once
  (LiveStreamPublisherManager.java:1203-1217); a header above M is SEND_BEHIND.
- Backfill scan on an empty store: boundary = `M - 1`, scan from `backfill.startBlock` (default 0), so the node
  schedules HISTORICAL `[0, M-1]` and LIVE_TAIL `[M, peerMax]` at once on two independent workers.
- Verification has `lastVerifiedBlock = -1`; whichever block verifies first is adopted as the baseline (section 2.2).

### 5.4 Duplicate arrival (live vs backfill vs bucket)

Verification sessions are keyed `(blockNumber, uniqueId)`; duplicates are verified independently. A duplicate at or
below `lastVerifiedBlock` does not wait and is written again: `BlockFileRecentPlugin.writeBlockOrFail` opens the
final path with `Files.newOutputStream` (truncate in place, no temp file, no fsync) and re-announces it
(BN:block-node/blocks-file-recent/.../BlockFileRecentPlugin.java:434-454). The publisher manager treats a persisted
notification from any source as progress (section 2.3) and answers later CN headers for those blocks with SkipBlock /
DUPLICATE.

---

## 6. Trust model

| Input | Authenticated? | Checked how |
|---|---|---|
| Peer `availableRanges` | no (plaintext by default) | only by trying to fetch |
| Peer blocks | no | full block verification (TSS signature against ledger id, or RSA record-file proof against address-book keys) |
| Bucket blocks | bucket credentials | full block verification |
| Publisher `EndStream.latestBlockNumber` | no | none; used as live-tail gap end |
| **TSS data (ledger id)** | no | none: `RosterBootstrapTssPlugin` polls every peer's `serverStatusDetail` every `queryPeerInterval=60000` ms and installs any `TssData` that has a ledger id and a strictly later `validFromBlock` (BN:block-node/roster-bootstrap-tss/.../RosterBootstrapTssPlugin.java:170-175; TssDataFetcher.java:101-115; ASF:279-300; VER/VerificationDataProvider.java:136-163). `enableTLS` default false. The value is persisted and re-served to this node's own peers. |
| Ledger id from block 0 | no | if the node has no TSS data, the `LedgerIdPublication` found while **hashing** block 0 is installed before that block's proof is checked, and the proof is then checked against it (VER/hasher/BlockHasher.java:266-276) |

Block proofs are therefore only as trustworthy as the first/latest TSS data the node accepted.

---

## 7. Invariants the code relies on

1. Live path contiguity: the publisher accepts only `nextUnstreamed`, verification releases only `lastVerified+1`.
   There is no skip/quarantine for a block nobody can supply.
2. `storedBlocks` is truthful: a block in it exists somewhere durable. Nothing re-validates this (torn recent-tier
   files are counted by file name at startup, BlockFileRecentPlugin.java:182-197, 568-571).
3. Some peer has every block between this node's head and the peers' head (otherwise the ordered live tail cannot
   advance past the hole).
4. Peers are honest about TSS data.
5. `liveTailHighWaterMark` is always lowered when a live-tail gap does not complete (true only on the normal
   return path of `runner.run`).
6. A fresh node's first verified block is a live-tail block (otherwise the adoption baseline is a historical block).
7. Catch-up rate (< 10 blocks/s default) exceeds block production (0.5 blocks/s), and the distance left after
   catch-up is under the CN's `ackedBlocksToRetain` when the CN next looks.

---

## 8. Failure-path summary

| Situation | What happens | Recovers automatically? |
|---|---|---|
| No sources file / blank bucket settings | backfill / download inert, INFO or WARNING at init | no |
| All peers unreachable | scan WARNING, `peerMax=-1`, nothing scheduled; peers back off up to 5 min | yes, when peers return |
| Preferred peer returns 0 blocks | `markFailure`, replan, other peers used | yes |
| Preferred peer returns a few blocks slowly | partial chunk accepted, no penalty, same peer chosen again | degraded indefinitely |
| Peer block fails verification | awaiter fails, gap abandoned after ~45 s, re-detected, same peer chosen | no (loops) |
| Next contiguous block held by no peer | later blocks fetched, park in ordering, time out, re-fetched every scan | no |
| BACKFILL persistence failure | single-block re-queue or mark lowered | yes |
| Unchecked exception inside a live-tail gap run | worker survives, mark stays at gap end | not until restart |
| Live-tail queue full (10) | gap rejected, reservation rolled back | yes, next scan |
| Historical gap keeps reappearing | exponential backoff to `maxBackoffMs` | n/a |
| Bucket probe block missing in both sampled folders | poll ends | next poll, new random folders |
| Bucket block unusable / fails verify / 90 s timeout | pull ends | next poll (may pick the same folder) |
| Recent-tier file torn by crash | counted as available + stored at restart | no |
