# Quiescence and other no-block windows: what every wall-clock timer does when no blocks flow

Scope: CN quiescence (`quiescence.enabled`, default **false**), plus the other silent windows (freeze, network halt /
sub-threshold stake, CN in CHECKING/BEHIND), and the reaction of every timer on the CN streaming client and on the BN.
Repos: BN @ 232ca055, CN @ 5c0d5a8c. Citations are `BN:path:line` / `CN:path:line`.

Path shorthands
- `CN:app/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/`
- `CN:cfg/` = `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`
- `CN:streaming/` = `CN:app/blocks/impl/streaming/`
- `BN:pub/` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`

Third-party evidence caveat: the Helidon and PBJ behaviour quoted below was read from the source jars in the local
Gradle cache (**Helidon 4.3.4**, **PBJ 0.14.0**). The repos pin Helidon 4.5.6 (BN) / 4.5.4 (CN) and PBJ 0.16.4 (BN) /
0.16.2 (CN); those exact sources were not available, so claims that rest on them are marked *(lib)*.

---------------------------------------------------------------------------------------------------------------------

## 1. Headline answers

| Question | Answer |
|---|---|
| Does the CN wait for BN acks before quiescing? | No. `QuiescenceController` has three inputs only: un-signed *relevant* transactions, the TCT, and pending ingest (`CN:app/quiescence/QuiescenceController.java:256-271`). Nothing in `CN:streaming/` references quiescence, and the controller never sees `BlockBufferService`. |
| Is the last block with user transactions proven before quiescing? | Yes, by construction: its relevant-transaction count is only subtracted in `blockFullySigned` (`QuiescenceController.java:196-204`, called at `CN:app/blocks/impl/BlockStreamManagerImpl.java:1526-1527`). |
| Is the stream at a block boundary during quiescence? | **No.** A following block (N+1) with zero relevant transactions is almost always already **open** (header streamed to the BN) or **closed but unsigned**; it stays that way for the whole quiet window (section 3). |
| Who closes the stream during a long silence? | The **BN**: Helidon's idle reaper at `server.idleConnectionTimeoutMinutes`=120 (checked every 5 min), because HTTP/2 PING frames do not count as activity *(lib)*. The CN never closes for idleness on the streaming connection. |
| Is the stream silently killed by NAT/LB idle timeouts? | Mostly no: the PBJ client sends an HTTP/2 PING on every read timeout, and the CN sets that timeout to `blockNode.grpcOverallTimeout`=30 s *(lib)*. This corrects the premise that no PING is ever sent. The PING is fire-and-forget (no ACK deadline). |
| Does the BN mis-trigger backfill / bucket polling / TOO_FAR_BEHIND in a quiet window? | No. All three are driven by block numbers that stop moving together. They keep polling (60 s and 10 s) at constant cost. |
| Does the CN mark BNs behind in a quiet window? | No. The 200 ms monitor only probes when a trigger fires. One side effect: a BN that accepted header N+1 reports `nextExpectedBlock` = N+2, which is *ahead* of the CN. |
| Wake burst? | Block production does not burst (one or two small blocks). The risk is on the connection layer: every stream that was reaped/re-established during the quiet window has lost the open block. |
| Safe to enable on mainnet with the current protocol? | No path found that halts consensus or loses a block. Not ready as-is: see section 9. |

---------------------------------------------------------------------------------------------------------------------

## 2. CN quiescence machinery

### 2.1 Components

| Component | Responsibility | Where |
|---|---|---|
| `QuiescenceController` | Thread-safe counter + TCT. Returns `QUIESCE` / `BREAK_QUIESCENCE` / `DONT_QUIESCE` | `CN:app/quiescence/QuiescenceController.java` |
| `QuiescenceBlockTracker` | Per-block count of relevant txns and max consensus time; handed to controller at block close | `CN:app/quiescence/QuiescenceBlockTracker.java` |
| `TxPipelineTracker` | `preFlight + inFlight` = txns this node accepted but has not yet seen in an event | `CN:app/quiescence/TxPipelineTracker.java:34-36` |
| `QuiescedHeartbeat` | Single daemon thread `quiesced-heartbeat`; while quiesced, polls TCT and status, wakes the platform | `CN:app/quiescence/QuiescedHeartbeat.java:73-138` |
| `TctProbe` | Finds earliest target consensus time: next stake period start, next second with unprocessed schedules (scans `maxConsecutiveScheduleSecondsToProbe`=100 s per call), freeze time | `CN:app/quiescence/TctProbe.java:72-110` |
| Platform `QuiescenceRule` / `TipsetEventCreator` | `QUIESCE` = create no events; `BREAK_QUIESCENCE` = create one self-parent event if no normal event is possible | `CN:platform-sdk/consensus-event-creator-impl/.../rules/QuiescenceRule.java:29-32`, `.../tipset/TipsetEventCreator.java:225-242` |

"Relevant" transaction = anything except `StateSignatureTransaction` and `HintsPartialSignature`
(`CN:app/quiescence/QuiescenceUtils.java:27-29`). So block-signature gossip does **not** hold the network awake.

### 2.2 Config

| Property | Default | Where |
|---|---|---|
| `quiescence.enabled` | `false` | `CN:cfg/QuiescenceConfig.java:17` |
| `quiescence.tctDuration` | `5s` | `CN:cfg/QuiescenceConfig.java:18` |
| `blockStream.quiescedHeartbeatInterval` | `1s` | `CN:cfg/BlockStreamConfig.java:71-72` |
| `blockStream.maxConsecutiveScheduleSecondsToProbe` | `100` | `CN:cfg/BlockStreamConfig.java:68-69` |
| `blockStream.blockPeriod` | `2s` | `CN:cfg/BlockStreamConfig.java:53-54` |
| `staking.periodMins` | `1440` (so a TCT at least once per day) | `CN:cfg/StakingConfig.java:10` |
| hinTS signing attempt timeout | 1 day, with the comment that a quiesced network may take a day to aggregate | `CN:app/hints/impl/HintsContext.java:52-53` |

### 2.3 Decision function (`getQuiescenceStatus`, `QuiescenceController.java:256-271`)

```
disabled (config off, or counter poisoned negative)      -> DONT_QUIESCE
pipelineTransactionCount > 0                             -> DONT_QUIESCE
nextTct != null && nextTct - tctDuration < now           -> DONT_QUIESCE
txPipelineTracker.estimateTxPipelineCount() > 0          -> BREAK_QUIESCENCE
otherwise                                                -> QUIESCE
```

`pipelineTransactionCount`: `+` on pre-handle (`:73-83`), `-` on stale event (`:212-222`), `-` per block on
`blockFullySigned` (`:196-204`), reset to 0 on `RECONNECT_COMPLETE` (`:241-249`). Any inconsistency (unknown block
tracker, negative count, bad metadata) latches quiescence off for the life of the process (`:278-306`).

### 2.4 Where the decision is evaluated (BLOCKS mode)

Only in two places:
1. The `thenAcceptAsync` callback of a block's **own direct signature**, after `finishProofWithSignature`
   (`CN:app/blocks/impl/BlockStreamManagerImpl.java:1125-1143`). It compares with `lastQuiescenceCommand`
   (`:172`, initially null) and calls `platform.quiescenceCommand` only on change; on `QUIESCE` it starts the heartbeat
   with a `TctProbe` that captures the `state` object passed to `endRound`.
2. The heartbeat tick (`QuiescedHeartbeat.java:117-138`), which calls `platform.quiescenceCommand(commandNow)` and
   stops itself when the status is no longer `QUIESCE`. It does **not** update `lastQuiescenceCommand`.

RECORDS mode evaluates every round instead (`CN:app/workflows/handle/HandleWorkflow.java:554-558`).

### 2.5 State machine (per node)

```mermaid
stateDiagram-v2
    [*] --> Awake
    Awake --> Quiesced: block signature callback sees count==0, no near TCT, nothing pending\n(platform QUIESCE, heartbeat started)
    Quiesced --> Breaking: heartbeat tick (<=1 s) sees local pending txn\n(platform BREAK_QUIESCENCE, heartbeat stops)
    Quiesced --> Awake: heartbeat tick (<=1 s) sees pre-handled txn from gossip or TCT-5s reached\n(platform DONT_QUIESCE, heartbeat stops)
    Breaking --> Awake: events flow again (no explicit command; BREAK behaves like DONT_QUIESCE)
    Awake --> Awake: signature callback sees same command as lastQuiescenceCommand (no-op)
```

Thread-safety notes: `QuiescedHeartbeat.heartbeatFuture` is a plain field written by the signature-callback thread
(`start`) and by the heartbeat thread (`stop`) (`QuiescedHeartbeat.java:42-43, 98-103`).
`QuiescenceController.inProgressBlockTracker` is a plain field (`:44-45`).

### 2.6 Trackers and blocks that are not "in memory"

- `blockFullySigned` is called only when `contentsPath() == null`, i.e. for blocks created by this process
  (`BlockStreamManagerImpl.java:1525-1528`). Pending blocks recovered from disk (`:764-787`, only after a freeze) have
  no tracker; calling `blockFullySigned` for them would disable quiescence (`QuiescenceController.java:197-201`).
  They cannot linger unsigned through a quiescence entry, because entry needs a signature callback and
  `finishProofWithSignature` drains every pending block up to the signed one (`:1473`).
- A pending block dropped because its indirect proof cannot be built (`:1495-1509`) never reports
  `blockFullySigned`; if it carried relevant transactions the counter stays above zero and this node never quiesces
  again until restart or reconnect.
- On BEHIND the signings are cancelled (`CN:app/Hedera.java:807-811`); the counter is cleared only on
  `RECONNECT_COMPLETE`.

---------------------------------------------------------------------------------------------------------------------

## 3. What the block stream looks like when the network goes quiet

A block is opened by the first round after the previous block closed (`writer == null` branch,
`BlockStreamManagerImpl.java:684-745`; header written at `:737-745`). It is closed only at the end of a round whose
consensus time is >= `blockTimestamp + blockPeriod` (or the freeze round) and only if the signer is ready
(`:1598-1617`).

After block N (the last one with user transactions) closes at round R:
1. Each node submits a hinTS partial signature for N; these ride in new events.
2. Rounds R+1.. keep reaching consensus (events created before/after R). The first of them opens **block N+1** and its
   header and round items go to the BN within `maxRequestDelay`=100 ms
   (`CN:streaming/BlockNodeStreamingConnection.java:829-852`).
3. N's signature aggregates; its callback sees count==0 and commands `QUIESCE`. Event creation stops on every node
   within one gossip hop.
4. Remaining undecided events never reach consensus. No more rounds arrive.

Two possible resting states:
- **A (typical): N+1 is open.** Its header and a few items are at the BN; no footer, proof or `BlockEnd`.
- **B: N+1 closed, unsigned.** If enough rounds trickled in to cover 2 s of consensus time, N+1 is closed and its
  partial signatures sit in transaction pools that no event will carry (they are not "relevant", so they do not break
  quiescence). The BN has everything except the proof. The CN `BlockState` is not closed, so it counts as in-progress.

In both states N+1 stays as-is until the next wake: up to ~24 h (stake-period TCT) by default.

At wake the first round has consensus time far beyond `blockTimestamp(N+1) + 2s`, so N+1 closes at the end of that
round (state A) or is signed as soon as partial signatures gossip (state B). One or two small blocks, no burst.

```mermaid
sequenceDiagram
    participant CN as CN (ACCEPT holder)
    participant CN2 as other CNs
    participant BN
    Note over CN,BN: block N has the last user txn
    CN->>BN: items N .. proof N, BlockEnd N
    CN->>BN: BlockHeader N+1 (+ round items)   %% ACCEPT, nextUnstreamed = N+2
    CN2->>BN: BlockHeader N+1
    BN-->>CN2: SkipBlock N+1                     %% CN2 cursor -> N+2 (not yet produced)
    BN-->>CN: Ack N
    BN-->>CN2: Ack N
    Note over CN,BN: QUIESCE. No rounds. Block N+1 open on every CN.
    loop every 30 s (grpcOverallTimeout)
        CN->>BN: HTTP/2 PING (stream 0)
        BN-->>CN: PING ACK
    end
    Note over BN: T+120..125 min: Helidon idle reaper closes every publish connection (GOAWAY "Idle timeout")
    Note over CN,BN: wake: first round closes N+1
    CN->>BN: rest of N+1, proof, BlockEnd N+1    %% only if this stream survived
```

---------------------------------------------------------------------------------------------------------------------

## 4. CN streaming client: every timer, and what it does in a quiet window

Defaults from `CN:cfg/BlockNodeConnectionConfig.java` and `CN:cfg/BlockBufferConfig.java`.

| Timer / knob | Default | Code | Behaviour with no blocks flowing |
|---|---|---|---|
| Worker loop sleep `connectionWorkerSleepDuration` | 10 ms | `BlockNodeStreamingConnection.java:640-664` | Spins every 10 ms. State A, ACCEPT holder: `block` = open N+1, all items sent, nothing to do. Skipped CNs: `block == null` for N+2 (`:683-696`). |
| `maxRequestDelay` | 100 ms | `:829-852` | Flushes the open block's first items; then idle. |
| Send timeout `operationTimeout.*` | 2 s base, 3 per 60 s | `BlockNodePublisherConnection.java:560-575, 708-776` | Never fires: nothing is sent. After wake, a write to a black-holed socket *succeeds* (kernel buffer), so this does not detect a dead path. |
| PBJ read timeout = `grpcOverallTimeout` | 30 s | `BlockNodeClientFactory.java:93,117-123`; `BlockNodePublisherConnection.java:168-176` | *(lib)* On each read timeout the PBJ client writes an HTTP/2 PING and keeps reading (PBJ 0.14.0 `PbjGrpcCall.java:156-185`; Helidon `Http2ClientStream.sendPing` just writes the frame). Keeps NAT/LB state warm. No ACK deadline: a dead peer is found only when the kernel gives up retransmitting (Linux default about 15 min) or when the peer resets. |
| High-latency counter `highLatencyThreshold` / `highLatencyEventsBeforeSwitching` | 30 s / 5 | `BlockNodeStreamingConnection.java:204-234`, `BlockNodeStats.java:218-255` | Measured proof-sent to ack, so the quiet window is not counted. No false trigger. |
| EndOfStream rate window | 5 per 30 s | `:343-363` | Inert. |
| BehindPublisher window / ignore period | 3 per 30 s / 5 s | `:442-494` | Inert. |
| `streamResetPeriod` minus jitter | 24 h minus up to 30 min | `:179-197`; manager `:895-911` | If it expires in a quiet window the manager opens a new connection (cursor = BN `nextExpectedBlock`) and marks the old one `closeAtBlockBoundary`; the old one keeps the open block and finishes it at wake (`:911-956`). Graceful. |
| Monitor tick `connectionMonitorCheckIntervalMillis` | 200 ms | manager `:504-520, 549-634` | Runs on wall clock regardless of quiescence. No trigger fires in a healthy quiet window, so no probes. |
| Stall check `connectionStallThresholdMillis` | 500 ms | manager `:864-886` | Log only. Worker heartbeats every 10 ms even when idle, so silent. |
| Buffer saturation action stage | 50% of 150 blocks = 75 blocks | `BlockBufferService.java:1072-1081`; manager `:788-826` | Needs 75 unacked blocks (150 s of continuous production). Never reached by a sparse network. |
| Buffer worker `workerInterval` | 1 s | `BlockBufferService.java:1380-1386` | Prunes/persists; nothing time-based on block age. |
| Cool-downs | global 10 s, basic 15 s, extended 30 s | `CloseReason.java`; manager `:1245` | Applied when the BN's idle GOAWAY arrives: `onError` -> `CONNECTION_ERROR` -> basic 15 s (`BlockNodePublisherConnection.java:263-282`). |
| Observer idle `maxObserverIdleSeconds` (only when `minAcksRequiredPerBlock` > 1; default 1) | 30 s | `BlockNodeObservingConnection.java:226-272` | See below. |
| Observer request cadence | `blockPeriod` 2 s | `:279-331` | In state A the latest *produced* block (N+1, open) differs from the latest acked (N), so the observer sends `AcknowledgeOnly(N+1)` every 2 s for the whole window; the BN does not answer (`BN:pub/PublisherHandler.java:484-523`). |
| `disconnectedBlockNodeAckExpirationSeconds` | 60 s | `BlockBufferService.java:501-517, 580-582` | Multi-ack only. |

Observer idle detail: `latestAckUpdateMillis` is refreshed only when the ack watermark rises (`:110-113`) or when
nothing is unacked (`:292-295`). With N+1 open neither happens. When N+1 closes at wake, `isIdle` sees
`lastBlockClosed` (N+1) above both ack marks and `millisSinceLastAck` = the whole quiet window, and closes the
observer with `IDLE_RECEIVE` before the BN can ack (`:251-263`).

New-connection cursor: `initialBlockToStream = streamingNode.wantedBlock()` = the BN's `nextExpectedBlock`
(manager `:1205-1215`). The CN never lowers it to its own earliest unacked block, and it never re-offers a block it
was told to skip (`BlockNodeStreamingConnection.java:383-401`) unless the BN sends `ResendBlock` (`:410-433`).

---------------------------------------------------------------------------------------------------------------------

## 5. BN: every timer, and what it does in a quiet window

| Timer / knob | Default | Code | Behaviour with no blocks flowing |
|---|---|---|---|
| Helidon idle reaper `server.idleConnectionTimeoutMinutes` / `idleConnectionPeriodMinutes` | 120 / 5 | `BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:46-47`; applied `BN:block-node/app/src/main/java/org/hiero/block/node/app/ServiceBuilderImpl.java:410-411, 434-435` | *(lib)* `Http2Connection.idleTime()` is time since the last frame for a non-zero stream (Helidon 4.3.4 `Http2Connection.java:297-298, 695, 848-850`: "ignoring management messages on stream 0"). PINGs do not count. `IdleTimeoutHandler` (`:47-63`) calls `close(false)`; the read loop exits after the next frame (the next PING, <= 30 s) and writes GOAWAY NO_ERROR "Idle timeout" (`:339-359`). The `ServerConfig` javadoc (`:27-31`) shows the 120 was chosen for subscriber streams. |
| Stream teardown notification | n/a | *(lib)* PBJ 0.14.0 `PbjProtocolHandler.java:340-341, 457-463` | The pipeline is told only on RST_STREAM, END_STREAM or a data error; not when the connection handler exits. After a reap the `PublisherHandler` stays registered and, if it held ACCEPT, stays the owner of the open block. |
| Stall rule `producer.MaxFutureBlocksBeforeStalled` | 3 | `BN:pub/LiveStreamPublisherManager.java:836-864` | Purely relative: fires when another block numbered > stalled+3 **completes**. No wall-clock component. Does nothing while no block completes. |
| Resend scheduling | n/a | `:354-370, 1003-1011` | `blocksToResend` is consulted only (a) when a handler sends that block's header (`:1099-1111`) or (b) as the return value of `endOfBlock` (`:343-350`). Nothing pushes a `ResendBlock` to an idle connected publisher. |
| `producer.publisherUnavailabilityTimeout` | 300 s | `:940-946, 1728-1755` | One-shot `PUBLISHER_UNAVAILABILITY_TIMEOUT` notification when the handler map is empty. No plugin implements `handlePublisherStatusUpdate` (default no-op, `BN:block-node/spi-plugins/src/main/java/org/hiero/block/node/spi/blockmessaging/BlockNotificationHandler.java:61`). Not armed in a quiet window anyway, because (zombie) handlers remain. |
| Flow-control refresh | 10 ms | `:1336-1349, 1395-1480` | Runs forever; nothing consumed. Penalty window reset 3600 s. |
| Forwarder | n/a | `:1509-1630` | Partial block N+1 is forwarded to messaging as it arrives, so verification and live subscribers hold a header-only block for the window. `determineCurrentBlockNumber` stays on N+1 while its queue exists (`:1609-1630`). |
| `nextExpectedBlock` | n/a | `:1153-1170, 1220-1228`; `BN:block-node/server-status/src/main/java/org/hiero/block/node/server/status/ServerStatusServicePlugin.java:103-104, 334-347` | Advanced to N+2 when header N+1 is accepted; never moved back when that attempt is abandoned. |
| Subscriber idle `subscriber.idleSessionTimeoutSeconds` | 1800 s + up to 10% jitter | `BN:block-node/stream-subscriber/src/main/java/org/hiero/block/node/stream/subscriber/SubscriberConfig.java:63`; `BlockStreamSubscriberSession.java:655-667` | Ends every live session with `SUCCESS` each ~30-33 min of silence. Documented as intended for quiescence. |
| Backfill scan `backfill.scanInterval` (greedy=true) | 60 s (first after 15 s) | `BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillConfiguration.java:43,48,56`; `BackfillPlugin.java:259-263, 375-410` | Asks peers for their newest block every 60 s. Peers are also at N, so no gap. No mis-trigger. Acts as a repair path once any peer BN has a block this BN lacks. |
| On-demand backfill | n/a | `BackfillPlugin.java:686-705` | Only on `NewestBlockKnownToNetwork` (publisher header ahead / TOO_FAR_BEHIND). Not time-driven. |
| Bucket poller `cloud.storage.download pollIntervalMs` / `aheadThresholdBlocks` | 10 s / 10 | `BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/CloudStorageDownloadConfig.java:39-40`; `BucketPoller.java:178-200` | Probes for block `lastStored + 10` every 10 s across roster folders. Never found in a quiet window. No mis-trigger. |
| Publisher latency metric | n/a | `BN:pub/PublisherHandler.java:572, 670` | `receiveBlockTimeLatencyNs` gets (BlockEnd time - header time): the whole quiet window is added on wake. |

---------------------------------------------------------------------------------------------------------------------

## 6. Timelines with defaults

### 6.1 Quiet window shorter than 2 h, all streams healthy
- T0: N signed and acked; QUIESCE. N+1 open; one CN holds ACCEPT at each BN; others were sent `SkipBlock(N+1)`.
- T0+30 s, +60 s, ...: PING per stream *(lib)*.
- T0+30..33 min, and every ~30 min: every live subscriber session ended with SUCCESS; subscribers reconnect.
- Wake (transaction at node X): X's heartbeat notices within <= 1 s -> BREAK_QUIESCENCE -> event. Every other node
  notices the pre-handled transaction on its own heartbeat tick, <= 1 s later. First round closes N+1; ACCEPT holder
  sends the rest + proof + `BlockEnd`; BN verifies, persists, acks to all. Added latency vs. an awake network: up to
  about 2 s of heartbeat polling.

### 6.2 Quiet window longer than 2 h (defaults)
- T0+120..125 min: reaper marks every publish connection idle; each is closed within <= 30 s (next PING) *(lib)*.
- BN: handlers remain registered; the ACCEPT holder's queue for N+1 remains; `nextExpectedBlock` = N+2.
- CN: `onError` -> `CONNECTION_ERROR`, 15 s cool-down on that BN; the monitor (forced, no active connection) picks any
  other reachable BN, else the same BN after 15 s. New cursor = that BN's `nextExpectedBlock`.
- Repeats every ~2 h 05 min for as long as the window lasts.
- Wake: N+1 closes on the CNs. Every CN whose cursor is N+2 does not send it. At the BN, N+1 belongs to a dead handler:
  - N+2, N+3, N+4 are accepted and queued but not forwarded (forwarder is parked on N+1's queue).
  - `BlockEnd(N+5)` triggers the stall rule (`N+5 > N+1+3`): N+1's queue is dropped, the dead handler is ended,
    `ResendBlock(N+1)` goes to the publisher that just finished N+5; that CN rewinds and re-sends N+1.
  - First acknowledgement after wake: about 4 block periods (8 s) plus one resend, **if** the network keeps producing
    blocks. If it re-quiesces after one block, N+1 (the block with the waking transaction) is not persisted, acked or
    served by that BN until four more blocks exist: up to four wake cycles.

### 6.3 A publisher stream dies in a quiet window and the BN is told (CN process exit: RST/END_STREAM)
- `blockIsEnding` puts N+1 in `blocksToResend` (`BN:pub/LiveStreamPublisherManager.java:354-370`).
- The other CNs are connected and idle at cursor N+2; nothing asks them for N+1.
- Wake: N+1 closes but is not offered. `ResendBlock(N+1)` is issued only when some handler completes N+2. With
  continuous traffic that is about one block period later; with a single waking transaction it is the next wake.

### 6.4 The last pre-quiescence block N itself is orphaned
Same mechanics one block earlier: the ACCEPT holder for N dies mid-block just before the network goes quiet. N is
proven and in every CN's buffer, the other CNs were skipped past it, and the BN needs N+1 (case 6.3) or N+4 (silent
death) to complete before it asks for N. Those completions do not come until the network wakes. Mitigation that
exists today: greedy backfill fetches N within 60 s if a peer BN has it and backfill sources are configured.

### 6.5 BN host dies silently in a quiet window
- CN PINGs are queued by TCP; no ACK deadline. Kernel gives up after its retransmission limit (about 15 min on Linux
  defaults) -> read error -> `onError` -> reconnect elsewhere.
- If the network wakes inside that window: writes succeed into the socket buffer, send timeouts do not fire, and the
  CN learns of the failure at the kernel timeout or at 75 unacked blocks (150 s of continuous blocks), whichever is
  first.

### 6.6 Other no-block windows
- **Freeze**: TCT includes the freeze time, so a quiesced network wakes 5 s before it. On `FREEZE_COMPLETE` the CN
  shuts the connection manager down (`CN:app/Hedera.java:765-774`). An upgrade window longer than 120 min also trips
  nothing on the BN (no connections), and the 300 s unavailability notification has no consumer.
- **Network halt / sub-threshold stake / node in CHECKING**: identical to state A from the stream's point of view,
  but unbounded (no TCT helps). The BN reaper cycle of 6.2 applies after 2 h. On resume blocks are continuous, so the
  orphaned block is recovered after 1-4 block periods.
- **Node BEHIND**: signings cancelled; that node's open/pending blocks are abandoned; other CNs continue.

---------------------------------------------------------------------------------------------------------------------

## 7. Invariants the code relies on that quiescence breaks

1. "A later block always arrives soon." The BN's only recovery triggers for an abandoned block are later block
   completions (stall rule, resend piggy-backed on `endOfBlock`). The CN's only trigger for noticing an unacked block
   is buffer growth. With quiescence, "later" can be a day.
2. "An open block is short-lived." Header-first streaming assumes the rest follows within a block period. In a quiet
   window the open block is pinned to one TCP connection for hours, and `nextExpectedBlock` already points past it.
3. "A live stream carries stream frames." The Helidon reaper and any future ack/receive deadline treat silence as
   failure; the protocol has no in-band idle message for the streaming connection (observers have `AcknowledgeOnly`).
4. "Acks advance while blocks are being produced." The observer idle rule compares against the latest *produced*
   (open) block and so goes stale across a quiet window.
5. "`lastQuiescenceCommand` mirrors the platform." The heartbeat changes the platform command without updating it.

---------------------------------------------------------------------------------------------------------------------

## 8. Quiescence-internal hazards (CN only)

- **Command desync**: after the heartbeat sends BREAK/DONT_QUIESCE and stops, `lastQuiescenceCommand` is still
  `QUIESCE`. If the next signature callbacks all evaluate to `QUIESCE` (no relevant transaction in the pipeline at
  those instants), no command is sent and the heartbeat is not restarted: the platform stays awake, producing an empty
  block every 2 s, until a callback happens to observe a non-QUIESCE status. Easy trigger: a transaction that fails
  ingest pre-check still bumps `preFlight` (`TxPipelineTracker.java:41-50`) and can cause BREAK_QUIESCENCE with
  nothing entering the pipeline. Fails in the safe direction (awake).
- **Heartbeat start/stop race**: `start()` on the callback thread and `stop()` on the heartbeat thread share an
  unsynchronised field; an old tick can cancel a freshly started heartbeat. If that coincided with the platform ending
  in `QUIESCE`, the node would have no waker. Needs a QUIESCE -> non-QUIESCE -> QUIESCE flip inside one heartbeat
  interval; not shown to be reachable with defaults.
- **Probe reads a captured state**: the `TctProbe` holds the `State` passed to `endRound` and reads it from the
  heartbeat thread for the whole quiet window. Not verified whether that state can be released underneath it; on any
  exception the heartbeat commands DONT_QUIESCE and stops (safe direction, then the desync above applies).
- **Polling wake**: both the submitting node and every peer leave QUIESCE only on a heartbeat tick (1 s period).

---------------------------------------------------------------------------------------------------------------------

## 9. Is enabling quiescence safe with the current protocol?

Liveness and integrity: nothing found that halts consensus, forks output or loses a block because of quiescence.
The mechanism fails awake in the cases examined.

Not ready as-is, because quiescence turns three latent assumptions into visible faults:
1. An orphaned block (dead ACCEPT holder, or any reconnect while a block is open) is recovered only by later block
   completions; on a quiet network the first block after a pause, or the last before it, can sit undelivered at a BN
   for the length of the quiet window or several wake cycles.
2. The BN's own 120-minute idle reaper closes every publish stream in a long quiet window and leaves the block node
   in exactly that orphaned state, on all BNs at once.
3. With multi-ack (`minAcksRequiredPerBlock` > 1) every observer is closed on wake.

On mainnet today the traffic floor makes multi-hour windows unlikely, so the exposure is mostly on low-traffic
networks (testnet, previewnet, private Hiero networks) and during mainnet incidents that stop block production for
more than 2 h. Pre-conditions worth requiring before enabling: a time-based resend/stall path on the BN, a CN cursor
that starts from its earliest unacked block, an in-band idle heartbeat on the publish stream (also resets the
reaper), the observer idle fix, and the `lastQuiescenceCommand` fix. None of these scenarios is covered by a test in
either repo (the only quiescence suite found is `QuiesceThenMixedOpsRestartTest`, which is not a block-node test).
