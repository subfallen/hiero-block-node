# Would a Quint model of the CN <-> BN publish protocol be valuable?

Scope: `publishBlockStream` between consensus nodes (CN, hiero-consensus-node @5c0d5a8c) and block nodes
(BN, hiero-block-node @232ca055). Companion file: [quint/BlockStreamPublish.qnt](quint/BlockStreamPublish.qnt). Paths beginning `traces/` below are relative to `quint/`.

Path shorthand: `LSPM` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java`,
`PH` = `.../PublisherHandler.java`, `VER/` = `BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/`,
`BNSC` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java`,
`BBS` = `.../BlockBufferService.java`, `MGR` = `.../BlockNodeConnectionManager.java`.

## 1. Recommendation

**Yes, recommended, with a narrow scope and a named owner.** Model the block-level arbitration and
acknowledgement core (who may send block N, who is told to skip / resend / go back, when the BN's cumulative ack
moves, what the CN drops on the strength of it, and what happens to all of that across disconnects and
restarts). Do not model transport, timing or throughput.

The evidence is the draft itself. It was written in one sitting from the code, typechecks, and its random
simulator produced, in seconds:

| # | What the model shows | Faults injected | Status against the code |
|---|---|---|---|
| M1 | BN acknowledges block N+1 although block N was never stored, after one persistence failure | 1 | every step traced to code; also found independently by code reading (see maps/spec-conformance.md 6.1); reproduced by unit test, fix proposed in https://github.com/subfallen/hiero-block-node/pull/1 (not merged) |
| M2 | Network-wide halt under back pressure: every CN parked, BN waiting for a block it never asks for | 0 on an empty BN; 1 bad proof, 1 CN crash, or 2 disconnects on an established BN | model-derived; same class as open issues BN#3772 / CN#27620; not yet reproduced against binaries |
| M3 | A publisher that is legitimately re-sending a block is evicted with `EndOfStream(TIMEOUT)` as soon as any later block completes | 0 | every step traced to code; the stored value is the ack watermark, the compared value is the tip; reproduced by unit test, fix proposed in https://github.com/subfallen/hiero-block-node/pull/1 (not merged) |
| M4 | On an empty BN, the cumulative ack can pass a block that is still in verification | 0 | model-derived; depends on a start-up rule the code documents as an accepted race |

M2 is the one that matters most for the `BLOCKS` cutover: it is a liveness failure of the whole network that
needs no misbehaving party, and it is the kind of bug that tests reach only by luck because it needs a specific
order of four independent events.

Why not "strongly recommended": M2 and M4 have not been run against the real code yet (M1 and M3 were reproduced by unit tests, see section 7), the simulator is not
exhaustive, and a spec that nobody owns rots within two or three protocol changes. The value is conditional on
phase 2 below (replaying model traces against the existing deterministic unit harnesses).

## 2. What exists today

- No formal model in either repo. A search of both trees for `*.tla`, `*.qnt`, `*.als`, `*.pml` and for the words
  TLA+, Quint, Apalache, jqwik, QuickTheories, Jepsen and Antithesis in Java, Markdown, Gradle and YAML files
  returned nothing.
- No model-based or property-based tests of the protocol. BN unit tests drive handlers from one thread with
  manually pumped executors; no test runs two handlers concurrently (maps/bn-tests.md 2.1). The CN simulator
  acknowledges on `EndOfBlock` with no verification or persistence step and never applies read-side flow control
  (maps/cn-tests.md 4). The BN simulator ignores `BehindPublisher` and regenerates any block on `ResendBlock`
  (maps/bn-tests.md 3). So the interleavings the model explores are exactly the ones no existing layer reaches.
- The protocol text disagrees with the implementation in a dozen places (maps/spec-conformance.md 8), which is
  the usual sign that there is no single precise statement of intended behaviour.

## 3. What model checking is good for here, and what it is not

Good fit (state-machine properties over interleavings):

| Property family | Why tests miss it |
|---|---|
| Ack watermark soundness vs. what the BN really stores | needs a failure between verification and persistence, with a later block already past verification |
| Resend bookkeeping (`blocksToResend`, `activeResendBlocks`) vs. reconnects | needs a resend scheduled when no publisher will send another `end_of_block` |
| Multi-publisher arbitration: first header wins, skip, stall reclaim | needs 2+ publishers at different positions plus a slow one |
| CN cursor vs. responses that move it (`SkipBlock`, `ResendBlock`, `BehindPublisher`, ack jump) | worker and response thread race on one atomic |
| BN restart / CN restart mid-block | watermark re-seeding from storage vs. in-memory gaps |
| Back-pressure liveness (GRPC writer mode) | a halt is a global state, not a failing assertion in one process |

Poor fit, keep in tests and chaos runs: send timeouts and the same-stream block restart, HTTP/2 window and
socket behaviour, the BN message-budget and penalty arithmetic, cool-down durations, WAN latency cliffs
(CN#27604), throughput, memory growth, fsync durability, thread-safety of individual fields. The model treats
all of these as "a disconnect can happen at any time".

## 4. The draft model

`BlockStreamPublish.qnt`, about 910 lines of model plus instances and tests (1,191 lines in all).

| Element | Content |
|---|---|
| Actors | N CNs, M BNs (instances use 1-2 of each) |
| CN state | `opened`, `closed`, `buf` (buffer key set), `acked` (global watermark), `bn`, `cursor` (`streamingBlockNumber`), `cur` + `hdrSent` (worker-private block) |
| BN state | `stored`, `lastPersisted` (ack watermark), `nextUnstreamed`, `lastVerified`, `inflight` (queue map with owner and end marker), `fwdCur` (sticky forwarder), `forwarded`, `verified`, `toResend`, `activeResend`, `persistedAhead`, per-CN handler presence and current block |
| Channels | one FIFO request list and one FIFO response list per CN connection |
| Requests | `Header(n)`, `End(n)` (items, proof and `BlockEnd` collapsed) |
| Responses | `Ack`, `Skip`, `Resend`, `Behind`, `EndOfStream(code, block)` - the five real kinds |
| CN actions | open block, close block, prune, connect (start at `next_expected_block` or at latest produced), worker switch, send header, send end, receive response, disconnect, crash-restart |
| BN actions | receive request (header decision table, end-of-block), forward, verify ok, verify fail (3 policy classes), persist ok, persist fail, backfill, crash, restart |
| Fault budget | `MAX_FAULTS` and a set of enabled fault kinds per instance, so a violation can be attributed |

Abstractions, all stated at the top of the file: block content and proofs are not modelled; time is
nondeterministic; one streaming connection per CN; disconnect is atomic on both sides; flow control, TLS and
observer connections are out; config values are scaled down (`BUFFER_MAX` 2-3 instead of 150, `STALL_K` 1 instead
of 3, `SKIP_WINDOW` 1 instead of 5, `STALE_RESEND` 3 instead of 100).

Two things I learned only by having to write the transitions down:

- `clearObsoleteQueueItems(blockToAcknowledge)` (LSPM:617, 758-775) cannot remove anything in sequential
  execution: `correctForResendAndStreaming` (LSPM:715-728) returns a value below the lowest key of
  `queueByBlockMap` whenever that key is at or below the persisted block, so the `headMap` it scans is empty.
  Confidence medium (a concurrent insert between the two calls could make it non-empty).
- Blocks that have been handed to verification are in none of the three sets that clamp the ack
  (`queueByBlockMap`, `activeResendBlocks`, `blocksToResend`); the forwarder removes the queue when it sends the
  proof (LSPM:1588). Ack soundness for them rests entirely on verification ordering (`VER/session/OrderingRules.java`).
  M1 and M4 are the two cases where ordering does not cover it.

## 5. Properties

Safety invariants (all are `val`s in the spec):

| Name | Statement | Expected |
|---|---|---|
| `AckSound` | for every BN, every block `<= lastPersisted` is in `stored` | must hold; this is the proto's "all blocks <= N" promise |
| `StoredContiguous` | a BN's stored blocks form a gap-free prefix | must hold on the live path |
| `CnAckTruthful` | every block `<=` a CN's `acked` is stored on some BN | must hold; the CN prunes on it |
| `NoBlockLost` | every closed block is stored on some BN or still in some CN buffer | must hold with back pressure on; violated by design in `FILE_AND_GRPC` (unacked blocks are dropped, BBS:958-982) |
| `BackpressureKeepsUnacked` | with back pressure on, a CN never drops an unacked block | must hold |
| `WatermarkOrder` | `lastPersisted <= nextUnstreamed` | must hold |
| `ResendAboveAck` | no entry of `toResend` is at or below the ack watermark | must hold |
| `HandlerOwnsItsBlock` | a queue for the block a handler is on belongs to that handler | must hold; the code never checks ownership in `blockIsEnding` / `endOfBlock` (LSPM:327-370) |
| `NoOrphanInFlight` | every un-ended queued block has a live handler working on it | must hold, or the head-of-line forwarder blocks for good |

Deadlock predicates (state predicates, so the simulator can check them):

| Name | Statement |
|---|---|
| `NoBackpressureDeadlock` | never: every CN is parked by back pressure with nothing to send or read, every BN has no enabled internal step, and unacked blocks remain |
| `NoResendStarvation` | never: the above, and the BN has a block scheduled for resend that no reconnecting CN would offer (not the CN's latest block, below `next_expected_block`) |

Liveness (written as `temporal` formulas; need a fairness-aware checker, not checked here):

- `EventuallyAllDone`: with weak fairness and finitely many faults, every block is eventually stored on every BN
  and acknowledged to every CN.
- `EveryClosedBlockStored`: every block a CN closes is eventually stored on some BN.

Properties to add in phase 1: "a `SkipBlock`ed block is eventually acked or re-requested" (proto lines 232-236),
"`Ack` numbers on one stream never decrease", "after BN restart the first accepted header is `lastPersisted+1`",
and "a CN never rewinds below `earliest`" for the `TOO_FAR_BEHIND` paths.

Witnesses (reachability, checked by asking for a violation of the negation): `NotAllDone` (a full happy path is
reachable in every instance) and `NoResendInFlight` (the skip / stall / resend machinery is reachable without
faults).

## 6. What was run, and what came out

Tool: quint 0.33.0 already on PATH, rust evaluator v0.7.0 and Apalache 0.62.1 already present in the local Quint installation.
Nothing was installed.

- `quint typecheck BlockStreamPublish.qnt`: passes.
- `quint test --main=tests BlockStreamPublish.qnt`: 4 of 4 scenario tests pass (`happyPathTest`, `multiPublisherSkipTest`,
  `persistFailureAckGapTest`, `resendStarvationTest`). The last two pin current behaviour that violates an
  invariant; they are regression scenarios whose expectation flips when the code is fixed.
- `quint run` (random simulation, 30,000 to 150,000 traces of up to 150-250 steps per invariant):

| Instance | Faults allowed | Violations found | Not found (evidence only) |
|---|---|---|---|
| `est_nofault_1cn_1bn` (established BN, 1 CN) | none | none | all 11 |
| `est_nofault_2cn_1bn` (established, back pressure) | none | none | all 11, including the deadlock at 150,000 x 250 |
| `est_nofault_fg_2cn_1bn` (established, `FILE_AND_GRPC`) | none | `NoBlockLost` (by design) | `AckSound`, `CnAckTruthful`, `NoOrphanInFlight` |
| `nofault_2cn_1bn` (empty BN) | none | `AckSound`, `StoredContiguous`, `CnAckTruthful`, `NoBlockLost`, `NoBackpressureDeadlock`, `NoResendStarvation` | the 5 structural ones |
| `est_persistfail_2cn_1bn` | 1 persistence failure | `AckSound`, `StoredContiguous`, `CnAckTruthful`, `NoBlockLost`, both deadlocks | structural |
| `est_verifyfail_2cn_1bn` | 1 verification failure | both deadlocks | ack soundness, structural |
| `est_cncrash_2cn_1bn` | 1 CN crash | both deadlocks | ack soundness, structural |
| `est_disconnect_2cn_1bn` | 2 disconnects | `NoBackpressureDeadlock` | the rest |
| `est_bncrash_2cn_1bn` | 1 BN crash | none (100,000 x 200) | all |
| `bp_2cn_2bn` (2 BNs, backfill) | 2 mixed | `AckSound`, `NoBackpressureDeadlock` | the rest |

Counterexamples are 29 to 64 steps long; eight are kept as ITF JSON under `traces/`, and `traces/acts.py`
prints one line per step (`python3 traces/acts.py <trace.itf.json>`; it needs `traces/show.py` beside it).

Second pass (independent re-run after re-reading the cited code): typecheck and the 4 tests pass again; 13
instance/invariant pairs were re-simulated and agree with the table (fresh traces in `traces/rerun/`). The
random search is uneven: most violations appear within 0.1-6 s, but the CN-crash starvation needed about
200,000 samples (20 s) and was missed at 30,000. A CI budget must be set per instance, and a "not found" at a
small budget means little. The transitions were re-checked against `getActionForHeader`, `endOfBlock`,
`blockIsEnding`, `handlePersisted`, `correctForResendAndStreaming`, `checkForStalledHandlers`,
`endAllHandlersAndClearTracking`, `initializeBlockNumbers` (LSPM), `handleEndOfBlock` (PH),
`handleEndOfStream` / `handleSkipBlock` / `handleResendBlock` / `switchBlockIfNeeded` / `maybeAdvanceBlock`
(BNSC), `BlockNode.wantedBlock`, `OrderingRules`, `ResultOrderingManager` and `SessionResultHandler`; no
divergence was found beyond the abstractions listed in the spec header. Config defaults confirmed from the
config records: CN `blockStream.streamMode=BLOCKS`, `writerMode=FILE_AND_GRPC`, `buffer.maxBlocks=150`,
`ackedBlocksToRetain=10`, `wantedBlockExpirationMillis=2000`; BN `MaxFutureBlocksBeforeStalled=3`,
`staleResendPruneBuffer=100`, `duplicateBlockSkipWindow=5`, `publisherUnavailabilityTimeout=300`,
`verification.allSourcesRequireOrdering=true`.

Tractability:

- Simulator: about 9,000 traces/s (2 CN, 1 BN, 150 steps) and about 4,500 traces/s (2 CN, 2 BN) on a developer laptop.
  Every violation above was found in under 6 s. A CI job of 1-2 minutes per instance is realistic.
- Sensible bounds: 2-3 CNs, 1-2 BNs, 5-6 blocks, buffer 2-3, at most 2-3 faults. Two publishers are enough for
  every arbitration branch; a third matters only for "resend claimed by a third party" and is still fine for
  the simulator.
- Apalache (`quint verify`): fails on the full file because the 13 instance modules flatten to more than its
  20 MB JSON limit. On a copy holding one instance (1 CN, 1 BN) it works: 4 steps in 8 s, 8 steps in 23 s; a
  12-step run was still going after several minutes when this was written. With counterexamples at 30+ steps,
  bounded checking of this encoding is not practical. Exhaustive checking needs either coarser atomic steps
  (merge worker switch / send / receive, about 3x shorter traces), an inductive invariant for Apalache, or TLC
  on the output of `quint compile --target tlaplus` (not tried). Treat that as phase 3.

## 7. The findings in detail

Confidence is my confidence that the real code behaves as the model does.

### M1. One persistence failure makes the BN acknowledge past a missing block (confirmed by unit test)

Reproduced on 2026-11-28 against `LiveStreamPublisherManager` at commit 232ca055 by
`PublishProtocolRegressionTest.MissingBlockTests.storageFailureMustNotAcknowledgePastTheMissingBlock` (stream-publisher tests,
failing before the fix, passing after): after `persisted(1, failed)` then `persisted(2, ok)` the manager reports block 2 as
acknowledged, sends `BlockAcknowledgement(2)` to a reconnected publisher, and answers that publisher's
block 1 header with `SkipBlock(1)`. The test drives the manager with synthetic notifications; that the
storage plugin goes on to write block 2 is from reading `BlockFileRecentPlugin.handleVerification`, which
writes each verified block with no check on the previous one, and is not itself tested.

Fix proposed on 2026-11-28 in https://github.com/subfallen/hiero-block-node/pull/1 (branch `fix/publisher-reset-missing-blocks-and-resend-stall`; not merged, so the baseline 232ca055 still has the defect): a reset now copies every block it would otherwise
forget (the failed block, blocks awaiting or undergoing resend) into `blocksKnownMissing`, which holds
acknowledgements below the lowest entry and makes publishers restart there. This also covers resets caused by
a verification failure. Covered by `PublishProtocolRegressionTest.MissingBlockTests`.

Trace `traces/est_persistfail_2cn_1bn_AckSound.itf.json`, 29 steps; also `persistFailureAckGapTest`.

1. Blocks 1 and 2 are streamed and forwarded. Block 1 verifies; `lastVerifiedBlock` advances at verification
   time, before persistence reports (`VER/session/SessionResultHandler.java:279-290`).
2. Persistence of block 1 fails: `endAllHandlersAndClearTracking(1, PERSISTENCE_FAILED)` clears every tracking
   set and sets `nextUnstreamed = 1` (LSPM:648-651, 673-700). Nothing remembers that block 1 is missing.
3. Block 2 is now allowed to verify (`2 <= lastVerified + 1`, `VER/session/OrderingRules.java`) and persists.
4. `handlePersisted(2)`: `2 > lastPersisted`, no in-flight queue, no resend entry, so `Ack(2)` is broadcast and
   `nextUnstreamed` becomes 3 (LSPM:597-646).
5. The CN takes the number as is (`BBS.acknowledgeBlock`, BBS:531-550; `block_root_hash` is never read) and
   prunes block 1 once it is outside the 10-block retention.

Not modelled and worth checking in a test: whether the storage plugin that failed block 1 really goes on to
write block 2.

### M2. Resend starvation: a full halt under back pressure (confidence: medium)

Traces `traces/nofault_NoBackpressureDeadlock.itf.json` (0 faults, empty BN),
`traces/est_verifyfail_2cn_1bn_NoResendStarvation.itf.json` (1 bad proof),
`traces/est_cncrash_2cn_1bn_NoResendStarvation.itf.json` (1 CN crash),
`traces/est_disconnect_2cn_1bn_NoBackpressureDeadlock.itf.json` (2 disconnects); also `resendStarvationTest`.

Three facts combine:

- The BN tells publishers it needs block N again only through `ResendBlock`, and `ResendBlock` is produced in
  exactly one place: the reply to a handler's own `end_of_block` (LSPM:345-347, PH:685).
- A new stream starts at the BN's `next_expected_block`, which is `nextUnstreamed` (LSPM:1153-1170), a value
  above every block scheduled for resend; or, if the status probe is older than 2 s, at the CN's latest
  produced block (BNSC:1175-1184, `BlockNode.java:560-575`). A header there gets `SkipBlock`, not ACCEPT, and
  the `BlockEnd` that follows a skipped header is ignored (PH:652-659).
- With `streamMode=BLOCKS` and `writerMode=GRPC`, a CN with `maxBlocks` unacknowledged blocks stops producing
  (BBS:722-746), so it will never send another `end_of_block`.

Resulting state: the BN holds `blocksToResend = {N}`, which clamps every ack below N (LSPM:715-728); every CN
is parked with its cursor on a block it is not allowed to produce; nobody speaks. In the established-BN traces
blocks N+1.. sit in verification waiting for N. The CN's buffer-saturation switch does not help when the other
BNs are in the same state or there is one BN, because the reconnect uses the same start rule.

Smallest established-BN trigger found: one `BAD_BLOCK_PROOF` for a block whose successors are already
streamed, while the CNs are within one block of saturation. On a real network "within one block of saturation"
means BN acks lagging by close to 150 blocks, so this is a failure-under-stress scenario, not a steady-state
one. It does not occur in `FILE_AND_GRPC`, where production continues and the next `end_of_block` carries the
`ResendBlock`.

Ways out that exist in the code, and why they are not sufficient: (a) backfill from a peer BN that stores
block N clears the entry (`handlePersisted` removes N from `blocksToResend`, LSPM:605) - this needs a peer
that has N and a backfill plugin that is configured and running, so it does not help a single-BN deployment
or a set of BNs that all lost N; (b) the BN `publisherUnavailabilityTimeout` (default 300 s) fires only when
no handler is registered and only emits a status notification (LSPM:940-946, 1743-1750) - in the halt the
CNs are still connected and idle, and the callable does not touch resend tracking either way; (c) a BN
restart clears the resend set and re-seeds `nextUnstreamed = last stored + 1` (LSPM:905-934), which is why
the `bnCrash` instance shows no violation. In the established-BN traces blocks N+1.. are held in verification
and not stored, so a manual BN restart is a working operator remedy there: reconnecting CNs are asked for N,
which back pressure has kept in their buffers. Nothing in the code performs that restart on its own.

Open issues BN#3772 / CN#27620 describe a field observation of the same shape (CNs blocked for hours, BNs not
acknowledging what they hold). I have not established that it is the same root cause.

Fix directions the model can evaluate before anyone writes Java: publish `min(blocksToResend, nextUnstreamed)`
as `next_expected_block`; or send `ResendBlock` when a handler connects or goes idle; or have the CN start a
new stream at its earliest unacknowledged block, which is what the BN design doc already says
(docs/design/communication-protocol/publish-block-stream.md, "resume from earliest available un-acknowledged
block").

### M3. The resend holder is evicted by the first later completion (confirmed by unit test)

Reproduced on 2026-11-28 at commit 232ca055 by
`PublishProtocolRegressionTest.resendHolderMustNotBeEvictedByFirstLaterCompletion` (failing before the fix, passing after): a
publisher that has just had its resend header for block 0 accepted receives `EndOfStream(TIMEOUT)` when a
third publisher completes block 5. A control test with the resend finished first passes.

Fix proposed on 2026-11-28 in https://github.com/subfallen/hiero-block-node/pull/1 (same branch; not merged, so the baseline 232ca055 still has the defect): the stall reference for a resend is now the live tip
when the resend header was accepted. Covered by `PublishProtocolRegressionTest.ResendAllowanceTests`.

Visible in `traces/nofault_NoBackpressureDeadlock.itf.json` at the step where `bnPersistOk` sends
`EndOfStream(TIMEOUT)` to the CN that is re-sending block 0.

`getActionForHeader` records `activeResendBlocks.put(N, lastPersistedBlockNumber)` (LSPM:1107).
`checkForStalledHandlers(M)` reclaims a live resend when `M > activeResendBlocks.get(N) + MaxFutureBlocksBeforeStalled`
(LSPM:855-861). `lastPersisted` is at most N-1 because the pending resend clamps it, while M is a tip block. A
stall-triggered resend exists only once the tip is past N+3, so the first `end_of_block` from another
publisher, or the first persisted notification, that arrives while N is being re-sent ends the re-sender's
stream and reschedules N. The log text ("the live tip advanced past the configured limit while streaming")
suggests the tip at claim time was meant. Whether it bites depends on the re-send finishing between two
completion events (about one block period), which is likely for small blocks and unlikely for multi-megabyte
blocks over a WAN.

### M4. Empty BN: the ack passes a block still in verification (confidence: medium-low)

Trace `traces/nofault_acksound.itf.json`, 45 steps, no faults.

On a BN with no stored blocks `lastVerifiedBlock` is -1 and the first successful verification sets it,
whatever its number (`VER/session/ResultOrderingManager.java:72-81`; the comment calls the resulting gap
acceptable). If the first block's ACCEPT holder stalls or drops, later blocks verify and persist first, the
first block is re-sent and handed to verification, and the next persisted block is acknowledged with nothing
clamping it (section 4, second bullet). The window closes when the first block persists; it becomes permanent
if that block then fails or the BN restarts (restart seeds the watermark from the end of the last stored
range, LSPM:905-915). Applies to new BN deployments and to a BN restarted with a wiped volume.

### What held

`HandlerOwnsItsBlock`, `NoOrphanInFlight`, `WatermarkOrder`, `ResendAboveAck` and `BackpressureKeepsUnacked`
were never violated in any instance. A BN crash-restart alone produced no violation: restart resets
`nextUnstreamed` to `lastPersisted + 1`, so reconnecting CNs are asked for the right block. That contrast is
itself useful: the BN recovers better from losing all its memory than from keeping a resend entry.

## 8. Keeping the model connected to the code

Without this the spec is documentation. With it, it is a test generator.

1. `quint run --mbt --out-itf=...` writes each trace as ITF JSON with the action name and its nondeterministic
   picks per step (`mbt::actionTaken`, `mbt::nondetPicks`). The kept traces in `traces/` are in that form.
2. BN side first, because a deterministic harness already exists: `LiveStreamPublisherManagerTest` builds the
   manager on manually pumped executors and a non-blocking `TestResponsePipeline` (maps/bn-tests.md 2.1). A
   JUnit driver of roughly 300 lines maps `bnRecv(Header n)` to `handler.onNext(header batch)`, `bnRecv(End)`
   to an `end_of_block` request, `bnForward` to pumping the forwarder, `bnPersistOk/Fail` and `bnVerifyFail` to
   `handlePersisted` / `handleVerification` with a synthetic notification, `cnConnect/cnDisconnect` to
   `addHandler` / `onComplete`. After each step it compares `lastPersisted`, `nextUnstreamed`, the resend set
   and the responses in the pipeline with the model state.
3. CN side: drive `BlockNodeStreamingConnection` with a fake `Pipeline` in the existing unit setup: `cnRecv` to
   `onNext(response)`, worker actions to single `doWork()` iterations, and compare `streamingBlockNumber`, the
   buffer key set and `highestAckedBlockNumber`.
4. End to end, later: the CN `SimulatedBlockNodeServer` already has the levers the model's BN-side responses
   need (`sendSkipBlockImmediately`, `sendResendBlockImmediately`, `sendNodeBehindPublisherImmediately`,
   `sendEndOfStreamImmediately`, `updateSendingBlockAcknowledgements`; maps/cn-tests.md 2.4), so a trace can be
   replayed as a `BlockNodeOp` script against a real CN. The simulator cannot produce M1-M4 organically because
   it acks on `EndOfBlock`.
5. Audit findings become named `run` tests in the `tests` module (two are there already) and named ITF traces
   in the Java drivers. A fix is done when the model's invariant holds in simulation and the replayed trace
   passes.

Published replay libraries exist for Rust, TypeScript and Elixir (`quint-connect` and ports), not for Java;
ITF is plain JSON, so the Java reader is small.

## 9. Cost and risk

| Item | Estimate |
|---|---|
| Phase 1: harden this draft (review abstractions with BN and CN owners, add the four properties in section 5, a 3-CN instance, the drain-overlap of two connections per CN) | 1-2 engineer-weeks |
| Phase 2: BN-side ITF replay driver, then CN-side | 1-2 weeks each |
| Phase 3: exhaustive small-scope checking (coarser steps, TLC or Apalache with an inductive invariant), liveness under fairness | 2-3 weeks, optional |
| CI | typecheck + tests under 1 s; simulation 1-2 min per instance |
| Upkeep | touch the spec when `getActionForHeader`, `handlePersisted`, `checkForStalledHandlers`, `endOfBlock`, the BNSC response handlers or the buffer prune rule change; about 15 functions |

Skills: Quint reads like typed functional pseudocode; the transition functions in the draft are close to
line-by-line renderings of the Java. Engineers who can read the Java can review the spec. Writing temporal
properties and inductive invariants is specialist work and is confined to phase 3.

Risks: (a) spec rot if no one owns it, mitigated only by phase 2 making CI fail when code and model diverge;
(b) false confidence from "no violation found" in a random simulator; (c) false alarms from abstraction, which
is why every violation must be confirmed by a replay before it is filed as a bug; (d) two repos, two teams, one
spec: it should live next to the proto, which is the artifact both sides already share.

## 10. Alternatives

| Approach | Finds interleaving bugs in the design | Finds implementation bugs | Cost here | Comment |
|---|---|---|---|---|
| Quint (this proposal) | yes, before code changes | only through trace replay | low to start | executable, typed, simulator and Apalache from one source, ITF output for replay |
| TLA+ / PlusCal with TLC | yes, exhaustive at small scope | no | similar, steeper syntax | best exhaustive checker; Quint can compile to TLA+, so this is a back end, not a competitor |
| P language | yes | partial (P models can be tied to code) | higher | good for event-driven handlers; no existing use in these repos, weaker temporal tooling |
| Deterministic simulation testing (Antithesis-style, or an in-house seeded scheduler) | indirectly | yes, the real code | high (needs deterministic time, network and executors in both codebases) | the strongest long-term answer for implementation races such as the ones in maps/x-concurrency.md |
| Jepsen-style fault injection on a real cluster | sometimes | yes | medium, per campaign | complements the model: partitions, pauses and disk faults on Solo topologies; slow feedback, not exhaustive |
| Property-based tests (jqwik) of `LiveStreamPublisherManager` alone | partly | yes for that class | low | worthwhile regardless; cannot express CN + BN + reconnect properties such as M2 |

The model and the fault-injection work are complementary. The model says which four-event orderings are
dangerous; the chaos harness is then scripted to produce exactly those, instead of waiting for them.

## 11. Precedent

Checked by web search on 2026-11-28; I did not read the linked specs themselves. A second search confirmed
the Malachite, CometBFT, Interchain Security and ChonkyBFT entries; the Namada entry rests on the first
search only. No source was found showing the ChonkyBFT model driving tests against the implementation, so
count it as precedent for specification and model checking, not for trace replay.

- Malachite (BFT engine, Informal Systems / Circle): its repository states the consensus is specified in Quint
  and the Rust implementation is checked against it by model-based testing; the Quint site lists the spec and
  protocol tests as running in CI. https://github.com/informalsystems/malachite, https://quint-lang.org/docs/use-cases
- CometBFT: Quint specs of the gossip protocol and mempool rules are listed on the same page.
- Interchain Security (Cosmos Hub): ADR-011 describes a Quint model with model-based tests against the Go code.
  https://cosmos.github.io/interchain-security/adrs/adr-011-improving-test-confidence
- Namada: Informal's partnership notes list a Quint spec for redelegation and rewards that replaced a
  pseudocode model. https://github.com/informalsystems/partnership-heliax
- ChonkyBFT (ZKsync): the paper says the protocol was specified and model checked; secondary sources and Igor
  Konnov's profile attribute this to Quint and Apalache. https://arxiv.org/abs/2503.15380
- Also listed on the Quint use-case page: Tendermint reference spec, Solana Alpenglow, Espresso HotShot epoch
  change, several Neutron contracts.
- Replay tooling: `quint-connect` (Rust crate, December 2025) and TypeScript / Elixir ports. https://docs.rs/quint-connect

Most of this precedent is consensus and application logic. A data-plane replication protocol like this one is
a simpler target than BFT consensus: no Byzantine quorum reasoning, small state, short traces.

## 12. Phasing

1. Now: put `BlockStreamPublish.qnt` in front of the stream-publisher and CN streaming owners; confirm or
   refute M1-M4 with targeted unit tests (done for M1 and M3: both reproduced in `PublishProtocolRegressionTest`, fix proposed in https://github.com/subfallen/hiero-block-node/pull/1, not merged; M2 and M4 remain).
2. Before the `BLOCKS` cutover: phase 1 hardening, BN-side replay driver, simulation in CI. Use the model to
   compare candidate fixes for M2.
3. After: CN-side replay, scripted chaos scenarios derived from model traces, optional exhaustive checking.

## 13. Limits of this evaluation

- Random simulation only; no exhaustive result is claimed. "Not found" cells are evidence, not proofs.
- The model was written from code reading. Verification ordering and persistence are modelled from
  `OrderingRules`, `ResultOrderingManager`, `SessionResultHandler` and `VerificationServicePlugin:158,219-234`;
  I did not read the session eviction policy or the storage plugins' failure handling in full.
- The `badProof` action identifies the supplier by CN, not by handler instance, and ends its stream at once;
  the code marks the handler inactive and closes it on its next message (PH:345-387).
- Config values are scaled down; a property that depends on the real ratios (150-block buffer, 10 retained,
  100-block resend pruning) needs a dedicated instance.
- The draft omits the CN's second, draining connection, observer connections, state-sync reconnect holes in
  the CN buffer, and BN page-cache loss.
