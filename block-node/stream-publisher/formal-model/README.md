<!-- SPDX-License-Identifier: Apache-2.0 -->

# `publishBlockStream` Quint Model Pilot

Pilot implementation for [hiero-ledger/hiero-block-node#4156](https://github.com/hiero-ledger/hiero-block-node/issues/4156): a small executable Quint model of one established Block Node and two Publishers, paired with an independent Java contract checker that replays model-generated ITF traces through the real `LiveStreamPublisherManager` and `PublisherHandler` classes.

## 1. Quick Start (Clean Checkout)

### Routine Java tests (no Quint required)

```bash
./gradlew :stream-publisher:test --tests "org.hiero.block.node.stream.publisher.PublishModelReplayTest"
```

Committed ITF traces live under [`../src/test/resources/publish-model/traces/`](../src/test/resources/publish-model/traces/) with provenance metadata in [`manifest.json`](../src/test/resources/publish-model/traces/manifest.json). Normal `./gradlew :stream-publisher:test` and `./gradlew check` runs execute `PublishModelReplayTest` completely offline without Quint. Every default test asserts protocol-compliant behavior so landing a production fix never turns the ordinary test suite red.

### Opt-in baseline defect characterizations against `main`

Known-baseline defects on `main` are isolated in `PublishModelBaselineDefectCharacterizationTest` and gated on `-DpublishModel.characterizeBaselineDefects=true`:

```bash
./gradlew :stream-publisher:test \
  --tests "org.hiero.block.node.stream.publisher.PublishModelBaselineDefectCharacterizationTest" \
  -DpublishModel.characterizeBaselineDefects=true
```

When a fix lands in production, promote the corresponding trace into `PublishModelReplayTest` asserting `report.passed() == true` as a permanent regression test.

### Full Quint + Java pilot run (pinned Quint `0.33.0`)

```bash
./block-node/stream-publisher/formal-model/run-pilot.sh
```

Options:

- `--fuzz` — generates fresh randomized seeds, writes a per-run `manifest.json`, verifies `#meta.status == "violation"` for every witness trace, and replays them through Java asserting each named outcome.
- `--check-baseline-defects` — also runs the opt-in `PublishModelBaselineDefectCharacterizationTest` suite.
- `--skip-gradle` — runs only Quint typecheck, tests, invariant checks, and witness generation.

The runner reads the pinned version from [`quint-version.txt`](quint-version.txt) (`0.33.0`) and falls back to `npx --yes @informalsystems/quint@0.33.0` if local `quint` is absent or a different version.

## 2. Protocol Contract, Assumptions, and Policy Boundaries

### 2.1 Scope and Managed Range Start

- **Established Block Node:** Starts with a contiguous verified and stored prefix `0..BASE_BLOCK` (`BASE_BLOCK = 8` in pilot instances). The live managed range therefore starts at block **9** (directly mirroring the blocks 9 and 10 example in [`publish-block-stream.md`](../../../docs/design/communication-protocol/publish-block-stream.md)).
- **Two Publishers:** `pubA` and `pubB`, each on its own `PublisherHandler` and `TestResponsePipeline<PublishStreamResponse>`, with explicit disconnect and reconnect transitions. Either publisher may win any block race; the contract checker compares ordering only where the protocol requires it.
- **Separated Lifecycle Events (with per-block forwarder gating):**
  1. `actSendHeader(p, n)` — publisher offers `BlockHeader(n)`.
  2. `actSendEnd(p, n)` — publisher sends body + `BlockProof(n)` and `BlockEnd(n)` (transfer complete, *not* yet forwarded, verified, or stored). True completion order is recorded in both Quint (`completionOrder`) and Java (`ReplayReport.completionOrder()`).
  3. `actForward(n)` — `MessagingForwarderTask` is gated per block at the `TestBlockMessagingFacility` boundary so block `n + 1` stays in `queueByBlockMap` until its own `actForward(n + 1)` step runs, and every observed forward step is asserted against the trace.
  4. `actVerifyOk(n)` / `actVerifyFail(n, kind)` — verification succeeds (respecting `OrderingRules`: `n <= lastVerified + 1`) or fails (`BAD_BLOCK_PROOF`, `CANCELLED`, `UNKNOWN_ERROR`).
  5. `actPersistOk(n)` / `actPersistFail(n)` — storage reports success (updating the fixture's independent `storedBlocks` record and `SimpleInMemoryHistoricalBlockFacility`) or failure (`PERSISTENCE_FAILED`).
  6. `actDrainScheduled()` — drains pending delayed shutdown tasks on `ScheduledBlockingExecutor`.
  7. `actRecvReply(p)` — publisher observes replies from its `TestResponsePipeline`.

### 2.2 Cumulative ACK Contract

Within the managed range `[BASE_BLOCK + 1 .. N]`:

- **Soundness (`EARLY_ACK`):** A `BlockAcknowledgement(N)` promises that **every** block `b` with `BASE_BLOCK + 1 <= b <= N` has been **both verified and stored**. `PublishContractChecker` checks this strictly against its own `verifiedBlocks` and `storedBlocks` sets, never against `LiveStreamPublisherManager.getLatestBlockNumber()`.
- **Obligation (`MISSING_REQUIRED_ACK` / `UNEXPECTED_STREAM_TERMINATION`):** Clean scenarios explicitly name the publishers expected to remain open and receive a covering `BlockAcknowledgement(A)` with `A >= M` for the contiguous verified+stored prefix `M`. Replacing the final ACK with `EndOfStream(ERROR)` is rejected as both `UNEXPECTED_STREAM_TERMINATION` and `MISSING_REQUIRED_ACK`.
- **Monotonicity (`NON_MONOTONIC_ACK`):** On a single stream, `BlockAcknowledgement.block_number` must never decrease.

### 2.3 Storage Callback Ordering Assumption

Storage callback ordering is an explicit model parameter (`IN_ORDER_STORAGE`):

| Mode | Assumption | What the pilot observes on `main` |
|---|---|---|
| `IN_ORDER_STORAGE = true` | Storage delivers `PersistedNotification` in ascending verified block order. | Clean two-publisher schedules pass. However, a storage failure on block 9 followed by a later block 10 success still violates `EARLY_ACK` (**D1 / M1**), and stall/verification failures expose **D2, D4 (at quiescent boundary), D5, D6**. |
| `IN_ORDER_STORAGE = false` | Storage may report `PersistedNotification(10, true)` before `PersistedNotification(9, ...)` once both blocks are forwarded and verified. | Immediately violates `EARLY_ACK` (**D3**): `MessagingForwarderTask` removes block 9 from `queueByBlockMap` at forward time, so `correctForResendAndStreaming(10)` returns `10` while block 9 is not stored. |

### 2.4 Protocol Requirement vs. Implementation Policy

| Rule | Classification | Source |
|---|---|---|
| Cumulative ACK covers every block in `[managedStart .. N]` (`EARLY_ACK`) | **Protocol MUST** | `block_stream_publish_service.proto` (lines 274–288), `publish-block-stream.md` (lines 244–245) |
| Clean connected publisher stays open and receives covering ACK (`MISSING_REQUIRED_ACK`, `UNEXPECTED_STREAM_TERMINATION`) | **Protocol SHALL** | `block_stream_publish_service.proto` (lines 227–228, 274–277) |
| Never send `ResendBlock` for an already-acknowledged block (`RESEND_OF_ACKNOWLEDGED_BLOCK`) | **Protocol SHALL NOT** | `block_stream_publish_service.proto` (lines 347–348) |
| `ResendBlock(b)` must follow a prior `SkipBlock(b)` for an unacknowledged block (`UNSOLICITED_RESEND`) | **Protocol SHALL** | `block_stream_publish_service.proto` (lines 345–346) |
| `SkipBlock(b)` must match the most recently sent `BlockHeader` on that connection (`SKIP_BLOCK_MISMATCH`) | **Protocol MUST** | `block_stream_publish_service.proto` (lines 331–332) |
| A `SkipBlock(b)` on a healthy connection settles with covering `Ack(>= b)` or `ResendBlock(b)` (`UNSETTLED_SKIP`) | **Protocol SHALL** | `block_stream_publish_service.proto` (lines 233–236, 315–317) |
| `EndOfStream` is final and sent at most once (`RESPONSE_AFTER_END_OF_STREAM`) | **Protocol SHALL** | `block_stream_publish_service.proto` (lines 229–231, 391–395) |
| `EndOfStream(BAD_BLOCK_PROOF)` targets the failing supplier (`WRONG_SUPPLIER_TERMINATED`) | **Protocol / Design** | `publish-block-stream.md` (lines 195–198, 288–291) |
| Stall timeout threshold `MaxFutureBlocksBeforeStalled = 3` (`PREMATURE_RESEND_TIMEOUT`) | **Implementation policy** (protocol floor: >= 2 block times) | `publish-block-stream.md` (lines 248–256), `PublisherConfig.java` |
| Duplicate skip window `duplicateBlockSkipWindow = 5` | **Implementation policy** | `PublisherConfig.java` |
| Stale resend pruning `staleResendPruneBuffer = 100` | **Implementation policy** (not tripped within bounded pilot window) | `PublisherConfig.java` |

## 3. Baseline Defect Characterizations Against `main`

Every characterization below is generated by `PublishAckRetryModel.qnt` (except `D1b`/`D5b`, which are short handwritten variants) and independently caught by `PublishContractChecker` when replayed against the real Java `LiveStreamPublisherManager` and `PublisherHandler` on `main`:

| ID | Violation Kind | Summary & Scope | Trace (Seed) | Tracking / Status |
|---|---|---|---|---|
| **D1 / D1b (M1)** | `EARLY_ACK` | `PERSISTENCE_FAILED` (or `END_ALL` verification failure) calls `endAllHandlersAndClearTracking`, clearing tracking for block 9; already-forwarded block 10 later persists and emits `Ack(10)` while block 9 is unstored. | `defect_d1_persist_fail_early_ack.itf.json` (`0x4156d001`) | Fixed in fork PR #1 (flips to PASS) |
| **D2 (M3)** | `PREMATURE_RESEND_TIMEOUT` | `getActionForHeader` stores `lastPersistedBlockNumber` (not the live tip) in `activeResendBlocks`, so the first later block completion evicts the active re-sender with `EndOfStream(TIMEOUT)`. | `defect_d2_premature_resend_timeout.itf.json` (`0x4156d002`) | Fixed in fork PR #1 (flips to PASS) |
| **D3** | `EARLY_ACK` | Executable Java evidence for the out-of-order storage callback case already documented as unaddressed in fork PR #1: after `MessagingForwarderTask` forwards block 9 and removes it from `queueByBlockMap`, `PersistedNotification(10, true)` triggers `Ack(10)` while block 9 is not stored. | `defect_d3_ooo_storage_early_ack.itf.json` (`0x4156d003`) | Documented unaddressed in fork PR #1; still caught on PR #1 |
| **D4** | `UNSETTLED_SKIP` | Quiescent-boundary characterization: in `defect_d4_unsettled_skip.itf.json`, `pubB` completes block 9, `pubA` wins block 10, `pubB` receives `SkipBlock(10)`, and block 9 fails verification with `CANCELLED` (leaving block 9 awaiting resend). When traffic stops at the schedule boundary (no further `endOfBlock()`), `pubB`'s `SkipBlock(10)` remains unsettled with neither `Ack(>= 10)` nor `ResendBlock(10)`. (Separately, `PublishModelReplayTest` includes a handwritten continued-traffic example where `pubB` receives `SkipBlock(9)` and completing block 11 emits `ResendBlock(9)` and settles the skip.) | `defect_d4_unsettled_skip.itf.json` (`0x4156d004`) | Quiescent-boundary behavior (related to BN-side M2); still caught on PR #1 |
| **D5 / D5b** | `RESPONSE_AFTER_END_OF_STREAM` | After `EndOfStream(BAD_BLOCK_PROOF)` (`immediate=false` leaves handler registered) or during the 10 ms delayed shutdown of `EndOfStream(TIMEOUT)` (**D5b**), a subsequent `handlePersisted` broadcasts `BlockAcknowledgement` on the already-ended stream. | `defect_d5_response_after_eos.itf.json` (`0x4156d005`) | New Java reproduction; still caught on PR #1 |
| **D6** | `WRONG_SUPPLIER_TERMINATED` | Executable Java evidence for the supplier-attribution defect tracked in `hiero-ledger/hiero-block-node#3436`: `pubA` supplies block 10 (`CANCELLED`, retaining `10` in `unacknowledgedStreamedBlocks`); `pubB` resends block 10 and fails with `BAD_BLOCK_PROOF`. Iterating `handlers.values()` in ID order kills innocent `pubA` and leaves bad supplier `pubB` connected. | `defect_d6_wrong_supplier.itf.json` (`0x4156d006`) | Tracked in `hiero-block-node#3436`; still caught on PR #1 |

## 4. Failure Record Format

Every generated replay failure prints a self-contained record via `PublishContractChecker.ReplayReport.formatReport()`:

```text
=== Publish Contract Replay Report ===
Status:        FAIL (1 violation(s))
Trace:         defect_d1_persist_fail_early_ack.itf.json
Model rev:     7463294a1c03
Quint version: 0.33.0
Instance:      est_persist_fail_2pub
Property:      AckSound
Bounds:        pubs=2, base=8, max=10, stallK=3, maxFaults=1 (persistFail), maxSteps=40
Seed:          0x4156d001
Storage mode:  IN_ORDER
Verified set:  [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
Stored set:    [0, 1, 2, 3, 4, 5, 6, 7, 8, 10]
Completions:   [9, 10]
Forwards:      [ForwardedEvent[stepIndex=6, blockNumber=9], ForwardedEvent[stepIndex=8, blockNumber=10]]
First failure: [EARLY_ACK] step #16 pub=pubB conn=2 block=10
Reply fact:    unexpected BlockAcknowledgement(10)
Detail:        BlockAcknowledgement(10) covers blocks not yet verified/stored: missingStored=[9], missingVerified=[]
```

## 5. Maintainer Review & Comparison with a Plain JUnit Table

### Comparison: Quint Pilot vs. Plain JUnit Table of Event Orderings

| Dimension | Plain JUnit Table | Quint Model + Java Replay Pilot |
|---|---|---|
| **Independent oracle (`PublishContractChecker`)** | Reusable directly without Quint | Identical class (`PublishContractChecker`), independently useful either way |
| **Handwritten edge cases** | Low ceremony, fast to write when you already know the exact interleaving | Same via `PublishItfTrace` + `Step` helpers |
| **Multi-step interleaving discovery** | Only tests sequences an engineer thought to enumerate | Explored 2-publisher + reconnect + forward/verify/persist interleavings automatically; produced 10–22 step traces reproducing D1–D6 |
| **Upkeep cost** | Touch tests when behavior changes | Touch `PublishAckRetryModel.qnt` when `getActionForHeader`, `endOfBlock`, `blockIsEnding`, `handleVerification`, `handlePersisted`, `checkForStalledHandlers`, or `endAllHandlersAndClearTracking` changes (~7 functions) |
| **CI overhead** | Seconds | Offline Java replay ~15 s; optional Quint CI job ~60–90 s on publisher/proto changes |

### Maintainer Sign-Off Checklist (Acceptance Criterion 3)

- [ ] Confirm cumulative ACK semantics within `[earliestManagedBlock .. N]` and whether out-of-order storage (**D3**) should be guarded inside `LiveStreamPublisherManager` or guaranteed by storage plugins.
- [ ] Confirm desired behavior for **D4** (proactively pushing `ResendBlock` at quiescent boundaries vs. emitting on next `endOfBlock`), **D5** (blocking responses after `EndOfStream`), and **D6** (`hiero-block-node#3436`, tracking latest supplier per block).
- [ ] Assign an owner on the `stream-publisher` team to keep `PublishAckRetryModel.qnt` and `PublishContractChecker` in sync with protocol/manager changes, or adopt `PublishContractChecker` standalone with handwritten JUnit tables if the team prefers zero Quint upkeep.
