# CN <-> BN block-stream publish protocol: audit report

Scope: `hiero-block-node` at `232ca055` and `hiero-consensus-node` at `5c0d5a8c`, audited 2026-11-28.
Goal: readiness of the consensus node (CN) to block node (BN) publish protocol for mainnet running on `blockStream.streamMode=BLOCKS`.

> This folder was first kept untracked (listed in `.git/info/exclude`). It contains unpatched security and
> denial-of-service findings for a public repository, so decide deliberately before sharing or committing it.

## How this was produced, and how far to trust it

- **Method:** 287 agents, static reading only. Nothing was built or run against either repo (the only thing executed was the Quint simulator on the draft model). After the audit, two of the model results (M1 and M3) were reproduced with unit tests against the block node; see the Quint section below.
  - 19 subsystem and cross-cutting auditors, then 8 follow-up auditors chosen by a completeness critic.
  - 3 comparative-research agents (other DLTs, log-replication systems, dissemination and availability schemes).
  - Every finding of medium severity or above, and every bug, concurrency, security or liveness finding, was handed to one or two independent verifiers told to refute it against the code.
- **Result:** 247 raw findings, 221 after de-duplication and verification.

| Final severity | Count |
|---|---|
| Critical | 0 |
| High | 11 |
| Medium | 97 |
| Low | 113 |

| Verification status | Count |
|---|---|
| Confirmed as stated | 29 |
| Partially confirmed (real, but description or severity corrected) | 150 |
| Unverified (low-severity observations, not re-checked) | 42 |
| Refuted | 1 |

- **Severity moved down a lot under verification.** Every finding first reported as critical was downgraded, mostly because the halt paths need a non-default setting (see the next section).
- **I spot-checked three load-bearing facts in the code myself:** the `streamMode` / `writerMode` defaults, the buffer defaults, and that `PublisherHandler.handleEndOfBlock` only logs a block-number mismatch. Everything else rests on the agents' reading.
- **Third-party caveat:** findings that depend on PBJ or Helidon internals were read against older source versions than the CN pins (0.14.0 / 4.3.4 against 0.16.2 / 4.5.4). They are marked medium confidence in the sections.
- **Model-derived results are not reproductions.** The Quint results M1 to M4 come from random simulation of a model written from the code. M1 and M3 were traced step by step to code and, after the audit, reproduced by unit tests at `hiero-block-node` `232ca055`; a fix is proposed in https://github.com/subfallen/hiero-block-node/pull/1 (not merged). M2 and M4 have not been run against code.

## The fact that orders everything

Back pressure from the block buffer into round handling exists only when `streamMode=BLOCKS` **and** `writerMode=GRPC`. The code defaults are `BLOCKS` and `FILE_AND_GRPC` (`CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:42-46`).

- **With the shipped defaults, a block node cannot stop consensus.** BN delivery is best effort: past 150 unacknowledged blocks (about 5 minutes at 2 s blocks) the CN silently drops them from the only source its gRPC path can serve. The durable copy is the local block file plus the external uploader. The residual risks are gaps on the BN tier, BN wedges needing a manual restart, per-node local file I/O failures, and loss across a freeze.
- **With `writerMode=GRPC`, every BN wedge becomes a CN halt.** The handle thread parks with no timeout after 150 unacked blocks (about 5 minutes) or 5 unproven blocks (about 10 s). Freeze and config transactions are blocked behind the same gate, and the saturated buffer survives restart. A wedge shared by CNs holding more than a third of stake is a network halt.

The recommendation that follows from this: cut over on `FILE_AND_GRPC` and treat `GRPC` as a separate, later rollout with its own gate.

## The eleven high-severity findings

| Id | Repo | Finding | Status |
|---|---|---|---|
| bn-publisher-handler-2 | BN | `EndOfBlock` is accepted without a `BlockProof` or with a mismatched number; the block is wedged, acks clamp at N-1, later blocks buffer without bound | confirmed |
| bn-publisher-handler-1 | BN | The aggregate flow-control pause can latch with 10 or more handlers, parking every `PublisherHandler` in `onNext` | partially confirmed |
| x-security-4 | BN | Block slots are released only by other blocks completing, never by time; header-only claims can advance `nextUnstreamed` | partially confirmed |
| x-security-2 | BN | One malformed item from any publisher ends every CN's stream (`END_ALL` is publisher-selectable) | partially confirmed |
| x-security-1 | BN | The publish endpoint accepts any TCP peer: no authentication, TLS, per-peer quota or throttle in-process | partially confirmed |
| bn-messaging-verify-persist-ack-1 | BN | Blocks are written in place with no fsync or atomic rename, and restart trusts file names; a crash mid-write leaves a truncated block the BN claims, acks and serves | partially confirmed |
| bn-messaging-verify-persist-ack-3 | BN | An RSA (wrapped-record-block) proof is accepted with a single valid signature at any block number, with no previous-hash linkage check | confirmed |
| bn-backfill-recovery-1 | BN | The TSS ledger id (root of trust for proofs) is adopted from unauthenticated peer BNs and unverified block 0 (opt-in path) | partially confirmed |
| gap-cn-wrb-precutover-stream-5 | BN | The RSA address book is static once loaded from file; one stale key rejects a whole wrapped record block | partially confirmed |
| cn-block-buffer-1 | CN | `BLOCKS` + `GRPC` back pressure couples network liveness to BN acks with a 5-minute budget and no in-band escape | partially confirmed |
| x-lifecycle-upgrade-1 | CN | Freeze-upgrade drops unproven blocks after a 60 s timeout; the pending-block recovery path has no writer | partially confirmed |

One medium finding deserves the same attention: the CN trusts acknowledgements without validation (cn-streaming-connection-1, x-safety-11). Any block number from any configured BN, including `EndOfStream.block_number`, raises the process-lifetime ack watermark, and `block_root_hash` is never read.

## Top recommendations

Full detail, rationale, effort and finding ids are in [section 10](10-recommendations-and-stress-tests.md).

**Tier 0: before `streamMode=BLOCKS` on mainnet**

1. **Freeze the cutover configuration** (CN, small). Cut over on `FILE_AND_GRPC`, `minAcksRequiredPerBlock=1`; reject the dangerous combinations at startup; raise `ackedBlocksToRetain` from 10 to roughly 120 so a lagging failover BN can still be served.
2. **Fix the BN arbitration wedges reachable by honest traffic** (BN, medium in total). Require a proof and a matching number on `EndOfBlock`; fix the aggregate-pause latch; never ack past a block lost to a persistence failure.
3. **Stop one publisher or one secondary store from ending every CN's stream** (BN, small to medium). Attribute verification failures to the supplying handler; do not let a cloud-plugin failure drive the publish path.
4. **Bound the CN ack watermark** (CN, small). Reject acks above the last locally closed block; `EndOfStream` never acts as an ack; then plumb the root hash into the buffer and compare it.
5. **Stop losing unproven blocks across a freeze** (CN, medium). The cutover is itself a freeze-upgrade, and a freeze is the one event where every CN stops at the same block.
6. **Atomic BN block-file placement** (BN, small to medium). Temp file plus atomic rename, cleanup on failure, no in-place rewrite under readers.
7. **Gate RSA proofs by block-number era on the live path** (both, small).
8. **Page-level alerts and a truthful BN readiness signal** (both, small to medium). Every stall mode found presents as `/healthz` 200 and a flat line.
9. **Cheap default-mode survivability fixes** (both, small each). Includes valid `TOO_FAR_BEHIND` bounds, the config watcher not clearing the last good BN config, and a per-BN go-live check that the publish port is reachable only from CNs.
10. **A rehearsed cutover runbook as a gate** (both, medium to large). The state migration is one-way with no documented rollback.

**Tier 1: soon after, and before `writerMode=GRPC` is considered.** CN ack deadline and real stall detection; BN slot leases with time-driven resend; durable and contiguous BN acks (fsync, always-populated root hash); CN serving closed blocks from its own block files; exponential back-off with jitter in the connection manager; BN graceful drain on shutdown.

**Tier 2: protocol design work.** A durable CN spool with a retain watermark (hard precondition for `GRPC` mode); an in-band Hello/resume handshake with version negotiation; typed `EndOfStream`; explicit heartbeat and flow-control credits; two real publish streams per CN before raising `minAcksRequiredPerBlock`; publisher identity bound to the roster.

## Where Hiero leaves efficiency, resilience or performance on the table

From [section 9](09-comparison-other-architectures.md), which also lists where the Hiero design is as good as or better than the systems compared.

- **Ack semantics.** Kafka, BookKeeper and Raft define exactly what an acknowledgement promises and validate it at the sender. Here the ack is unvalidated at the CN and not fsync-durable at the BN.
- **Validator-side retention.** Other systems hold a durable log with a retain watermark; here both writer modes fail at the same 150-block in-memory horizon, one by dropping and one by stalling.
- **Failure detection.** There is no ack-age or receive deadline; a BN that reads but never acks is found only through buffer saturation (about 150 s), and never with a single configured BN.
- **Reconnect behaviour.** Fixed 15 s / 30 s cool-downs with no jitter synchronise every CN's reconnect to a restarting BN.
- **Resume.** There is no in-band handshake; the resume point is inferred from a status reading and from per-block rejections.
- **Redundant bytes.** Every CN pushes the full identical block; the BN arbitrates by first header rather than first completion. Role-based or header-first publishing would cut this, though the estimated gain is low to medium.
- **Evaluated and not recommended now:** erasure coding across BNs, and signed availability certificates before publisher identity and durable acks exist.

## Stress tests most likely to shake fundamental issues loose

Twelve experiments with topology, fault schedule, load and pass/fail oracles are in [section 10](10-recommendations-and-stress-tests.md). In order of work:

1. **Now, no infrastructure:** E1, a seeded multi-publisher arbitration fuzz on the real BN publisher plugin with model-trace replay (JUnit only); and E3, a lying and forgetful BN simulator suite for CN ack truth. Both are red on HEAD by construction and serve as acceptance tests for Tier 0 items 2 and 4.
2. **In parallel:** E2, the enabling harness. Neither repo can currently inject a black hole, one-way drop, bandwidth cap, chosen-point pod kill or disk fault, and there is no storage oracle: pass/fail in the CN real-BN suites is node-0 log text. A custody checker that recomputes root hashes from every BN is the missing piece.
3. **Tier 0 exit criteria:** E5 (all-BN outage past the buffer horizon, default-mode leg), E6 (storage-fault and crash-consistency matrix), E8 (freeze-upgrade and version-skew rehearsal under fault).
4. **Before any `GRPC` decision:** E4 (silent and asymmetric BN failure), E5 `GRPC` leg, E7 (mainnet-scale fan-in and synchronised reconnect), E9 (WAN-impaired catch-up with large blocks), E11 (proof starvation).
5. **Standing:** E10 hostile-publisher regression suite, E12 72-hour randomised nemesis soak with continuous invariant checking.

## Quint model: recommended, with a narrow scope and a named owner

Full evaluation in [section 11](11-quint-evaluation.md); draft spec in [quint/BlockStreamPublish.qnt](quint/BlockStreamPublish.qnt) (about 1,190 lines, typechecks on Quint 0.33.0, 4 of 4 scenario tests pass, random simulation only).

- **Scope:** model the block-level arbitration and acknowledgement core: who may send block N, who is told to skip, resend or go back, when the BN's cumulative ack moves, what the CN drops on the strength of it, across disconnects and restarts. Do not model transport, timing or throughput.
- **Evidence it pays:** the draft's simulator produced four candidate defects in seconds.
  - M1: after one persistence failure the BN acknowledges block N+1 although N was never stored (traced to code; reproduced by unit test after the audit; fix proposed in https://github.com/subfallen/hiero-block-node/pull/1, not merged).
  - M2: a network-wide halt under back pressure with no misbehaving party, needing a specific order of four independent events (model-derived; same class as open issues BN#3772 and CN#27620 as cited in section 11).
  - M3: a publisher legitimately re-sending a block is evicted with `EndOfStream(TIMEOUT)` when any later block completes (traced to code; reproduced by unit test after the audit; fix proposed in the same pull request, not merged).
  - M4: on an empty BN the ack can pass a block still in verification (model-derived, lower confidence).
- **Why not "strongly recommended":** M2 and M4 are not yet reproduced against real code, nothing was checked exhaustively, and an unowned spec rots within two or three protocol changes. The value depends on replaying model traces (ITF) against the existing deterministic unit harnesses, starting with `LiveStreamPublisherManagerTest`.
- **Neither repo contains a formal model today.**

## Contents

| File | What it is |
|---|---|
| [01-protocol-wire-and-block-lifecycle.md](01-protocol-wire-and-block-lifecycle.md) | Wire protocol as implemented, and the life of one block, with sequence diagrams |
| [02-protocol-consensus-node-internals.md](02-protocol-consensus-node-internals.md) | CN side layer by layer, with the full config table |
| [03-protocol-block-node-internals.md](03-protocol-block-node-internals.md) | BN side layer by layer, with the full config table |
| [04-findings-bugs-and-concurrency.md](04-findings-bugs-and-concurrency.md) | 32 findings |
| [05-findings-liveness-resilience-design.md](05-findings-liveness-resilience-design.md) | 89 findings |
| [06-findings-security-dos.md](06-findings-security-dos.md) | 8 findings |
| [07-findings-performance.md](07-findings-performance.md) | 21 findings |
| [08-findings-spec-tests-operability.md](08-findings-spec-tests-operability.md) | 70 findings |
| [09-comparison-other-architectures.md](09-comparison-other-architectures.md) | Comparison with other DLTs and replication systems; 23 ranked opportunities |
| [10-recommendations-and-stress-tests.md](10-recommendations-and-stress-tests.md) | Tiered recommendations and the 12 experiments |
| [11-quint-evaluation.md](11-quint-evaluation.md) | Quint recommendation, properties, results, phasing |
| [12-appendix-refuted.md](12-appendix-refuted.md) | The one finding raised and refuted |
| [known-issues.md](known-issues.md) | Open upstream issues and PRs touching this protocol, and churn hotspots |
| `maps/` | The 27 per-subsystem technical maps the sections were written from |
| `compare/` | The three source comparative studies |
| `quint/` | Draft spec [BlockStreamPublish.qnt](quint/BlockStreamPublish.qnt); `quint/traces/` holds eight ITF counterexample traces, the trace printers `acts.py` and `show.py`, and `rerun/` with 13 traces from the second simulation pass |

The three walkthrough sections (01 to 03) are the place to start for internalizing the protocol. They were written from the maps and re-checked against code, but they are long and agent-written; treat a surprising statement as a pointer to the cited line, not as settled.
