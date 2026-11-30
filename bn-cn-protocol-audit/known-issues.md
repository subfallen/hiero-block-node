# Known-issue and churn scan: CN <-> BN publish protocol

Scan date 2026-11-28. Upstreams: `hiero-ledger/hiero-block-node` (HEAD 232ca055), `hiero-ledger/hiero-consensus-node` (HEAD 5c0d5a8c).
Method: `gh issue list` (BN, all 549 open issues), `gh search issues` with 15 protocol keywords (CN, 125 unique open hits),
`gh pr list` (60 BN / 231 CN open PRs), `git log --since="6 months ago"` on the CN streaming package and BN `stream-publisher`.
Issue bodies were read for the ~40 most relevant; the rest are classified by title only. Nothing in the trackers was modified.

Caveat: issue text is the reporter's claim, not verified against HEAD by me. Several may already be partly fixed
(noted where a merged commit obviously addresses them). CN issue coverage is keyword-search based and can miss
unlabelled issues (CN block-stream issues carry almost no labels).

## 1. Headline observations

1. **The CN streaming client has an open, unmerged 8-finding race/leak audit.** CN#28495 (2026-11-26) and its fix
   PR CN#28531 (open) touch every class in the streaming package: gRPC client leak on late init, concurrent-close
   races, a failed replacement streamer displacing a healthy one, init outliving manager shutdown, ack-expiry started
   for a live endpoint when an old observer closes, and **no deadline on block-boundary drain** (PR adds
   `blockNode.closeAtBlockBoundaryTimeout`, 30s). HEAD 5c0d5a8c does not contain these fixes. Any audit finding in this
   area should be checked against PR 28531 before being reported as new.
2. **Full-outage deadlock is known and open on both sides.** BN#3772 / CN#27620: after all BNs are down long enough to
   fill CN buffers, BNs come back already holding the buffered blocks (from another CN) but never ack them to the
   stuck CNs; observed 5 of 7 CNs blocked for ~2h, rotating BNs every 10-15s with `EndStream(RESET)`. BN side added an
   AcknowledgeOnly handler (174942e5, a4762a99); the CN-side issue asking CN to *send* AcknowledgeOnly is still open.
3. **WAN-latency cliff in connection selection.** CN#27604: at >=145 ms one-way latency every BN status probe exceeds
   `blockNode.blockNodeStatusTimeout` (default 1s), all BNs go to cool-down and the CN streams to nobody, although
   streaming itself works at that latency. Open, zero comments. Directly relevant to a globally distributed mainnet.
4. **ResendBlock for an unknown block kills the CN connection.** CN#27644 documents a mainnet buffer-saturation
   incident on 2026-10-01: BN could not validate several blocks, fanned ResendBlock to all publishers, CNs without the
   block closed with INTERNAL_ERROR and cooled the BN down. BN side reduced resends (57d7c8b1, a1ef3924, 47b30d40,
   fc1aae9a); CN-side tolerance is still open.
5. **Durability gaps at restart/freeze boundaries are open.** CN#25389 (recovered `.pnd` blocks never re-published,
   permanent downstream gap), CN#26498 (FREEZE_UPGRADE leaves final block partially delivered, one-block hole),
   CN#25763 (sealing stalls permanently after BN pod restart at an upgrade boundary). All from mid-2026, all open;
   whether later buffer-persistence work closed them is unverified.
6. **Cutover posture is "no back pressure + bucket safety net".** BN#4029 states that at mainnet cutover back pressure
   will not be enabled on CNs; instead each CN uploads finished blocks to a cloud bucket and Tier-1 BNs recover from
   it (BN 232ca055 merged 2026-11-26; CN 1ffcbdf530). So the protocol's loss-prevention at cutover relies on a
   brand-new, days-old recovery path (follow-ups BN#4080/PR 4152, E2E BN#4081 still open).
7. **Multi-ack is two weeks old and its default is still in flux.** CN d38b769486 / 61d02d982e / bc92fcd917
   (Oct 20 - Nov 17) add min-unique-acks and observer connections. `BlockBufferConfig.minAcksRequiredPerBlock`
   defaults to 1 at HEAD; open PR CN#28398 raises it to 3.
8. **BN publisher manager state is acknowledged as fragile by its owners.** BN#3996 / PR 3998: in-flight block state
   lives in four separate concurrent maps keyed by block number; consolidation is design-only. BN#3436 (wrong handler
   blamed on failed verification), BN#1478 (bad-proof races, out-of-order acks, open since 2025-08), BN#3946
   (backfill persistence ends healthy publisher streams with TIMEOUT/DUPLICATE_BLOCK or triggers ResendBlock).

## 2. Open issues / PRs by theme

### 2.1 Ack / liveness deadlocks and stalls
| Ref | Title (short) | Note |
|---|---|---|
| BN#3772 | CNs stay blocked after full BN outage; persisted blocks never acked | Bug, Publisher Plugin |
| CN#27620 | Send AcknowledgeOnly when BN already holds all buffered blocks | CN half of the above |
| BN#3946 | Live-tail backfill persistence ends healthy publisher streams / triggers ResendBlock | Bug |
| BN#3945 | Reduce ack noise from historical backfill persistence | acks for blocks never streamed |
| BN#3839 | Previewnet: backfilled BN never rejoins live stream (outside CN buffer window) | BN 30-50 blocks behind, CN buffer ~10 blocks |
| BN#3814 | lastAvailableBlock stuck at historic tip after restart; DUPLICATE_BLOCK loop | P1, tight reconnect loop, BN ingests nothing |
| BN#1478 | Bad-proof race conditions and out-of-order acks | open since 2025-08 |
| BN#3436 | Which handler supplied which block is a racy snapshot | wrong publisher punished |
| BN#3994 / BN#4056 | Behind-publisher should update next expected block; single-value tracking | partly done in 68c5ba24 |
| CN#25763 | Sealing stalls permanently after BN pod restart | BLOCKS-mode liveness |

### 2.2 Connection management / WAN
| Ref | Title | Note |
|---|---|---|
| CN#28495, PR CN#28531 | Streaming races and connection leaks (8 findings) | open, unmerged |
| CN#27604 | Cannot reconnect at >=145 ms one-way (1s status timeout) | default too tight for intercontinental |
| CN#27644 | ResendBlock for unknown block -> INTERNAL_ERROR + cool-down | mainnet incident 2026-10-01 |
| CN#25054 | Http2Exception HALF_CLOSED_LOCAL on pipeline.onNext | write after close |
| BN#2618 | Cool-down with TOO_MANY_END_STREAM_RESPONSES | perf-net report |
| BN#3571 | Publisher port stops accepting HTTP/2 handshakes after connect/disconnect churn | needs pod restart; server wedged |
| CN#27337 | Multiple BN connections + multi-ack | epic for observer design |
| CN#27449 | Dynamic block node topology | placeholder; selection is static |
| BN#1840 | Penalty box for misbehaving publishers | no server-side reconnect damping |
| BN#2536 | Revisit ShutdownResult for invalid EndStream | |
| CN#19514 | gRPC tuning | old, open |
| CN#25521 | Enable zstd gRPC compression by default | support merged (198ba80f1a); default off |

### 2.3 Buffer, back pressure, message size
| Ref | Title | Note |
|---|---|---|
| CN#26611 | Two-threshold (hysteresis) back pressure | generic wiring, same oscillation concern applies |
| CN#25008 | Perf test: BN catching up an entire block buffer at high TPS | untested scenario, no acceptance criteria |
| CN#24225 | ~30 MB genesis WRAPS proof item exceeds 6 MB hard message limit | permanent streaming break; chunking not implemented |
| BN#2598 / BN#2563 | Multi-chunk BlockItemSet design / publisher support | BN counterpart, open |
| BN#3558 | Standalone maxBytesPerBlock config for publisher | |
| BN#4066 | `MaxFutureBlocksBeforeStalled` env var is silently `PRODUCER__MAX_...` | operator override ignored |
| BN#3173 / BN#3178 | Verification is a gating ring consumer; blocks lost / ring exhausted under load | reported on 0.37.1; rework since |
| BN#3612 / BN#3613 / BN#3615, PR BN#4123, BN#4153 | Ring-buffer architecture expansion and tuning | messaging back pressure policy still moving |
| PR CN#28398 | Default min acks 1 -> 3 | changes pruning/back-pressure semantics |

### 2.4 Durability at restart / freeze / ISS
| Ref | Title | Note |
|---|---|---|
| CN#25389 | Recovered `.pnd` blocks never re-published | permanent gap |
| CN#26498 | FREEZE_UPGRADE leaves final block incomplete at BN | one-block hole in BLOCKS mode |
| CN#24506 | Revisit ISS block stream handling | partly addressed by 1553d3a9d4, 1ffcbdf530 |
| CN#28211 | hinTS + streamMode=RECORDS cannot restart from saved state | cutover-ordering hazard |
| BN#3249 / BN#3240 | block-ranges.json written ahead of disk / trusted unconditionally | wrong ServerStatus -> wrong CN start block |
| BN#4134 | Make ApplicationStateFacility the authority on available blocks | |
| BN#4114 | Backfill chunk dropped before verification registers; ~24 min stall per restart | messaging drops pre-registration notifications |
| BN#4020 | JVM SIGSEGV on mainnet LFH (0.44.3) | ~3 min outage |
| BN#3902 | Entrypoint drops SIGTERM | ungraceful shutdown path |

### 2.5 Cutover safety net and readiness
| Ref | Title |
|---|---|
| BN#4029, BN#4080 (PR 4152), BN#4081, BN#4082 | cloud-storage-download recovery, hardening, E2E, ops docs |
| CN#24383, CN#24384, CN#24381, CN#23134, CN#23185, CN#25013 | Cutover Hardening / Operational Readiness / BN Comms Hardening Phase 2 / Cutover Phase 2 / final cutover work / Block Stream DR epics |
| CN#28298, CN#28283, PR CN#28537, PR CN#28528 | Three-stage cutover XTS flaky since BN 0.46; migration test failures |
| CN#25628 | Remove `streamMode != BLOCKS` gates |
| CN#26787 | Review BN streaming metric alert settings |
| BN#3785, BN#3784 | DR playbooks (P0 docs) still open |
| BN#2990, BN#2898 | Cutover operation / WRB cutover improvements |

### 2.6 Test coverage gaps already filed
BN#3600/BN#3599/BN#3379 (PR 3387 draft): mainnet-calibrated latency+bandwidth chaos; BN#3349 node-isolate;
BN#3347 (backfill assertion unachievable under symmetric chaos); BN#3484 mixed publish+subscribe stress;
BN#3477 no publishBlockItems k6 smoke script; BN#3602 high-load test cannot assert memory stability;
BN#1663/1664/1665 multi-publisher E2E and simulator gaps; BN#1943 disabled publisher tests; BN#787 multiple
sequential skipped blocks unverified; BN#1882-1885 forward/backward compatibility tests; CN#21649 XTS coverage for
delayed BNs; CN PR#27421 (draft) latency with block nodes; CN#24395, BN#4106/4051/4038/3976/3928 flaky
publisher/ack tests (several are "node stops acknowledging" timeouts, which may be real bugs rather than test flakes).

## 3. Churn (last 6 months)

### CN `blocks/impl/streaming` - 31 commits
| File | Commits | Lines +/- |
|---|---|---|
| BlockNodeStreamingConnection.java | 15 | 851 / 1277 |
| BlockNodeConnectionManager.java | 14 | 889 / 332 |
| BlockBufferService.java | 13 | 835 / 373 |
| BlockNodePublisherConnection.java | 4 | 1060 / 74 (new in refactor 5a194b495f, Oct 30) |
| BlockState.java | 6 | 241 / 27 |
| BlockNodeServiceConnection.java | 6 | 209 / 60 |
| BlockNode.java | 5 | 236 / 92 |
| BlockNodeObservingConnection.java | 3 | 348 / 6 (new Nov 12) |

Bug classes that kept recurring:
- **Connection lifecycle / close races**: e335f258c6 (close on interrupt / init throw), 5b2375d51f (worker loop pending
  requests), 6eef70a54a (hardening), 5ce0f6e57f (cool down a node failing before ACTIVE), now CN#28495.
- **Buffer saturation semantics redefined four times**: eef6882736 (prune more aggressively), a180d8cda3 (cap by
  bytes), df767b0bce (max in-progress block count), dfabc9cb23 (saturation due to in-progress blocks).
- **Buffer persistence / restore**: 5baf1074c1 (store serialized), f1c5f19515 (skip invalid blocks on restore), and
  PR 28531 again hardens persistence and restore.
- **Start-block negotiation**: 37aedb9a2a (use next_expected_block instead of last_available_block).
- **Timeouts**: a03e39fa10 (dynamic send timeouts); status timeout still static (CN#27604).
- **Catastrophic failure path**: 1553d3a9d4, 1ffcbdf530.
- **Large architectural change immediately before cutover**: connection refactor (Oct 30), observer connections
  (Nov 12), multi-ack (Nov 17), cutover defaults switched (d37696c06d, Nov 6).

### BN `stream-publisher` - 33 commits
| File | Commits | Lines changed |
|---|---|---|
| LiveStreamPublisherManager.java | 20 | 1242 |
| PublisherHandler.java | 10 | 676 |
| StreamPublisherPlugin.java | 11 | 92 |
| PublisherConfig.java | 3 | 36 |

Bug classes that kept recurring:
- **Ack stalls / ack clamping by stale bookkeeping**: fc1aae9a (stale block proof loses a resent block and pins acks),
  a1ef3924 (scheduled resends for persisted blocks clamp acks), 47b30d40 (stuck resend slots never complete),
  460c9e1d (ack after skip), cf63aed4 (resend handler killed with BAD_BLOCK_PROOF before ack).
- **Forwarder / flow-control task dying silently**: eae636eb (restart finished queue forwarder, keep flow-control
  refresh alive), 802fe3b7 (restart on a timer).
- **Resend range errors**: 57d7c8b1 (resend requested below earliest managed block).
- **Next-expected-block accuracy**: 970ce5c1, 68c5ba24, 69623413.
- **Overload**: 2f73bdda (flow control and basic overload handling), ac2ba31e (cumulative byte ceiling per stream).

Common root on the BN side: per-block state split over several maps with independent cleanup (BN#3996). Common root
on the CN side: connection state machine with multiple threads able to close/activate, and a buffer whose
"saturated" definition keeps gaining dimensions.

## 4. Suggested use in the rest of the audit
- Treat sections 2.1 and 2.4 as the highest-value places to confirm in code at HEAD; they describe permanent stalls or
  permanent gaps, not degraded performance.
- Diff any CN streaming finding against PR CN#28531 before calling it new.
- Stress tests most indicated by the tracker: full BN outage past buffer saturation then recovery (BN#3772);
  asymmetric WAN latency 150-300 ms one-way plus bandwidth cap with forced reconnects (CN#27604, BN#3600);
  ResendBlock storm from a verification failure (CN#27644); BN restart exactly at a freeze/upgrade boundary
  (CN#26498, CN#25763, CN#25389); rapid connect/disconnect churn on the publisher port (BN#3571); live-tail backfill
  racing live publishers (BN#3946, BN#3839); oversized single item (CN#24225); whole-buffer catch-up at 10k TPS
  (CN#25008).
