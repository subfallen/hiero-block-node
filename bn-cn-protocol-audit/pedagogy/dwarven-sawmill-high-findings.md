# The Autumn Sawmill Field Guide to the 11 High-Severity Findings

> [!TIP]
> **How to use this companion guide:** Each illustration renders the exact failure mechanism of one High-severity finding from the [CN <-> BN publish protocol audit](../README.md) (`hiero-block-node` @ `232ca055`, `hiero-consensus-node` @ `5c0d5a8c`) as a mishap at an autumn-themed dwarven sawmill. Use it as a visual memory palace alongside the findings sections ([04](../04-findings-bugs-and-concurrency.md), [05](../05-findings-liveness-resilience-design.md), [06](../06-findings-security-dos.md)) and [recommendations](../10-recommendations-and-stress-tests.md).

## Cast of the Autumn Valley

- **The Logging Camp (CN / Consensus Nodes):** Dwarven woodcutters felling and stamping oak logs (`blocks`) in the autumn forest above the valley.
- **The Waterwheel Sawmill (BN / Block Node):** The stone-and-timber mill receiving logs, inspecting golden wax seals (`BlockProof`), sawing/shelving them (`persistence`), and ringing receipts (`BlockAcknowledgement`).
- **The Royal Guild Seals:** Golden oak-leaf stamps (`TSS` ledger ID) and guild medallions (`RSA` wrapped-record-block keys).

| # | Finding ID | Side | Status | Fix Tier | Sawmill Mishap |
|---:|---|---|---|---|---|
| 1 | `bn-publisher-handler-2` | BN | Confirmed | T0-2 | Unsealed Log `#42` Jams the Blade |
| 2 | `bn-publisher-handler-1` | BN | Partially confirmed | T0-2 | The Self-Locking Token Hopper |
| 3 | `x-security-4` | BN | Partially confirmed | T1-2 | Bark-Chip Naptime & the Cobwebbed Hourglass |
| 4 | `x-security-2` | BN | Partially confirmed | T0-3 | One Purple Twig Launches the Whole Crew |
| 5 | `x-security-1` | BN | Partially confirmed | T0-9 / T1-10 / T2-6 | The Wide-Open Mill Gate |
| 6 | `bn-messaging-verify-persist-ack-1` | BN | Partially confirmed | T0-6 / T1-3 | Tag `#88` on a Splintered Stump |
| 7 | `bn-messaging-verify-persist-ack-3` | BN | Confirmed | T0-7 / T1-5 | The Pumpkin Log & the Lone Thumbprint |
| 8 | `bn-backfill-recovery-1` | BN | Partially confirmed | T1-5 | The Crooked Turnip Master-Seal |
| 9 | `gap-cn-wrb-precutover-stream-5` | BN | Partially confirmed | T0-7 / T1-5 | The Chained Ledger & the Shiny New Medallion |
| 10 | `cn-block-buffer-1` | CN | Partially confirmed | T0-1 / T2-1 | The Overflowing Holding Yard Tollgate |
| 11 | `x-lifecycle-upgrade-1` | CN | Partially confirmed | T0-5 | First Frost & the Empty Safekeeping Chest |

---

## Part I — Troubles at the Waterwheel Sawmill (Block Node)

### 1. `bn-publisher-handler-2` — Unsealed Log `#42` Jams the Blade
**BN · Confirmed · Fix: T0-2 · Source:** [04-findings-bugs-and-concurrency.md](../04-findings-bugs-and-concurrency.md)

![Unsealed Log 42 jamming the sawblade while sealed logs 43-46 pile up to the rafters](images/01-endofblock-no-proof.jpg)

- **Sawmill mishap:** A cheeky dwarf rings the "Done!" bell on log `#42` and strolls away without ever pressing a golden wax seal onto it. The sawyer refuses to cut `#42`, while properly sealed logs `#43–#46` pile straight through the rafters.
- **Protocol reality:** `PublisherHandler.handleEndOfBlock` accepts `EndOfBlock` without checking for a `BlockProof` or matching block number and resets the handler. `MessagingForwarderTask` stalls forever waiting for `#42`'s proof, acks clamp at `N-1`, and later complete blocks buffer in heap without bound until OOM or restart.

---

### 2. `bn-publisher-handler-1` — The Self-Locking Token Hopper
**BN · Partially confirmed · Fix: T0-2 · Source:** [05-findings-liveness-resilience-design.md](../05-findings-liveness-resilience-design.md)

![Ten+ frozen logger dwarves holding empty wooden token bowls while the brass token dispenser needle stays pinned in the red](images/02-aggregate-flow-control-latch.jpg)

- **Sawmill mishap:** Every 10 milliseconds the token dispenser checks how many bowls are empty; with 10+ empty bowls in front of it, the needle stays slammed in the red and shuts the chute *before* refilling a single bowl—freezing every logger in place under falling maple leaves.
- **Protocol reality:** `refreshFlowControl` sums `perHandlerBudget - budget` across handlers (`100 × N`); once ≥ 10 handlers hit `0` (total ≥ `1000`), it zeroes all budgets and returns before the refill branch—so every subsequent tick sees `100 × N ≥ 1000` again, parking every `PublisherHandler.onNext` indefinitely until handler count drops below 10.

---

### 3. `x-security-4` — Bark-Chip Naptime & the Cobwebbed Hourglass
**BN · Partially confirmed · Fix: T1-2 · Source:** [05-findings-liveness-resilience-design.md](../05-findings-liveness-resilience-design.md)

![Sleepy dwarves napping in autumn leaves beside saw-benches reserved with single bark chips while hardworking loggers are waved away under a cobwebbed hourglass](images/03-slot-squatting-no-timer.jpg)

- **Sawmill mishap:** Mischievous dwarves drop a tiny chip of bark onto each saw-bench and curl up for an autumn nap, while hardworking loggers hauling full trunks get waved off (`Skip!`)—and the giant brass hourglass on the wall gathers cobwebs, never turned.
- **Protocol reality:** First header wins an exclusive block slot via CAS on `nextUnstreamedBlockNumber` with no content check or wall-clock lease. `checkForStalledHandlers` runs *only* when later blocks complete (`> candidate + 3`); silent header-only claims ahead of the tip prevent completions, freezing ingest and acks with no timeout.

---

### 4. `x-security-2` — One Purple Twig Launches the Whole Crew
**BN · Partially confirmed · Fix: T0-3 · Source:** [06-findings-security-dos.md](../06-findings-security-dos.md)

![One gremlin-dwarf dropping a glowing purple twig triggers a panicked inspector to yank an emergency lever catapulting all honest dwarven loggers into a pile of autumn leaves](images/04-end-all-malformed-item.jpg)

- **Sawmill mishap:** One mischievous newcomer tosses a single glowing purple thorny twig onto a side chute; the panicked inspector pulls the crimson emergency lever and blasts the foghorn, catapulting *every* honest dwarven lumberjack and their pristine oak logs out into the autumn leaf pile.
- **Protocol reality:** Sender-selectable malformed items (empty `BlockItem`, redacted/unknown field types) produce `UNKNOWN_ERROR` or `UNSUPPORTED_ITEM_TYPE`, which `resolveFailureAction` intentionally maps to `StreamScope.END_ALL` with `EndOfStream(ERROR)`—evicting every honest CN into a 15s cool-down without attributing or banning the offender.

---

### 5. `x-security-1` — The Wide-Open Mill Gate
**BN · Partially confirmed · Fix: T0-9 (network allow-list) / T1-10 / T2-6 · Source:** [06-findings-security-dos.md](../06-findings-security-dos.md)

![Open sawmill archway with an unlocked padlock, snoring gatekeeper in a hammock, and raccoons, goblins, a disguised fox, and a stag marching straight into the log intake](images/05-unauthenticated-open-gate.jpg)

- **Sawmill mishap:** The giant brass padlock hangs unlatched, the gatekeeper snores in a hammock, and raccoons, goblins, a fox in a fake beard, and a confused stag stroll straight onto the intake ramp alongside real dwarven wagons while the clerk waves everyone in.
- **Protocol reality:** `StreamPublisherPlugin` is `ThrottleExempt`, speaks plaintext `h2c` by default, has no TLS client auth, no handler cap, and never checks `knownPublishers`—making operator network policy the sole barrier protecting the publish port from all the BN DoS primitives above.

---

### 6. `bn-messaging-verify-persist-ack-1` — Tag `#88` on a Splintered Stump
**BN · Partially confirmed · Fix: T0-6 / T1-3 · Source:** [05-findings-liveness-resilience-design.md](../05-findings-liveness-resilience-design.md)

![Nearsighted warehouse dwarf admiring a gleaming brass tag 88 nailed to a jagged splintered stump while ringing the bell and tossing green receipt tokens to departing wagons](images/06-in-place-write-truncated-restart.jpg)

- **Sawmill mishap:** After a stormy blackout leaves only a half-sawn splintered stump in slot `#88`, the nearsighted warehouse keeper inspects *only* the shiny brass tag `#88`, rings the "All Stored!" bell, and tosses receipt tokens out to the departing wagons.
- **Protocol reality:** Blocks are written directly to their final path with no temp-file `ATOMIC_MOVE` and no `fsync` before `PersistedNotification(true)`. On restart after a crash/power loss/`ENOSPC`, the scanner trusts filenames (`<N>.blk.zstd`) without validating content—claiming, acking, and skipping honest resends over a truncated block.

---

### 7. `bn-messaging-verify-persist-ack-3` — The Pumpkin Log & the Lone Thumbprint
**BN · Confirmed · Fix: T0-7 / T1-5 · Source:** [06-findings-security-dos.md](../06-findings-security-dos.md)

![Sneaky hooded dwarf sliding a hollow log stuffed with pumpkins and an unlinked brass chain beside a 20-socket seal board with only one wax seal as a beaming inspector stamps it approved](images/07-single-sig-wrb-forgery.jpg)

- **Sawmill mishap:** A hooded dwarf slides a hollow log stuffed with pumpkins onto the counter with 19 empty seal sockets, just *one* lone wax thumbprint, and a brass chain that doesn't hook onto the previous log—yet the beaming inspector stamps it straight into the royal vault.
- **Protocol reality:** `RSAProofVerifier` accepts any wrapped-record-block proof with `validCount > 0` (a single valid signature, no 1/3 or stake threshold), ungated by block height or post-cutover TSS era, unbound to the block header/root hash, and with no `previousBlockRootHash` continuity check against block `N-1`.

---

### 8. `bn-backfill-recovery-1` — The Crooked Turnip Master-Seal
**BN · Partially confirmed · Fix: T1-5 · Source:** [06-findings-security-dos.md](../06-findings-security-dos.md)

![Sly rival dwarf handing a gullible master-smith a crooked purple turnip brass seal while the genuine oak-leaf seal sits in the wastebasket and a carrier pigeon spreads the turnip seal to neighboring sawmills](images/08-unauthenticated-tss-ledger-id.jpg)

- **Sawmill mishap:** A sly rival hands our gullible master-smith a goofy crooked turnip master-seal over the garden wall; he chucks his true golden oak-leaf seal in the bin, starts rejecting every genuine log from his own crew, and a carrier pigeon spreads the bogus turnip stamp to the neighboring mills.
- **Protocol reality:** When TSS peer polling is configured, `RosterBootstrapTssPlugin` adopts any unauthenticated peer's `TssData` whenever `candidate.validFromBlock() > current.validFromBlock()`, persists it to disk, and serves it to other peers. One poisoned `Long.MAX_VALUE` update persistently breaks TSS verification and spreads worm-like across peer BNs.

---

### 9. `gap-cn-wrb-precutover-stream-5` — The Chained Ledger & the Shiny New Medallion
**BN · Partially confirmed · Fix: T0-7 / T1-5 · Source:** [05-findings-liveness-resilience-design.md](../05-findings-liveness-resilience-design.md)

![Stubborn elderly clerk slamming the oak shutter shut beside a chained ancient guild ledger because one dwarf in a five-medallion lumber team holds a shiny brand-new golden medallion](images/09-static-rsa-address-book.jpg)

- **Sawmill mishap:** The elderly registry clerk keeps his guild book padlocked shut since last winter. When a crew arrives carrying one pristine oak bundle—four weathered medallions plus one freshly minted golden medallion—the clerk slams the shutter on the *entire* bundle because the one shiny medallion doesn't match his stale sketch.
- **Protocol reality:** Once persisted to disk, `RsaRosterBootstrapPlugin.start()` skips starting its refresh executor after restart. Because `RSAProofVerifier` returns `BAD_BLOCK_PROOF` on the *first* known-node signature mismatch instead of checking valid weight threshold, rotating one CN's gossip cert causes every restarted BN to reject all live WRBs containing that node's signature.

---

## Part II — Troubles in the Logging Camp (Consensus Node)

### 10. `cn-block-buffer-1` — The Overflowing Holding Yard Tollgate
**CN · Partially confirmed · Fix: T0-1 (hold `FILE_AND_GRPC`) / T2-1 · Source:** [05-findings-liveness-resilience-design.md](../05-findings-liveness-resilience-design.md)

![Overflowing forest log holding yard with a giant iron-and-oak tollgate freezing woodcutters mid-swing and trapping a frantic royal messenger waving a red-sealed scroll behind gridlocked ox wagons](images/10-grpc-backpressure-halt.jpg)

- **Sawmill mishap:** Waiting on receipts from a silent mill down in the valley, the 150-log holding pen overflows and drops an iron barrier across the only logging road—freezing woodcutters mid-swing and trapping even the frantic royal messenger carrying an urgent red-sealed emergency decree behind the jam.
- **Protocol reality:** Under non-default `BLOCKS` + `GRPC` mode, reaching 150 unacked blocks (~5 min) or 5 unproven blocks (~10 s) parks `HandleWorkflow.handleRound` on an untimed `cf.get()`. Freeze and network-property transactions sit behind the same gate, and the saturated buffer reloads on restart—so a correlated BN outage across > 1/3 of stake halts the network.

---

### 11. `x-lifecycle-upgrade-1` — First Frost & the Empty Safekeeping Chest
**CN · Partially confirmed · Fix: T0-5 · Source:** [04-findings-bugs-and-concurrency.md](../04-findings-bugs-and-concurrency.md)

![First frost at the sawmill as the 60-second hourglass runs dry and the foreman tilts the workbench, dumping the unsealed final log down the canyon right past an open empty iron safekeeping chest](images/11-freeze-upgrade-drops-unproven.jpg)

- **Sawmill mishap:** As the first snowflakes mix with crimson autumn leaves and the 60-second winter hourglass runs dry, the foreman shrugs and dumps the still-unsealed final log straight down the canyon—completely ignoring the wide-open, empty iron safekeeping chest waiting right beside the workbench for spring reopening.
- **Protocol reality:** At a freeze-upgrade, `awaitFreezeRoundBlockProofsAndAcks` waits up to `hedera.nowFrozenWriteTimeout` (60 s), then logs a `WARN` and proceeds without flushing unproven `PendingBlock`s. Since `#25268` removed the freeze-time `.pnd` writer while leaving `recoverPendingBlocks()` wired for post-freeze restart, unproven freeze blocks are dropped permanently across the network.
