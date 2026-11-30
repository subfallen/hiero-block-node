# The Autumn Sawmill Renovations: Visual Guide to the 12 Tier 1 Upgrades

> [!TIP]
> **When these happen:** Soon after the `streamMode=BLOCKS` cutover on `writerMode=FILE_AND_GRPC`, and **before** `writerMode=GRPC` (the strict winter tollgate!) is ever considered.
>
> **How this maps to the audit:** [README.md](../README.md) highlights **6 flagship Tier 1 upgrades** (marked `⭐ README Headline` below), and [10-recommendations-and-stress-tests.md](../10-recommendations-and-stress-tests.md) expands the full Tier 1 list to **12 items (`T1-1`–`T1-12`)**. Companion to [dwarven-sawmill-high-findings.md](dwarven-sawmill-high-findings.md): all 12 upgrades are rendered below as renovations the dwarves build across their logging camp (CN) and waterwheel sawmill (BN).

## Quick-Recall Index (`T1-1` through `T1-12`)

| # | Tier 1 Upgrade | Owner | Effort | README? | Sawmill Renovation |
|---|---|---|---|---|---|
| **T1-1** | CN failure detection | CN | S-M | ⭐ Headline | The 15-Second Hourglass & Crimson Semaphore |
| **T1-2** | BN slot leases & time-driven resend | BN | M | ⭐ Headline | Wind-Up Cuckoo Clocks on Every Saw-Bench |
| **T1-3** | Durable & contiguous BN acks | BN | M | ⭐ Headline | Bolted Racks, Magnifying Glass & Wood-Grain Coins |
| **T1-4** | CN serves closed blocks from `blockFileDir` | CN | M | ⭐ Headline | The Hillside Wax-Wrapped Timber Cellar |
| **T1-5** | Chain continuity & trust root on the BN | BN | M | — | Bolted Master-Seal, Chained Logs & Weighted Scale |
| **T1-6** | CN connection manager | CN | M | ⭐ Headline | Rolled Wooden Dice & Three Pony Scouts |
| **T1-7** | CN writer | Both | M | — | One Tidy Parcel & a Fresh Cart on a Clean Track |
| **T1-8** | BN lifecycle & graceful drain | BN | M | ⭐ Headline | Closing Lantern & Wax-Sealed Farewell Scrolls |
| **T1-9** | BN ack fan-out & notification path | BN | M | — | Single-Slip Cubbyhole Mailboxes |
| **T1-10** | In-process admission & memory bounds | Both | M | — | Awake Gatekeeper, Turnstile & Measuring Frame |
| **T1-11** | CN file-leg isolation & snapshot integrity | CN | M | — | Stone Divider Wall & Turntable Manifest Crates |
| **T1-12** | Secondary stores & backfill hygiene | BN | M | — | Fenced Sky-Balloon Dock & Pony Over Snail Cart |

---

### T1-1. CN Failure Detection — The 15-Second Hourglass & Crimson Semaphore
**CN · Effort: S-M · ⭐ README Headline · Findings:** `cn-streaming-connection-2`, `cn-streaming-connection-7`, `x-concurrency-4`, `cn-streaming-connection-5`, `cn-transport-13`, `x-concurrency-10`

![Dwarven dispatch scout flipping a crimson semaphore flag when the hourglass runs out on a dark silent sawmill, directing an oak-log wagon to a green-lantern mill while a mechanic catches a wrench in a safety net](images/tier1-01-cn-failure-detection.jpg)

- **Sawmill renovation:** When the 15-second hourglass runs dry with no green lantern from the left-hand mill, the scout flips the crimson semaphore **first** (before touching the cart), whistles cleanly, and reroutes the wagon to the healthy right-hand mill—while the mechanic catches any dropped tool in a safety net.
- **Protocol upgrade:** Add a real **ack deadline** (oldest block with `BlockEnd` sent and unacked for 10–15 s closes & rotates instead of waiting ~150 s for 50% buffer saturation); worker catches `Throwable` and closes in `finally`; transition to `CLOSING` and notify the manager *before* blocking I/O; skip `EndStream` when closing for `TIMEOUT` or `CONNECTION_ERROR`.

---

### T1-2. BN Slot Leases & Time-Driven Resend — Wind-Up Cuckoo Clocks on Every Saw-Bench
**BN · Effort: M · ⭐ README Headline · Findings:** `x-security-4`, `gap-x-quiescence-idle-windows-1`, `gap-cn-iss-fatal-path-3`, `bn-publisher-manager-8`, `x-security-10`, `bn-publisher-handler-6`, `bn-publisher-manager-12`, Quint M2

![Sawmill benches equipped with brass wind-up cuckoo clocks where the middle cuckoo startles awake a stalled dwarf while the foreman blows a speaking-horn to call in an eager logger with a fresh oak log](images/tier1-02-bn-slot-leases-resend.jpg)

- **Sawmill renovation:** Every saw-bench gets its own ticking brass cuckoo clock so no napping dwarf can squat forever; the instant a clock chimes, the bench clears and the foreman actively calls an awake logger in via speaking-horn.
- **Protocol upgrade:** Enforce a **wall-clock lease** on block-slot ownership (no bytes for ~2 block periods or no `BlockEnd` within N periods); actively push `ResendBlock` on abandon and on a timer instead of waiting for another block's `end_of_block` (fixes M2 starvation); bound time parked in `onNext`; report `lastPersisted + 1` in `serverStatus.nextExpectedBlock`.

---

### T1-3. Durable & Contiguous BN Acks — Bolted Racks, Magnifying Glass & Wood-Grain Coins
**BN · Effort: M · ⭐ README Headline · Findings:** `bn-messaging-verify-persist-ack-1`, `bn-publisher-handler-4`, `gap-bn-optional-plugins-ack-path-3/-4/-8/-9`, Quint M4

![Master-craftsman bolting oak logs into a stone rack, inspector checking end-grain rings with a brass magnifying glass, and keeper handing a wood-grain embossed golden receipt coin to a wagon driver](images/tier1-03-bn-durable-contiguous-acks.jpg)

- **Sawmill renovation:** Finished logs are bolted down solidly onto a gap-free stone rack, the newest timber is inspected end-grain at morning opening, and receipts are gleaming golden coins stamped with the log's exact wood-grain pattern.
- **Protocol upgrade:** `fsync` file and directory before emitting `PersistedNotification`; validate the newest `K` blocks at startup instead of trusting filenames; seed the manager from the **contiguous servable tip** (not grow-only `storedBlocks`); always populate `block_root_hash` and publish `nextExpectedBlock` at startup—unlocking strict CN hash verification.

---

### T1-4. CN Serves Closed Blocks from `blockFileDir` — The Hillside Wax-Wrapped Timber Cellar
**CN · Effort: M · ⭐ README Headline · Findings:** `cn-block-buffer-2`, `cn-tests-2`, `cn-block-buffer-4`, `bn-backfill-recovery-3`

![Smiling dwarven archivist unlocking a hillside cellar full of neatly stacked wax-wrapped oak bundles as two dwarves unwrap an archived bundle and roll it onto the live log-chute to the valley sawmill](images/tier1-04-cn-local-file-readback.jpg)

- **Sawmill renovation:** When a late valley mill asks for logs older than the small hilltop holding pen, the archivist simply unlocks the cozy hillside storage cellar, unwraps the archived wax-wrapped bundle, and feeds it right back onto the live chute.
- **Protocol upgrade:** In `FILE_AND_GRPC`, when a reconnecting BN asks for a closed block below the 150-block RAM window, read and reframe the on-disk gzipped block from `blockFileDir`—turning a > 5-minute BN outage from a fragile backfill dependency into ordinary catch-up (and stepping stone to T2-1).

---

### T1-5. Chain Continuity & Trust Root on the BN — Bolted Master-Seal, Chained Logs & Weighted Scale
**BN · Effort: M · Findings:** `bn-messaging-verify-persist-ack-3`, `gap-cn-iss-fatal-path-1`, `bn-backfill-recovery-1/-2`, `gap-cn-wrb-precutover-stream-5`, `gap-x-tss-proof-liveness-5`, `gap-x-concurrency-2-6/-7`

![Three sawmill inspection stations working in harmony: a bolted golden oak-leaf master-seal pedestal ignoring a rival, brass chain-links connecting consecutive logs, and a weighted brass medallion scale beneath a pulley-refreshed roster scroll](images/tier1-05-bn-chain-continuity-trust-root.jpg)

- **Sawmill renovation:** The master-seal is bolted permanently to an iron pedestal, every new log clicks its brass chain directly into the prior log's ring, guild medallions are weighed by total stake (ignoring one tarnished coin), and the roster scroll refreshes automatically overhead.
- **Protocol upgrade:** Verify `footer.previousBlockRootHash(N)` against stored `N-1`; set an explicit ordering baseline `max(stored max, earliestManagedBlock - 1)`; enforce a stake-weighted RSA threshold ignoring unverifiable signatures while keeping file-loaded RSA books refreshing; pin the TSS ledger ID and scan verified blocks for `LedgerIdPublication`.

---

### T1-6. CN Connection Manager — Rolled Wooden Dice & Three Pony Scouts
**CN · Effort: M · ⭐ README Headline · Findings:** `cn-connection-manager-2/-3/-4/-7/-8/-6`, `bn-server-runtime-8`, `cn-transport-10`

![Dwarven ox-carts rolling wooden dice to space themselves cleanly along an autumn mountain lane while three pony scouts gallop simultaneously toward three separate valley sawmills](images/tier1-06-cn-connection-manager-jitter.jpg)

- **Sawmill renovation:** Instead of 30 carts slamming the reopened bridge on the exact same 15-second tick, drivers roll wooden dice to stagger arrivals—and three pony scouts probe priority-group mills in parallel so the foreman never blocks in line.
- **Protocol upgrade:** Replace fixed 15 s / 30 s cool-downs with **exponential back-off + full jitter** per BN and a dwell timer before fail-back; switch only when a trigger concerns the active BN; compare saturation against the previous *distinct* sample (fixes ping-pong); probe priority groups concurrently off the 200 ms monitor thread; treat a throttled status probe as reachable.

---

### T1-7. CN Writer — One Tidy Parcel & a Fresh Cart on a Clean Track
**Both · Effort: M · Findings:** `cn-streaming-connection-3`, `x-concurrency-3`, `x-performance-1/-3`, `bn-publisher-handler-11`, `cn-tests-6`, `cn-streaming-connection-10`

![Single dwarven dispatch master tying a golden wax seal and brass bell into one parcel while a broken-axle cart sits lifted off the rails and a fresh cart rolls down a clean track carrying an intact oak log](images/tier1-07-cn-clean-writer.jpg)

- **Sawmill renovation:** One focused dispatch master ties the wax seal and end-bell into a single swift parcel; if a cart stalls mid-run, he never shoves a duplicate log onto the jammed cart—he lifts the broken cart off the track and starts cleanly on a brand-new cart.
- **Protocol upgrade:** Single serialized writer per connection; any write past its progress-based deadline is **fatal for that stream** (reset and resume by block number on a fresh stream, never re-send mid-frame on the same `GrpcCall`); enable `TCP_NODELAY`; send proof + `BlockEnd` in one write; BN abandons/refuses repeated headers for an in-progress block.

---

### T1-8. BN Lifecycle & Graceful Drain — Closing Lantern & Wax-Sealed Farewell Scrolls
**BN · Effort: M · ⭐ README Headline · Findings:** `bn-server-runtime-2/-4/-10/-11`, `bn-publisher-handler-9/-7`, `bn-publisher-manager-14`

![Sawmill at golden dusk with a closing lantern hung outside, the sawyer finishing the last log inside, a bowing steward handing wax-sealed farewell scrolls to departing cart drivers before pulling the waterwheel brake](images/tier1-08-bn-graceful-drain.jpg)

- **Sawmill renovation:** At dusk for a rolling upgrade, the foreman hangs a closing lantern so new wagons wait, finishes the one log on the blade, hands every departing driver a polite farewell scroll, and waits for them to cross the bridge *before* braking the waterwheel.
- **Protocol upgrade:** Run the JVM as PID 1 (not `bash`) with a real shutdown hook; introduce a `DRAINING` state (readiness false, reject new headers, send `EndOfStream` at block boundaries, bounded wait for in-flight persistence) before `stopAll()`; half-close and drain `EndOfStream` instead of a blind 10 ms sleep; single CAS-guarded handler shutdown; add a Kubernetes `startupProbe`.

---

### T1-9. BN Ack Fan-Out & Notification Path — Single-Slip Cubbyhole Mailboxes
**BN · Effort: M · Findings:** `bn-publisher-handler-3`, `bn-messaging-verify-persist-ack-5/-8`, `bn-server-runtime-6/-9`, `gap-bn-optional-plugins-ack-path-5`, `gap-x-concurrency-2-5`

![Sunlit sawmill post-room where cheerful clerks deliver bright green receipts into single-slip golden cubbyholes while one sleepy dwarf's jammed cubby raises a red timer flag without slowing anyone else](images/tier1-09-bn-ack-mailboxes.jpg)

- **Sawmill renovation:** Each logger gets an individual cubbyhole mailbox holding only the *latest* glowing receipt slip; if one sleepy dwarf stops opening his mail, a little red flag pops on his box without delaying a single receipt for anyone else.
- **Protocol upgrade:** Replace blocking `handlers.values().parallelStream()` socket writes on the notification thread with a **per-handler coalescing outbound mailbox** with a write deadline; isolate verification → persistence → ack onto its own bounded channel; enable publisher-socket TCP keepalive and per-stream inactivity timeouts.

---

### T1-10. In-Process Admission & Memory Bounds — Awake Gatekeeper, Turnstile & Measuring Frame
**Both · Effort: M · Findings:** `x-security-1`, `bn-server-runtime-3`, `cn-transport-8`, `bn-backfill-recovery-9`, `x-security-13`, `gap-cn-wrb-precutover-stream-11`

![Awake goggled dwarven gatekeeper checking a lumberjack's brass guild pass at a wooden turnstile while a goblin's giant fluff-bursting crate is stopped at a timber measuring frame and a raccoon's five extra wheelbarrows are turned back](images/tier1-10-admission-memory-bounds.jpg)

- **Sawmill renovation:** The gatekeeper is wide awake inspecting guild passes, a turnstile caps how many carts one visitor can bring in, and a sturdy timber measuring frame stops comically inflated phantom crates right at the door.
- **Protocol upgrade:** Plumb peer address into `PublisherHandler`; cap handlers per peer and in total; choose the true maximum item size and align `server.maxMessageSizeBytes` (currently 125 MiB per 6-byte prefix!), CN hard limit, and timeout cap; bound bucket object & decompressed sizes; clamp and rate-limit `TOO_FAR_BEHIND` hints.

---

### T1-11. CN File-Leg Isolation & Snapshot Integrity — Stone Divider Wall & Turntable Manifest Crates
**CN · Effort: M · Findings:** `cn-block-production-2/-3/-6/-11/-12`, `cn-block-buffer-5/-6/-7`, `gap-cn-iss-fatal-path-2`, `gap-x-tss-proof-liveness-4`

![Two parallel wooden log-chutes separated by a mossy stone wall where a jammed plank and warning bell on the left shed chute never stops logs gliding smoothly down the right sawmill chute, beside an archivist swapping a wax-manifested crate cleanly on a turntable](images/tier1-11-cn-file-isolation-snapshots.jpg)

- **Sawmill renovation:** A sturdy mossy stone wall separates the local barn slide from the valley mill slide so one loose plank never poisons both—and inventory crates are sealed with a wax manifest and swapped atomically on a turntable so stale crates never linger.
- **Protocol upgrade:** Catch exceptions per leg inside `FileAndGrpcBlockItemWriter` (degrade & alarm or halt explicitly); write atomic, checksummed buffer snapshots with a manifest; rotate/clear the snapshot when nothing is unacked and discard blocks that don't link to starting state; bound the pending-proof queue and export its depth and oldest age.

---

### T1-12. Secondary Stores & Backfill Hygiene — Fenced Sky-Balloon Dock & Pony Over Snail Cart
**BN · Effort: M · Findings:** `gap-bn-optional-plugins-ack-path-6/-7`, `bn-backfill-recovery-6/-3/-14`, `gap-x-ops-readiness-signals-5`

![Calm dwarf tending a bounded crate pile under a storm-tethered sky-cargo balloon on a fenced hilltop dock completely separate from the happily turning waterwheel sawmill below, while a foreground foreman waves off a snail-pulled cart and flags in a swift pony wagon](images/tier1-12-secondary-stores-backfill.jpg)

- **Sawmill renovation:** Storm clouds grounding the hillside sky-balloon dock never interrupt the bustling waterwheel sawmill below, while the backfill foreman briskly sidelines a snail-paced cart in favor of a fast, verified pony wagon from a reliable neighbor mill.
- **Protocol upgrade:** Cloud plugins retry internally with a durable upload cursor and bounded queues, reporting faults through health rather than killing live publisher streams (removing the T0-3 ops ban); add a backfill throughput floor and per-peer penalties for slow or bad peers; expose an explicit unfillable-gap state/metric and fix the pending gauge.
