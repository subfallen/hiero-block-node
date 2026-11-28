# Block dissemination, redundancy elimination and data availability: Hiero CN->BN vs other DLTs

Scope: comparative research for the CN<->BN protocol audit. Hiero facts are from production code read at
BN HEAD 232ca055 and CN HEAD 5c0d5a8c. Citations are `BN:path:line` / `CN:path:line`. Path prefixes used:

- `CN:streaming/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:config/` = `hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`
- `BN:publisher/` = `block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`
- `BN:backfill/` = `block-node/backfill/src/main/java/org/hiero/block/node/backfill/`
- `BN:proto/` = `protobuf-sources/src/main/proto/block-node/api/`

Statements about other systems come from primary sources fetched during this audit (URLs given) or from
memory; the ones from memory are marked "(from memory)".

---

## 1. What Hiero does today (verified in code)

### 1.1 Topology: one full push per CN, no CN-side redundancy by default

- Each CN keeps exactly one active streaming connection (`activeStreamingConnectionRef`,
  CN:streaming/BlockNodeConnectionManager.java:82) chosen by priority group, random within a group
  (CN:streaming/BlockNodeConnectionManager.java:304-305). Block items are pushed in full.
- Every CN does this independently for the same block. Nothing coordinates which CN feeds which BN;
  the mapping is whatever each operator put in `block-nodes.json`.
- Optional "observing" connections exist: they send only `AcknowledgeOnly` and listen for acks
  (CN:streaming/BlockNodeObservingConnection.java:77-92, 168-176; proto BN:proto/block_stream_publish_service.proto:58-77).
  They are created only when `blockStream.buffer.minAcksRequiredPerBlock > 1`
  (CN:streaming/BlockNodeConnectionManager.java:678-687, 918-934). An observed BN must obtain the block from some
  other publisher or from backfill; the CN never sends it block items on that connection.

### 1.2 CN prune rule / availability threshold

- Default `minAcksRequiredPerBlock = 1` (CN:config/BlockBufferConfig.java). With 1, any single ack moves the
  high watermark (CN:streaming/BlockBufferService.java:547-550).
- With k > 1 the watermark is the k-th highest per-BN watermark among non-expired BNs
  (CN:streaming/BlockBufferService.java:579-604). A disconnected BN's ack keeps counting for
  `disconnectedBlockNodeAckExpirationSeconds = 60` (CN:streaming/BlockBufferService.java:500-517).
- Acked blocks are kept only for `ackedBlocksToRetain = 10` blocks behind the watermark, and less when the buffer
  is over its limits (CN:streaming/BlockBufferService.java:910-957).
- Buffer limits: `maxBlocks = 150`, `maxBytes = 15g`, `blockPeriod = 2s` (CN:config/BlockBufferConfig.java,
  CN:config/BlockStreamConfig.java:53). 150 blocks is about 5 minutes at the default period.
- What happens at the limit depends on mode (CN:streaming/BlockStreamingBase.java:79-82):
  - `streamMode=BLOCKS` and `writerMode=GRPC`: backpressure. `HandleWorkflow` blocks on
    `ensureNewBlocksPermitted()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/workflows/handle/HandleWorkflow.java:319,
    CN:streaming/BlockBufferService.java:722-745). The CN stops handling rounds until a BN acks.
  - Any other mode, including the default `writerMode=FILE_AND_GRPC`: unacknowledged blocks are evicted from the
    buffer (CN:streaming/BlockBufferService.java:958-982). The local block file is then the only copy this CN holds.
- The buffer is written to disk only on state-save and shutdown
  (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/state/listeners/WriteStateToDiskListener.java:61,
  CN:streaming/BlockBufferService.java:857-886).

### 1.3 Ack semantics

- Wire: `BlockAcknowledgement { block_number; block_root_hash }`, hash is "best-effort" and may be empty
  (BN:proto/block_stream_publish_service.proto:279-306). No signature, no BN identity.
- BN sends the ack to every connected publisher when any persistence plugin reports success for a block above the
  previous watermark, whatever the source (publisher or backfill)
  (BN:publisher/LiveStreamPublisherManager.java:586-634).
- The recent-files plugin reports success after `flush()`/`close()` of a `BufferedOutputStream`; there is no
  `force()`/fsync (BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileRecentPlugin.java:434-448).
- CN side: the ack handler uses only `blockNumber()` (CN:streaming/BlockNodeStreamingConnection.java:204-207,
  278-320; CN:streaming/BlockNodeObservingConnection.java:100-116). A grep of the whole streaming package for
  `blockRootHash` returns nothing: the CN never compares the hash to its own block hash.
- `EndOfStream.block_number` is also treated as an ack (CN:streaming/BlockNodeObservingConnection.java:139-143).
- An ack higher than anything the CN has produced is accepted and makes the CN jump its streaming cursor forward
  (CN:streaming/BlockNodeStreamingConnection.java:302-319); the watermark is a plain `Math.max`
  (CN:streaming/BlockBufferService.java:615).

### 1.4 BN multi-publisher dedup

- First header wins. A CAS on `nextUnstreamedBlockNumber` gives `ACCEPT` to the first publisher whose header for
  block N arrives; the others get `SKIP` (BN:publisher/LiveStreamPublisherManager.java:1099-1129, 1220-1228).
- Headers up to `duplicateBlockSkipWindow = 5` blocks behind the persisted tip get `SKIP_AND_ACK`; older ones get
  `EndOfStream(DUPLICATE_BLOCK)` (BN:publisher/LiveStreamPublisherManager.java:1114-1122; BN:publisher/PublisherConfig.java).
- A winner that goes silent is detected only when another publisher completes a block more than
  `MaxFutureBlocksBeforeStalled = 3` blocks later; then the whole block is scheduled for resend
  (BN:publisher/LiveStreamPublisherManager.java:838-866).
- Dedup is by block number only. There is no hash-first announcement; a losing publisher has already sent the
  header (and whatever followed it before the `SKIP` arrived).
- On `SkipBlock` the CN simply moves to N+1 (CN:streaming/BlockNodeStreamingConnection.java:383-401). On
  `ResendBlock`/`BehindPublisher` it rewinds if the block is still buffered, else ends the stream with
  `TOO_FAR_BEHIND` (CN:streaming/BlockNodeStreamingConnection.java:410-431, 442-492).

### 1.5 BN catch-up

- Backfill plugin: pull from peer BNs listed in a static file (`backfill.blockNodeSourcesPath`), gap scan every
  `scanInterval = 60000` ms, `fetchBatchSize = 10` blocks per call, `delayBetweenBatches = 1000` ms, one
  historical thread and one live-tail thread (BN:backfill/BackfillConfiguration.java:40-58;
  BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:232-245).
- One source per chunk, chosen by earliest start, priority, health, random
  (BN:backfill/PriorityHealthBasedStrategy.java:11-18); retries stay on the same node
  (BN:backfill/BackfillFetcher.java:296-345). No parallel multi-source fetch.
- New at HEAD: a plugin that polls the CN upload bucket (`pollIntervalMs = 10000`, `aheadThresholdBlocks = 10`,
  `downloadWindow = 10` parallel downloads)
  (BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/CloudStorageDownloadConfig.java:32-43).
- There is no BN-to-BN push or announce path. A BN without a CN publisher learns of new blocks by polling.

---

## 2. Comparison tables

### 2.1 Dissemination topology and redundancy elimination

| System | Mechanism | What it saves | Source |
|---|---|---|---|
| Hiero today | Each CN pushes the full block to one BN; BN dedups by block number, first header wins, losers told `SKIP` | Nothing on the CN uplink; BN ingest only | section 1 |
| Bitcoin BIP152 | Compact block = header + 6-byte short tx IDs; receiver rebuilds from mempool, asks for missing txs (`getblocktxn`). High-bandwidth mode: up to 3 peers push unsolicited, before full validation; low-bandwidth: announce then pull | Block body is almost never re-sent; 3 parallel sources remove single-peer head-of-line risk | https://github.com/bitcoin/bips/blob/master/bip-0152.mediawiki |
| Bitcoin FIBRE | Compact blocks plus FEC over UDP so a receiver can complete a block from partial data from several peers without round trips (from memory) | Tail latency under loss | https://bitcoinfibre.org/ |
| Solana Turbine | Leader splits block into shreds as it is produced, Reed-Solomon FEC sets (examples 16:4, 16:16, 32:32), stake-weighted fan-out tree reshuffled per shred; missing shreds fetched by repair | Leader uplink is O(1) copies; loss tolerated without retransmit | https://docs.anza.xyz/consensus/turbine-block-propagation |
| Narwhal / Aptos Quorum Store | Data batches broadcast once by workers; consensus messages carry only digests plus an availability proof | Consensus path carries hashes only | https://arxiv.org/abs/2105.11827 , https://medium.com/aptoslabs/quorum-store-how-consensus-horizontally-scales-on-the-aptos-blockchain-988866f6d5b0 |
| Ethereum (PeerDAS) | Blobs erasure-extended, split into columns on gossip subnets; nodes custody a subset and sample others; about 1/8 of blob data downloaded per node | Per-node bandwidth | https://eips.ethereum.org/EIPS/eip-7594 |
| Avalanche | Containers are gossiped by ID and pulled on demand; bootstrap fetches ancestors from sampled peers (from memory, not re-verified) | No unsolicited full copies | - |

Observation for Hiero. The block for round N is byte-identical on every honest CN apart from proof packaging,
and the BN verifies the proof. That is the precondition every scheme above exploits, and Hiero uses it only at
the BN ingest boundary. Two concrete costs follow:

1. Winner selection is by header arrival, not by completion. A publisher on a slow WAN path can win the header
   race, then stall; recovery needs another publisher to finish 4 blocks later (about 8 s at 2 s blocks) and then
   a full-block resend. BIP152 high-bandwidth mode avoids exactly this by letting up to three peers race to
   completion.
2. Redundancy at the BN layer is entirely a function of how many CNs happen to list a BN. A BN listed by one CN
   has a single source; a BN listed by 20 CNs receives 20 headers per block and discards 19.

### 2.2 Availability threshold before the producer may forget data

| System | Rule | Signed / attributable | Source |
|---|---|---|---|
| Hiero today | 1 unsigned ack from any configured BN (default); k-of-configured optional; ack is a block number | No | section 1.2, 1.3 |
| Narwhal | 2f+1 signatures on a header form a certificate of availability; at least f+1 honest validators stored it; data is referenced only by certificate | Yes | https://arxiv.org/html/2105.11827v4 |
| Aptos Quorum Store | Validators sign after persisting; 2f+1 stake-weighted signatures = proof of store; signers promise to keep the batch until its expiry and serve it | Yes | https://gregnazario.github.io/AIPs/aips/26/ |
| Polkadot | PoV erasure-coded into one chunk per validator; validators sign availability bitfields; candidate is available at 2/3; any 1/3+1 chunks reconstruct (from memory) | Yes, on-chain bitfields | https://wiki.polkadot.com/docs/learn-parachains-protocol |
| Walrus | Storage nodes sign receipts for slivers; 2/3 aggregated into an availability certificate posted on Sui; the on-chain event is the point of availability | Yes, on-chain | https://docs.wal.app/design/architecture.html |
| Ethereum | Attesters vote only for blocks whose blobs they could fetch/sample; availability is implied by the attestation quorum | Yes, via attestations | https://eips.ethereum.org/EIPS/eip-4844 |

Observation for Hiero. In all of these the party that may delete data holds evidence signed by identifiable
storers and bound to a content hash. Hiero's ack has neither property, and with the default k=1 the durability
of a block the CN has pruned is "one BN wrote it to its page cache".

### 2.3 Catch-up / repair for a lagging archive node

| System | Mechanism | Source |
|---|---|---|
| Hiero today | Sequential single-source batches of 10 from statically configured peers, 1 s between batches; 60 s gap scan; optional bucket poll; CN serves only the last ~10 acked blocks plus unacked ones | section 1.5 |
| Bitcoin | Headers-first sync, then parallel block download from several peers with a moving window and stall eviction (from memory) | https://github.com/bitcoin/bitcoin/blob/master/doc/design/ |
| Solana | Repair protocol requests specific missing shreds from any peer; ancestors likewise | https://docs.anza.xyz/consensus/turbine-block-propagation |
| Narwhal | Missing certified data is requested from the validators that signed the certificate; f+1 honest holders guaranteed | https://arxiv.org/html/2105.11827v4 |
| PeerDAS | Node with fewer than 50% of columns requests the rest from peers and reconstructs | https://eips.ethereum.org/EIPS/eip-7594 |
| BitTorrent | Piece-level parallel fetch from many peers, each piece hash-verified | - |

Observation for Hiero. Blocks are self-authenticating (TSS/RSA proof), so any source is as good as any other and
parallel multi-source fetch carries no trust cost. The current fetcher is bounded at 10 blocks per round trip
plus a fixed 1 s pause, roughly 20x real time at best. A BN that was down 24 h (43,200 blocks at 2 s) needs over
70 minutes; a week needs over 8 hours, during which it cannot be a CN's ack source.

### 2.4 Bounding producer-side buffering during archive outages

| System | How the producer is bounded | Does an archive outage stop the chain? |
|---|---|---|
| Hiero, `BLOCKS` + `GRPC` | 150 blocks / 15 GB in memory, then `HandleWorkflow` blocks | Yes, for that CN after ~5 min without an ack; network-wide if BN outages are correlated |
| Hiero, `FILE_AND_GRPC` (default writer mode) | Same limits, then unacked blocks are dropped from the buffer; local file remains | No, but the gRPC path has silently lost the block |
| Narwhal | Agreed garbage-collection round; older data moved off the validator | No; validators are the availability layer |
| Aptos Quorum Store | Per-batch expiry chosen by creator; signers store until expiry | No |
| Solana | Local ledger retained up to a shred-count limit; long-term archive is a side process (from memory) | No |
| Ethereum | Blobs kept ~18 days by all nodes (4096 epochs), history archived separately (from memory) | No |

Observation for Hiero. Hiero is the only system in the table where the archive tier sits in the liveness path of
block production. That is a deliberate choice (the block stream is the product), but it means the availability
rule and the catch-up path deserve the same rigour as consensus itself, and the retention window is short: a BN
that reconnects more than about 10 blocks (20 s) behind the acked tip cannot be served by the CN and must
backfill.

---

## 3. Design questions answered

**Smarter topologies than N independent full pushes?**
The cheapest effective change is not erasure coding. It is: keep one full push per CN (that is the replication),
add a BN mesh announce/pull so every BN gets every block from the fastest path, and let the BN take a block from
more than one publisher concurrently. Erasure coding across BNs (Turbine, Polkadot, Walrus) pays off when the
storer set is large and each storer should hold a fraction. Hiero has few BNs, blocks capped at 20 MiB
(CN:config/BlockStreamConfig.java:56), and consumers that want whole blocks from one BN. Plain k-replication with
signed receipts is the better fit; erasure coding is worth revisiting only for cold archive cost.

**Availability certificate before prune, with signed acks?**
Yes. In three steps of increasing cost: (1) CN checks `block_root_hash` and rejects impossible acks; (2) mainnet
default k >= 2 across distinct operators, with an active second stream when an observer cannot get the block;
(3) BN-signed receipts aggregated into a certificate the network can record.

**Lagging BN catch-up without burdening CNs?**
Parallel multi-source pull from BN peers and the bucket, peers discovered from the ledger rather than a static
file, plus a push/announce path between BNs so "lagging" is rare. CNs stay a last resort with a deeper,
disk-backed retention window.

**Bounding validator-side buffering?**
Others bound it by time/round and never couple it to liveness. For Hiero: disk-spooled retention measured in
hours, backpressure tied to that spool rather than to 150 in-memory blocks, and an availability certificate so
pruning is safe.

---

## 4. Ranked opportunities

1. **CN must validate acks: check root hash, reject acks above what it produced.** Small. Removes the case where
   a wrong-network, stale or faulty BN causes the CN to prune and skip blocks.
2. **Raise the availability threshold for mainnet and make k > 1 self-sufficient.** k=2+ across operators, with
   promotion of an observer to a full stream when it cannot obtain the block elsewhere.
3. **BN-to-BN live announce/pull (mesh).** Header/hash-first relay between BNs; makes k-of-n acks cheap and
   removes the single-source BN.
4. **Completion-based, multi-publisher ingest at the BN.** Race two publishers per block or resume mid-block from
   another publisher by item index; removes the header-race head-of-line stall.
5. **Deeper, disk-backed CN retention and a time-based bound.** Replace 150-block in-memory limit and the
   10-block acked window with an hours-scale spool; stop silently evicting unacked blocks in `FILE_AND_GRPC`.
6. **Parallel multi-source backfill with ledger-based peer discovery.**
7. **Define ack durability (fsync or replicated) on the BN.**
8. **Signed, attributable BN receipts and an on-ledger availability checkpoint.** Long-term.
9. **Hash-first publish handshake on CN->BN connect / per block.** Saves duplicate header+body bytes on shared
   BNs; modest.
10. **Erasure coding across BNs: not recommended now.** Recorded so the option is not re-litigated.

Details, gaps and recommendations for each are in the structured output returned with this report.

---

## 5. Stress tests this comparison suggests

- BN returns acks with a block number far above the CN's tip (wrong network / stale BN): assert the CN does not
  advance its watermark or prune.
- `minAcksRequiredPerBlock=2` where the observed BN has no other publisher: assert the CN does not stall.
- 20+ CNs publishing to one BN with one publisher on a 300 ms / 2% loss path that wins header races: measure ack
  latency tail and resend count.
- All BNs for one CN down for 6 minutes in `BLOCKS`+`GRPC`: confirm round handling stops, measure recovery; repeat
  with correlated outage across a supermajority of CNs.
- BN outage of 1 h, 24 h, 7 d: measure time to rejoin as an ack source through backfill.
- BN power loss immediately after ack (no fsync) with k=1: check whether the block is recoverable anywhere once
  the CN has pruned.

## 6. Confidence notes

- High: sections 1.1-1.5 (read directly). Medium: that no path promotes an observer to a full stream (I read the
  observer refresh logic, not every caller). Medium: "no fsync" (verified in the recent-files plugin only; cloud
  plugins have their own semantics).
- Other-system details marked "(from memory)" were not re-fetched in this session.
