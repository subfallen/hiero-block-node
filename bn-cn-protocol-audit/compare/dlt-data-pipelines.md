# How other DLTs move finalized ledger data to archival / indexer infrastructure, and what Hiero can take from them

Scope: comparative research for the CN -> BN publish-protocol audit. BN = hiero-block-node @ 232ca055, CN = hiero-consensus-node @ 5c0d5a8c.
Citations are `BN:path:line` / `CN:path:line` (paths relative to each repo root). Abbreviations used for paths:

- `CN:streaming/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:config/` = `hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`
- `BN:publisher/` = `block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`

Confidence notes: Hiero statements were read from production code. Statements about other systems marked (V) were verified against a primary source fetched during this audit; statements marked (K) are from general knowledge of the specs/implementations and were not re-fetched; treat exact constants in (K) rows as approximate.

---

## 1. What Hiero does today (per design axis)

| Axis | Hiero today | Evidence |
|---|---|---|
| Transport / direction | Push. CN is the gRPC client and opens one bidirectional stream `publishBlockStream` to a BN; items are streamed as they are produced, before the block proof exists. | BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto (service at end of file); CN:streaming/BlockNodeConnectionManager.java:82 (single `activeStreamingConnectionRef`) |
| Fan-out from one CN | Exactly one active *streaming* connection at a time, chosen by priority group then latency; additional "observing" connections to other BNs send only `AcknowledgeOnly` and collect acks. | CN:streaming/BlockNodeConnectionManager.java:82,300-327,1318-1345; CN:streaming/BlockNodeObservingConnection.java:22-27 |
| Is consensus ever blocked on the consumer? | Yes, by design, when `blockStream.streamMode=BLOCKS` AND `writerMode=GRPC`: `HandleWorkflow.handleRound` calls `ensureNewBlocksPermitted()` first, which does an untimed `cf.get()` on the handle thread while the buffer is saturated. With the default `writerMode=FILE_AND_GRPC` back pressure is disabled and unacked blocks are silently pruned from the gRPC buffer instead (block files on disk are the fallback). | CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/workflows/handle/HandleWorkflow.java:319; CN:streaming/BlockBufferService.java:722-746, 958-982; CN:streaming/BlockStreamingBase.java:79-82; CN:config/BlockStreamConfig.java:42-46 |
| Buffer sizing | `maxBlocks=150`, `maxBytes=15g`, `maxInProgressBlocks=5`, action stage at 50%, back pressure released only at <=85% saturation (`recoveryThreshold`), worker interval 1s. At `blockPeriod=2s` that is ~5 minutes of total BN unavailability before a GRPC-mode CN stops handling rounds. | CN:config/BlockBufferConfig.java:52-63; CN:config/BlockStreamConfig.java:53-54 |
| Durability required before CN prunes | A block is prunable once the ack high-watermark passes it; watermark needs `minAcksRequiredPerBlock` distinct BN endpoints, default **1**. `ackedBlocksToRetain=10`. BN sends the ack only on a successful `PersistedNotification` (after verification), clamped below known gaps. | CN:config/BlockBufferConfig.java:60-62; CN:streaming/BlockBufferService.java:531-605; BN:publisher/LiveStreamPublisherManager.java:586-634 |
| Is the ack authenticated / checked? | No. `BlockAcknowledgement` carries `block_root_hash`, but the CN streaming code never reads it (no reference to the field anywhere under `CN:streaming/`); only `blockNumber` is used. BN sends an empty hash when the ack is clamped by a gap. | CN:streaming/BlockNodeStreamingConnection.java:204-207, 278-292; BN:publisher/LiveStreamPublisherManager.java:625-628 |
| Local durability of the CN buffer | Buffer is persisted only on shutdown and on each state-written-to-disk notification, not per block. In FILE_AND_GRPC mode each block is also written to a local block file. | CN:streaming/BlockBufferService.java:222-231, 843-848; CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/state/listeners/WriteStateToDiskListener.java:61; CN:streaming/FileAndGrpcBlockItemWriter.java (openBlock/writePbjItemAndBytes/closeCompleteBlock) |
| Who authenticates whom | CN -> BN: optional TLS with optional SHA-384 certificate pinning, per BN entry; default is TLS disabled. BN -> CN: none in application code (no TLS termination or client identity in `app`, `app-config`, or `stream-publisher`; helm ingress TLS is commented out). Data authenticity rests on the block proof (TSS / RSA / state proof verifiers on the BN). | CN:streaming/config/BlockNodeConfiguration.java:73-76; CN:streaming/config/BlockNodeTlsConfiguration.java:91-114; BN:charts/block-node-server/values.yaml:87-94; BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/verifier/ (TSSVerifier, RSAProofVerifier, StateProofVerifier) |
| Resume / handshake | Out-of-band: CN makes a unary server-status call to learn each BN's next expected block, filters by range against its buffer, then opens the stream and starts at that block (or at the latest produced block if none given). In-band there is no hello; the BN reacts to the first `BlockHeader` with ACCEPT / SkipBlock / ResendBlock / BehindPublisher / EndOfStream(DUPLICATE_BLOCK). | CN:streaming/BlockNodeConnectionManager.java:1318-1408; CN:streaming/BlockNodeStreamingConnection.java:1174-1206; BN:publisher/LiveStreamPublisherManager.java:1099-1131 |
| Dedup when many CNs emit the same block | Per-block race at header time: first publisher to CAS `nextUnstreamedBlockNumber` wins ACCEPT, the rest get `SkipBlock` (or `SKIP_AND_ACK` within `duplicateBlockSkipWindow=5`, `EndOfStream(DUPLICATE_BLOCK)` beyond). Losers have already sent whatever was in flight. A silent ACCEPT winner is detected by stall logic and the block re-requested via `ResendBlock`. | BN:publisher/LiveStreamPublisherManager.java:1099-1131, 1220-1227, 836-860; BN:publisher/PublisherConfig.java:59 |
| Proof / finality attachment | Proof is the last item of the block; BN verifies then persists then acks. CN stream is pre-finality in the sense that items leave the CN before the proof is produced. | BN:publisher/LiveStreamPublisherManager.java:478-491, 586-634 |
| Catch-up of a lagging BN | (a) From the CN buffer if the wanted block is still held (`BehindPublisher` -> CN rewinds `streamingBlockNumber`); (b) otherwise CN sends `EndStream(TOO_FAR_BEHIND)` and the BN must backfill from peer BNs (`backfill.scanInterval=60000ms`, `fetchBatchSize=10`) or, new in 232ca055, poll the CN upload bucket (`pollIntervalMs=10000`, `aheadThresholdBlocks=10`, `downloadWindow=10`). The CN cannot serve history beyond its memory buffer even though block files exist on its disk. | CN:streaming/BlockNodeStreamingConnection.java:442-491, 1195-1206; BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillConfiguration.java:40-62; BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/CloudStorageDownloadConfig.java:31-43 |
| Receiver-side flow control | BN parks the PBJ delivery thread of a handler when its message budget is exhausted (`perHandlerMessageBudget=100` per `flowControlRefreshIntervalNanos=10ms`, aggregate 1000), with escalating penalty pauses (`penaltyDurationSeconds=30`). The CN sees this only as HTTP/2 flow-control stall / late acks; the CN's 500ms stall check only logs. | BN:publisher/PublisherHandler.java:226-236; BN:publisher/PublisherConfig.java:53-58; CN:streaming/BlockNodeConnectionManager.java:864-885 |
| Shutdown coupling | On freeze the CN waits for BN ack through the freeze block, but only if an active streaming connection exists. | CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/Hedera.java:1876-1894 |

Summary of the Hiero model: **validator-push, single primary sink, positive-ack-gated pruning, optional consensus back pressure**. Among the systems surveyed below, this is the only production design in which a voting node pushes directly to third-party-operated archive infrastructure and can be configured to stall transaction handling on its acknowledgement. The closest analogues are designs that were explicitly rejected (CometBFT ADR-100) or that carry an explicit "this can halt your node" warning (Cosmos ADR-038 `stop-node-on-err`, Solana Geyser).

---

## 2. How the other systems do it

### Ethereum
- **EL/CL split (Engine API)** (K): the consensus client drives the execution client over a local, JWT-authenticated JSON-RPC (`engine_newPayloadVN`, `engine_forkchoiceUpdatedVN`). This is a synchronous coupling, but between two processes of the *same operator on the same host*, never to third-party infrastructure. Spec: https://github.com/ethereum/execution-apis/tree/main/src/engine
- **Downstream consumers** (K): pull only. Beacon API SSE (`/eth/v1/events`: `head`, `block`, `finalized_checkpoint`, ...) is best-effort with no replay; a consumer that misses events re-fetches by slot/root. Spec: https://github.com/ethereum/beacon-APIs
- **Peer catch-up** (K): req/resp `Status` handshake (fork digest, finalized root/epoch, head root/slot) then `BeaconBlocksByRange` / `BeaconBlocksByRoot`; servers must serve at least `MIN_EPOCHS_FOR_BLOCK_REQUESTS` (about five months) and rate-limit per peer. Live propagation is gossipsub with content-addressed message-ids (dedup) and lazy IHAVE/IWANT pull for peers outside the eager mesh. Spec: https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/p2p-interface.md
- **Archives** (K): era/era1 flat files (fixed-size groups of blocks with an accumulator root, verifiable against the chain) and the Portal network for history after EIP-4444 pruning. https://eips.ethereum.org/EIPS/eip-4444 , https://github.com/ethereum/portal-network-specs
- Validator is never blocked by an archive or indexer.

### Solana
- **Geyser plugins** (V): a dynamic library loaded *into the validator process*; callbacks `update_account`, `notify_transaction`, `notify_block_metadata`, `update_slot_status` (Processed / Confirmed / Rooted). The docs warn that a plugin must process notifications as fast as possible because any delay may cause the validator to fall behind, recommend async persistence, and allow a plugin to abort the validator on persistence errors. https://docs.anza.xyz/validator/geyser . Operational practice (K) is to run Geyser on non-voting RPC nodes, not on voting validators.
- **Yellowstone gRPC** (K): Geyser plugin exposing a subscribe stream with filters, commitment levels and (bounded) `from_slot` replay; slow clients are dropped rather than slowing the node. https://github.com/rpcpool/yellowstone-grpc
- **Turbine / repair** (K): leader splits blocks into shreds, Reed-Solomon erasure-coded per FEC set, propagated through a stake-weighted tree; receivers reconstruct from any sufficient subset and use a pull *repair* protocol for the remainder. https://docs.anza.xyz/consensus/turbine-block-propagation
- **Long-term storage** (V, partially): "warehouse" nodes (RPC-like, non-voting) upload confirmed blocks to Bigtable; the uploader computes the difference between local blockstore slots and Bigtable slots and uploads only missing ones (`solana-ledger` `bigtable_upload.rs`, https://docs.rs/crate/solana-ledger/1.9.9/source/src/bigtable_upload.rs). Local ledger pruning is not gated on the upload (K), so gaps happen and are patched with `solana-ledger-tool`.
- Voting validator is not blocked by archival; durability of history is best-effort and repaired after the fact.

### Aptos
- **Transaction Stream Service** (V): indexer-enabled *fullnodes* (not validators) expose an internal gRPC (`GetTransactionsFromNode`). A `GrpcManager` master **pulls** from upstream fullnodes and writes to a file store (GCS or local FS); `DataService` instances serve clients from a live cache or from the file store; clients resume with `starting_version`. Fullnode pruning may be enabled only after data is in the file store. https://aptos.dev/build/indexer/txn-stream/self-hosted , https://github.com/aptos-labs/aptos-core/tree/main/ecosystem/indexer-grpc (older layout: cache worker + Redis + file-store worker).
- **Quorum Store** (K): data dissemination is decoupled from ordering; a batch is orderable only once 2f+1 stake-weighted *signed* acknowledgements form a proof of availability. Relevant as a model for what a meaningful durability acknowledgement looks like. https://arxiv.org/abs/2206.04901 (Narwhal lineage), https://aptos.dev/network/blockchain/validator-nodes
- Validators are never blocked by indexers.

### Sui
- **Checkpoints** (K): the unit of export is a checkpoint whose summary is certified by a stake quorum, so any consumer can verify it without trusting the server. State sync between nodes is p2p pull with fallback to an archive when peers have pruned. https://docs.sui.io/concepts/sui-architecture/sui-security
- **Remote stores** (V): a separate `sui-checkpoint-blob-indexer` reads from a full node (gRPC fetch + streaming) or from another bucket and writes `{seq}.binpb.zst` objects plus `epochs.json`; progress is tracked in watermark files under `_metadata/watermarks/`; the docs recommend running 2-3 instances against the same bucket because writes are idempotent. Full nodes read the store for state sync, indexers for backfill. https://docs.sui.io/operators/data-management/remote-store-setup
- **Indexing framework** (V): consumers poll a remote store / bucket or a full node; each pipeline resumes from its own committed watermark. https://docs.sui.io/concepts/data-access/custom-indexers
- Validators are not in the export path.

### Cosmos SDK / CometBFT
- **ADR-038 state streaming** (V): `ABCIListener` plugins (`ListenFinalizeBlock`, `ListenCommit`) over hashicorp go-plugin gRPC, invoked inline from `BaseApp`. Config `async` and `stop-node-on-err` (sample config sets `stop-node-on-err = true`, only meaningful when `async = false`): the operator explicitly chooses between "lose data" and "halt the node". No timeout is specified. https://github.com/cosmos/cosmos-sdk/blob/main/docs/architecture/adr-038-state-listening.md
- **ADR-100 Data Companion Push API** (V): node-as-client pushes `BlockCommitted`, at-least-once, prune height advances only on companion response, buffer on disk up to a limit and then crash. The ADR itself notes the model "potentially facilitates halting of consensus if the interaction with the companion is unreliable". **Rejected 2023-05-03.** https://github.com/cometbft/cometbft/blob/main/docs/references/architecture/adr-100-data-companion-push-api.md
- **ADR-101 Data Companion Pull API** (V, adopted instead): node is the server (`BlockService.GetByHeight`, `GetLatestHeight` stream, `BlockResultsService.GetByHeight`), and a `PruningService` (`SetBlockRetainHeight`, `SetBlockResultsRetainHeight`, ...) on a separate privileged port lets the companion hold back pruning; the node prunes to the lower of application and companion retain heights. Trade-off stated: weaker delivery guarantee, but "the node does not crash if the companion is unavailable"; named risk is disk growth. https://github.com/cometbft/cometbft/blob/main/docs/references/architecture/adr-101-data-companion-pull-api.md
- **blocksync / statesync** (K): peers pull blocks by height and verify commits against the validator set; statesync uses light-client-verified snapshots. https://docs.cometbft.com/

### NEAR
- **Indexer framework / Lake** (V): `near-lake-indexer` is a regular non-validating nearcore node embedding the indexer framework; it writes `<12-digit height>/block.json` and `shard_N.json` to S3 (requester-pays), with `--concurrency` and resume modes `sync-from-latest` / `sync-from-interruption` / `sync-from-block`. Consumers poll S3. https://github.com/near/near-lake-indexer . Note: the NEAR docs state the hosted Lake stopped indexing new blocks on 2026-03-24 in favour of Neardata and the nearcore indexer (https://docs.near.org/data-infrastructure/lake-framework/near-lake) - a reminder that a single-operator bucket is an availability dependency for everyone downstream.

### Avalanche (K, lower confidence)
- AvalancheGo exposes an optional Index API (`--index-enabled`) that records accepted containers per chain for pull by index; archival is a node configuration (pruning disabled), and bootstrapping/state sync are peer pull. No validator-push to external archives. https://build.avax.network/docs/api-reference/index-api

### Polkadot (K)
- Archive nodes are ordinary full nodes started with archive pruning; they sync by peer pull, and finality is attached as GRANDPA justifications (and BEEFY for light bridges). Indexers (SubQuery, Subsquid, etc.) pull via RPC. Parachain block data availability uses erasure-coded chunks distributed to validators with signed availability bitfields, the canonical example of *signed* storage attestations gating progress. https://wiki.polkadot.network/docs/learn-parachains-protocol

### The Graph Firehose (cross-chain pattern, K)
- Instrumented reader nodes emit one-block files; a merger writes bundles to object storage; a relayer multiplexes several redundant readers and dedups; clients resume with an opaque fork-aware cursor. https://firehose.streamingfast.io/

---

## 3. Comparison tables per axis

### 3.1 Coupling: can a consumer stall a voting node?

| System | Voting node in export path? | Can consumer failure stall consensus? |
|---|---|---|
| **Hiero** | Yes, every CN | Yes when BLOCKS + GRPC (untimed block of handle thread, CN:.../HandleWorkflow.java:319); No in FILE_AND_GRPC (drops from buffer instead) |
| Ethereum | No (consumers pull; Engine API is same-operator local) | No |
| Solana | Only if operator loads Geyser on a validator | Yes in that case (documented warning); avoided operationally |
| Aptos | No (fullnodes) | No |
| Sui | No (full nodes + blob indexer) | No |
| Cosmos ADR-038 | Yes if plugin configured | Operator choice (`stop-node-on-err`) |
| CometBFT ADR-100 (rejected) | Yes | Yes - reason it was rejected |
| CometBFT ADR-101 | Yes, as server | No; cost is disk growth |
| NEAR | No | No |

### 3.2 Push vs pull, and resume semantics

| System | Direction | Resume token | Handshake |
|---|---|---|---|
| **Hiero** | CN pushes | BN's `nextExpectedBlock` from a separate status RPC, then header-by-header negotiation | none in-band |
| Ethereum p2p | pull (range) + gossip | slot range | `Status` (fork digest, finalized root, head) |
| Yellowstone | server stream | `from_slot` | subscribe request |
| Aptos | manager pulls FN; clients pull DataService | `starting_version` | request |
| Sui | indexer pulls FN / bucket | watermark file per pipeline | n/a |
| ADR-101 | companion pulls | height | n/a |
| Firehose | client pulls | fork-aware cursor | request |

### 3.3 Durability before prune

| System | What gates pruning on the source | Strength |
|---|---|---|
| **Hiero** | Unsigned ack from >= `minAcksRequiredPerBlock` (default 1) BN; hash in ack not checked | one operator's word |
| ADR-101 | Companion-set retain height, min'ed with app retain height | explicit, durable, source keeps serving |
| Aptos | Operator enables FN pruning after file store holds data | procedural |
| Sui | Independent; 2-3 idempotent writers to bucket; certified checkpoints verifiable | redundancy + self-verifying data |
| Solana | Not gated; gaps repaired later | weak |
| Ethereum | Protocol-mandated minimum serve window | protocol rule |
| Aptos Quorum Store / Polkadot availability | 2f+1 (or 2/3) *signed* attestations | cryptographic quorum |

### 3.4 Authentication

| System | Source authenticates sink | Sink authenticates source | Data self-authenticating |
|---|---|---|---|
| **Hiero** | optional TLS + cert pin (default off) | none in app | yes (block proof) |
| Engine API | JWT shared secret | JWT | n/a |
| ADR-101 | privileged port, not internet-exposed | - | commits verifiable |
| Aptos TSS | API keys at data service | - | no (trust operator) |
| Sui | bucket ACL | - | yes (certified checkpoint) |
| Ethereum p2p | noise + peer scoring | same | yes |

### 3.5 Dedup with many emitters

| System | Mechanism | Wasted bytes |
|---|---|---|
| **Hiero** | first header wins, others SkipBlock after the fact | whatever losers had in flight for one RTT + BN processing, per block, per extra publisher |
| gossipsub | message-id cache; eager mesh of D peers, lazy IHAVE/IWANT for others | bounded by mesh degree |
| Sui blob indexer | idempotent object writes | full duplicate writes, but off the validator |
| Solana Bigtable | diff of slot sets before upload | none |
| Firehose | relayer dedups redundant readers | off-chain only |

### 3.6 Finality / proof attachment and catch-up

| System | Unit exported | Proof | Lagging consumer catch-up |
|---|---|---|---|
| **Hiero** | block items, proof last | TSS / RSA / state proof verified by BN before ack | CN buffer (150 blocks) -> peer BN backfill (60s scan) -> CN upload bucket (10s poll) |
| Ethereum | block; finality is a later checkpoint event | attestations / sync committee | BlocksByRange from any peer; era files; Portal |
| Solana | shreds -> slots with Processed/Confirmed/Rooted | votes | repair protocol; Bigtable; snapshots |
| Sui | certified checkpoint | quorum signature on summary | p2p state sync, fallback to archive bucket |
| CometBFT | block + commit | 2/3 precommits | blocksync, statesync, companion GetByHeight |
| Aptos | transactions by version | ledger info sigs (not carried in stream) | file store |

---

## 4. Ranked opportunities for Hiero

1. **Remove third-party BN liveness from the consensus critical path (or bound it).** Every comparable system either keeps voting nodes out of the export path or, where a push/ack design was proposed (ADR-100), rejected it for exactly this coupling. In BLOCKS+GRPC mode a CN blocks `handleRound` without timeout once 150 blocks / 15 GB are unacked. If CNs holding more than 1/3 of stake share a BN failure domain (same BN operator, same cloud region, same bad BN release that fails verification of a new block format), the network halts. Adopt the ADR-101 shape: a durable on-disk spool on the CN with an explicit retain watermark advanced by acks; saturation consumes disk and raises alarms, not consensus. If back pressure is retained as a last resort, make it time-bounded and visible in-protocol.
2. **Make the acknowledgement mean something.** Check `block_root_hash` in the ack against the CN's own block hash (zero protocol change), require acks from >= 2 independent BNs on mainnet before pruning, and consider signed acks (Quorum Store / Polkadot bitfield style) so that "durably stored" is attributable.
3. **Let the CN serve history it already has on disk (pull repair).** In FILE_AND_GRPC mode the CN has block files but answers anything older than the memory buffer with TOO_FAR_BEHIND. Ethereum, CometBFT, Solana all let a lagging node pull a range from the source.
4. **Count the bucket path in durability accounting.** Hiero now has the Lake/remote-store pattern (CN upload bucket + BN BucketPoller) but the CN's ack watermark is unaware of it.
5. **In-band hello/resume handshake** carrying ledger id, CN identity, buffer range and the hash of the last common block, replacing the status-RPC-then-stream TOCTOU and giving an early, cheap divergence check.
6. **Authenticate publishers at the BN.** Any client that can reach the port can win ACCEPT slots and consume message budget.
7. **Announce-before-send dedup** for non-primary publishers of a BN (gossipsub lazy-pull analogue).
8. **Explicit flow-control signalling** instead of silently parking the delivery thread.
9. **Explicit BN sync-state** (catching-up vs live) so CNs do not churn connections against a BN that is backfilling.
10. **Redundant active streams per CN** (Sui's "2-3 idempotent writers", Firehose relayer) rather than one primary plus ack observers.
11. **Self-contained archive bundles** (era-file / Firehose merged-blocks analogue) as the canonical cold format in the bucket with an accumulator, so the bucket is verifiable independently of any BN.
12. **Multiple independently operated buckets** - NEAR Lake's 2026 shutdown shows the single-operator bucket risk.

Details, evidence and effort/impact for each are in the structured output returned alongside this report.

## 5. Caveats

- Rows marked (K) were not re-fetched in this session; exact constants (e.g. Ethereum `MIN_EPOCHS_FOR_BLOCK_REQUESTS`, Turbine FEC ratios, Yellowstone replay depth) should be confirmed before being quoted externally.
- Avalanche and Polkadot sections are from general knowledge only.
- The CN block-file upload sidecar is outside both repos; statements about it rely on BN:block-node/cloud-storage-download/.../CloudStorageDownloadConfig.java:9-11 describing "the bucket the consensus nodes upload blocks to".
- Not verified here: whether a GRPC-only CN regenerates unacked blocks after a crash between buffer persists (the buffer is only persisted at state-save and shutdown). Worth a dedicated check by the CN-buffer auditor.
