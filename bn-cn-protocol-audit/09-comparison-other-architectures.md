## Comparison with other DLT and replication architectures: what Hiero leaves on the table

Sources: three comparative studies (DLT data pipelines; log replication and WAN streaming; dissemination and data availability), consolidated here. Hiero statements are from production code at BN 232ca055 / CN 5c0d5a8c. Path prefixes used in citations:

- `CN:streaming/` = `CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`
- `CN:config/` = `CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/`
- `BN:publisher/` = `BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`
- `BN:backfill/` = `BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/`
- `BN:download/` = `BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/`
- `BN:proto/` = `BN:protobuf-sources/src/main/proto/block-node/api/`

Conventions:

- **Opportunity ids** are `CMP-n`. "Impact" is this section's severity. Where an audit finding covers the same defect, its id and severity are given; the audit finding is the authoritative statement of the defect, this section adds the external precedent and the design sketch.
- **Verification status** refers to the "Hiero today" claim: *confirmed* = re-read in code for this section; *partially-confirmed* = the core was re-read, some cited detail was taken from the comparative study; *unverified* = taken from the comparative study only.
- **External facts**: (V) = verified against the primary source during the audit; (K) = from general knowledge, not re-fetched; treat exact constants in (K) cells as approximate.

### Corrections applied to the comparative studies

Spot checks against the code and the audit findings changed these statements; the corrected versions are used below.

| Claim in a study | Corrected statement | Evidence |
|---|---|---|
| CN selects a BN "by priority group then latency" | Streaming selection is priority group, then uniformly random among in-range candidates. `sortBlockNodes` ranks by probe latency, but the streaming selector ends in `selectRandomCandidate`. Agrees with cn-connection-manager-7. | CN:streaming/BlockNodeConnectionManager.java:300-347, 445-452, 1318-1345 |
| "HTTP/2 ping / gRPC heartbeat are off unless the operator enables them in block-nodes.json" | Two parts. (a) The `heartbeatPeriod` knob is passed to a Helidon `GrpcClientProtocolConfig` (CN:streaming/config/BlockNodeHelidonGrpcConfiguration.java:60-70), but the PBJ client source unpacked for the audit contains no reference to it; cn-transport-5 reports the knobs have no effect on the PBJ path. (b) PBJ's receive loop sends an HTTP/2 PING on every read timeout and continues, with no ACK deadline ("FUTURE WORK: implement an uber timeout", `PbjGrpcCall.java:176-186` in the PBJ client jar); this is gap-x-quiescence-idle-windows-7. So a ping exists as a side effect, but nothing closes a connection whose pings go unanswered. | as cited |
| Ack-less BN is acted on after "about 150 s plus the 20 s action grace period" | `actionGracePeriod` (default 20s, CN:config/BlockBufferConfig.java:56) has no reader in `hedera-app` (x-liveness-13). The trigger is saturation >= `actionStageThreshold`=50% and not shrinking (CN:streaming/BlockNodeConnectionManager.java:788-826), about 150 s at defaults. cn-streaming-connection-2 adds that with a single configured BN there is no reaction at all (not re-verified here). | as cited |
| "Default writerMode is FILE_AND_GRPC" (stated as a mitigation) | Correct, and `streamMode` also defaults to `BLOCKS` (CN:config/BlockStreamConfig.java:42-46). The default configuration is therefore the silent-drop one: closed unacked blocks are removed from the gRPC buffer with a TRACE log (CN:streaming/BlockBufferService.java:958-982; cn-block-buffer-2). Halt semantics apply only to `BLOCKS`+`GRPC` (CN:streaming/BlockStreamingBase.java:79-82). | as cited |
| "BN ack is clamped below gaps" | Clamped below gaps the manager knows about (`correctForResendAndStreaming`), and the hash is `Bytes.EMPTY` when clamped (BN:publisher/LiveStreamPublisherManager.java:615-628). bn-publisher-handler-4 reports the watermark is not gap-free in general. | as cited |
| "Not checked: whether another plugin can emit the first PersistedNotification" | The manager acks on any successful notification above the last acked number regardless of source (BN:publisher/LiveStreamPublisherManager.java:586-634). gap-bn-optional-plugins-ack-path-4 reports a cloud upload success is a full ack trigger. | as cited |
| Send-timeout hazard "depends on PBJ/Helidon interrupt behaviour I did not read" | cn-streaming-connection-3 (medium) reports the cancelled write is frame-split and that writes to the stream are not serialized; treat the hazard as established by that finding, not by this section. | audit finding |

Still open from the studies: whether a `GRPC`-only CN regenerates unacked blocks after a crash between buffer persists (the buffer is persisted at state-save and shutdown only; see cn-block-buffer-6, cn-block-buffer-7).

### Comparison matrix

Hiero row first; every Hiero cell is cited in the opportunity that discusses it.

#### DLT export and dissemination designs

| System | Validator / consumer coupling | Push vs pull | Durability before prune | Resume handshake | Dedup of redundant copies | Authentication | Catch-up | Flow control |
|---|---|---|---|---|---|---|---|---|
| **Hiero (HEAD)** | Every CN is in the export path. `BLOCKS`+`GRPC`: handle thread blocks untimed at 150 blocks / 15g unacked. Default `BLOCKS`+`FILE_AND_GRPC`: unacked blocks dropped from the gRPC buffer | CN pushes items as produced, proof last; one streaming connection per CN, ack-only observers when k>1 | Unsigned cumulative ack by block number from `minAcksRequiredPerBlock`=1 endpoint; hash on the wire but unread; BN acks after verify + write without fsync | Out of band: unary `serverStatus` probe, then header-by-header ACCEPT / Skip / Resend / Behind / EndOfStream | BN: first header wins a CAS, losers get `SkipBlock` after bytes are in flight | CN->BN TLS optional, default off, optional SHA-384 pin; BN does not authenticate publishers; data is self-authenticating (block proof) | CN in-memory buffer (150 blocks, 10 acked) -> peer-BN backfill (60 s scan, 10 blocks/call) -> CN upload bucket (10 s poll) | BN parks the delivery thread on a message-count budget; no signal to the CN; CN wraps blocking writes in a timeout |
| Ethereum | None to third parties; Engine API is same-operator, local (K) | Consumers pull; p2p is gossip plus req/resp (K) | Protocol-mandated minimum serve window (K) | `Status`: fork digest, finalized root/epoch, head (K) | gossipsub message-id cache, eager mesh + IHAVE/IWANT (K) | Engine API JWT; p2p authenticated sessions, peer scoring (K) | `BeaconBlocksByRange` from any peer; era files; Portal (K) | Explicit req/resp error codes, per-peer rate limits (K) |
| Solana | Geyser runs in-process; docs warn any plugin delay can make the validator fall behind (V); run on non-voting nodes in practice (K) | Turbine push tree + pull repair (K); Yellowstone server stream (K) | Pruning not gated on archive upload; gaps repaired later (K) | `from_slot` on subscribe (K) | Bigtable uploader diffs slot sets before upload (V) | n/a | Repair protocol; Bigtable; snapshots (K) | Yellowstone drops slow subscribers (K) |
| Aptos | Validators not in export path; fullnodes feed the stream service (V) | GrpcManager pulls fullnodes, writes file store; clients pull (V) | Operator enables fullnode pruning after file store holds data (V); Quorum Store: 2f+1 signed, persisted acks (K) | `starting_version` (V) | n/a (single puller) | API keys on hosted stream | File store | Lag/watermark exposed |
| Sui | Validators not in export path (V) | Blob indexer pulls a full node or bucket (V) | 2-3 idempotent writers to one bucket; quorum-certified checkpoints (V) | Watermark files per pipeline (V) | Idempotent object writes (V) | Bucket ACL; data self-authenticating | p2p state sync, automatic fallback to archive bucket (V) | Watermark/lag |
| CometBFT ADR-101 (adopted) | Node is server; "does not crash if the companion is unavailable"; cost is disk growth (V) | Companion pulls `GetByHeight` (V) | Companion sets retain height; node prunes to min(app, companion) (V) | Height | n/a | Pruning service on separate privileged port (V) | Same pull API; blocksync (K) | Consumer self-paces |
| CometBFT ADR-100 (rejected 2023-05-03) | Push, prune on ack, crash when buffer full; ADR notes it "potentially facilitates halting of consensus" (V) | Node pushes | Companion response | Resend from last confirmed | n/a | - | - | - |
| Cosmos ADR-038 | Inline listener; operator chooses lose-data vs halt (`stop-node-on-err`) (V) | Node pushes to plugin | n/a | n/a | n/a | local plugin | n/a | none; no timeout specified (V) |
| NEAR Lake | Non-validating node writes S3 (V) | Consumers poll bucket | Bucket is system of record; hosted Lake stopped indexing 2026-03-24 (V) | `sync-from-block` / `-interruption` (V) | n/a | Requester-pays bucket | Bucket | n/a |
| Narwhal / Quorum Store | Validators are the availability layer | Broadcast once; pull missing from certificate signers | 2f+1 signed acks bound to digest; signers store until GC/expiry | n/a | Digests only in ordering path | Signed by validators | Any signer serves | n/a |
| Bitcoin BIP152 | n/a | Announce-then-pull, or unsolicited compact block from up to 3 chosen peers | n/a | n/a | Header/short-id first; body almost never re-sent | n/a | Headers-first, parallel multi-peer download (from memory) | n/a |

#### Log replication systems

| System | Coupling | Push vs pull | Durability before ack/prune | Resume / log matching | Dedup / idempotence | Identity | Catch-up | Flow control and failure detection |
|---|---|---|---|---|---|---|---|---|
| Kafka | `acks=all` + `min.insync.replicas`: producer fails fast if ISR too small | Followers pull by offset; one path for live and catch-up | In every in-sync replica; replication instead of per-message fsync | Leader epoch truncation (KIP-101) | `(producerId, epoch, sequence)` per batch (KIP-98) | Principal-keyed quotas; epoch fences zombies | On-disk log, same fetch path | `throttle_time_ms` returned to client; `replica.lag.time.max.ms`=30 s drops laggards from ISR |
| BookKeeper / Pulsar | Ack after `ackQuorum` bookies | Client pushes to ensemble | Journal group-commit + fsync on ackQuorum | Ledger fencing on recovery | Entry ids | Fencing | Ledger recovery | - |
| Raft | Commit on majority | Leader pushes AppendEntries | Followers persist before replying | `prevLogIndex/prevLogTerm` check | Entry index | Term | `nextIndex` back-off, `InstallSnapshot` | Heartbeats, election timeout |
| PostgreSQL | `synchronous_commit` level is a named knob; `ANY k` quorum | Standby pulls WAL | `remote_write` / `on` / `remote_apply` | LSN | LSN | Slot | Replication slot retains WAL, bounded by `max_slot_wal_keep_size` | `wal_sender_timeout` (from memory) |
| NATS JetStream | - | Pull consumers request batch / `max_bytes` | - | Consumer sequence | - | - | Stream replay | `AckWait` redelivery, `MaxAckPending` |
| gRPC / HTTP/2 practice | - | - | - | - | - | - | - | Byte windows; keepalive PING with timeout (default 20 s, off by default on clients) (V); backoff 1 s x1.6 to 120 s with +/-20% jitter |

### Where Hiero is as good as or better

- **Self-authenticating unit with proof verified before ack.** The BN verifies the block proof before persisting and acking (BN:publisher/LiveStreamPublisherManager.java:586-634). Aptos's transaction stream carries no ledger-info signatures and Geyser/Yellowstone consumers trust the operator; Hiero matches Sui's certified checkpoints and CometBFT commits here. This is what makes any source equally good for backfill and makes parallel multi-source repair trust-free (CMP-12). Caveat: the strength of that verification is questioned by bn-messaging-verify-persist-ack-3 (high) and bn-backfill-recovery-1 (high); those are implementation defects, not design gaps.
- **Deterministic content exploited for multi-writer ingest.** Many publishers, block number as natural idempotency key, BN-side dedup (BN:publisher/LiveStreamPublisherManager.java:1099-1131, 1220-1227). Kafka needs producer ids and epochs to get what Hiero gets from determinism. No leader election or fencing is needed for correctness.
- **Low-latency live path.** Push of items before the proof exists gives BNs lower latency than any poll-a-bucket design (NEAR Lake, Sui remote store, Aptos file store). The comparison does not argue for replacing push with pull on the live path; it argues for a pull path underneath it.
- **Quorum-ack machinery already exists.** k-th-highest watermark across endpoints with expiry of disconnected sources (CN:config/BlockBufferConfig.java:62-63; CN:streaming/BlockBufferService.java:531-605). The mechanism is the right shape; the default (1), the lack of ack validation and the dependence on other CNs are the gaps (CMP-1, CMP-3).
- **The hash is already on the wire.** `BlockAcknowledgement.block_root_hash` (BN:proto/block_stream_publish_service.proto:279-306) makes a Raft-style log-matching check a CN-only change.
- **Both a stream path and an object-store path exist.** Most systems have one or the other. Hiero has not yet composed them (CMP-6).
- **Transport choices are sound.** One HTTP/2 stream per TCP connection means no cross-stream head-of-line blocking; batching (`maxRequestDelay`=100ms, 2 MB soft limit; CN:config/BlockNodeConnectionConfig.java:69) is comparable to Kafka `linger.ms`/`batch.size`. QUIC/HTTP3 would add little for a single ordered stream. The `serverStatus` pre-probe is a reasonable analogue of Raft `nextIndex` discovery. The 24 h stream reset is jittered (30m).
- **Full replication is the right fit.** With a small, independently operated BN set, blocks capped at `maxBlockSizeBytes`=20971520 (CN:config/BlockStreamConfig.java:56) and consumers that expect whole blocks from one BN, k full copies are cheap. Erasure coding (Turbine, Polkadot, PeerDAS, Walrus) is not recommended (CMP-20).
- **CN-side server authentication is better than most indexer feeds** when configured: per-BN TLS with SHA-384 certificate pinning (CN:streaming/config/BlockNodeTlsConfiguration.java:91-114). It is off by default (CMP-15).

The structural outlier is the coupling: Hiero is the only surveyed production design in which a voting node pushes to third-party-operated archive infrastructure and can be configured to stall transaction handling on its acknowledgement. The closest analogue, CometBFT ADR-100, was rejected for that coupling. That is a deliberate choice (the block stream is the product), which is why the ack contract, retention and catch-up path need consensus-grade rigour.

### Ranked opportunities

Ranking within each group is by impact, then effort.

| Id | Opportunity | Dimension | Impact | Effort | Status | Related audit findings |
|---|---|---|---|---|---|---|
| CMP-1 | Validate acks: check root hash, bound to produced blocks | safety | high | small | confirmed | cn-streaming-connection-1, bn-publisher-handler-4, x-safety-12, x-safety-11 |
| CMP-2 | Define the durability contract behind an ack (fsync or quorum) | safety | high | medium | confirmed | bn-messaging-verify-persist-ack-1, gap-bn-optional-plugins-ack-path-4 |
| CMP-3 | Self-sufficient k>=2: second live stream or observer promotion | availability | high | medium | partially-confirmed | gap-x-multi-ack-observer-mode-1/-2/-3, cn-connection-manager-7 |
| CMP-4 | Durable spool + retain watermark instead of 150-block drop-or-stall | availability | high | large | confirmed | cn-block-buffer-1, cn-block-buffer-2, x-safety-6, cn-block-buffer-4 |
| CMP-5 | Serve on-disk history from the CN (pull repair) | resilience | high | medium | partially-confirmed | cn-block-buffer-4, cn-streaming-connection-4, bn-tests-3 |
| CMP-6 | Count the bucket in durability accounting; more than one bucket | availability | high | medium | partially-confirmed | cn-block-buffer-2, bn-backfill-recovery-13 |
| CMP-7 | Ack-age failure detector; stall check that acts | availability | high | small | confirmed | cn-streaming-connection-2, x-liveness-13, cn-streaming-connection-7 |
| CMP-8 | BN-to-BN announce/pull mesh | availability | high | large | unverified | gap-x-multi-ack-observer-mode-2 |
| CMP-9 | Transport keepalive with an ACK deadline | resilience | medium | small | confirmed (corrected) | cn-transport-5, gap-x-quiescence-idle-windows-7, bn-server-runtime-6 |
| CMP-10 | Exponential backoff with jitter | resilience | medium | small | confirmed | cn-connection-manager-2 |
| CMP-11 | Explicit flow-control signalling (throttle / credit) | resilience | medium | medium | partially-confirmed | bn-publisher-handler-1, bn-publisher-handler-6, cn-tests-5 |
| CMP-12 | Parallel multi-source backfill, ledger-based peer discovery | resilience | medium | medium | partially-confirmed | bn-backfill-recovery-10, -5, -6 |
| CMP-13 | In-band Hello/resume with ledger id, range, last-common hash, sync state, session epoch | resilience | medium | medium | partially-confirmed | spec-conformance-3, x-security-10, gap-cn-iss-fatal-path-1, cn-connection-manager-6 |
| CMP-14 | Send timeout closes the stream; resume on a new one | resilience | medium | medium | unverified | cn-streaming-connection-3, cn-tests-6, x-performance-1 |
| CMP-15 | Authenticate publishers at the BN; TLS on by default | safety | medium (audit: high) | medium | partially-confirmed | x-security-1, x-security-4, bn-server-runtime-3 |
| CMP-16 | Signed receipts and a network-level availability checkpoint | safety | medium | large | partially-confirmed | x-safety-12 |
| CMP-17 | Completion-based multi-publisher ingest | performance | medium | medium | partially-confirmed | x-security-4, gap-x-quiescence-idle-windows-1, bn-publisher-manager-4 |
| CMP-18 | Latency-aware BN selection | performance | medium | small | confirmed | cn-connection-manager-7 |
| CMP-19 | Role-based publishing (eager / standby) to cut duplicate bytes | efficiency | low-medium | medium | partially-confirmed | cn-streaming-connection-8, gap-x-multi-ack-observer-mode-6 |
| CMP-20 | In-block sequence / item offset | efficiency | medium | medium | unverified | gap-x-concurrency-2-7, bn-publisher-handler-11 |
| CMP-21 | Compress once per block or use a dictionary | efficiency | low | medium | partially-confirmed | x-performance-7, bn-messaging-verify-persist-ack-12 |
| CMP-22 | Self-verifying archive bundles for the bucket | performance | low | medium | unverified | bn-backfill-recovery-9 |
| CMP-23 | Erasure coding across BNs: evaluated, not recommended | efficiency | low | large | n/a | - |

### Safety

#### CMP-1 Validate acknowledgements at the CN (impact high, effort small, confirmed)

- **Others.** Raft AppendEntries carries `prevLogIndex/prevLogTerm` and the follower rejects on mismatch (https://raft.github.io/raft.pdf). Kafka detects divergence by leader epoch (KIP-101, https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation). Narwhal, Quorum Store, Walrus and Polkadot bind a storage receipt to the content digest and a signer before the producer relies on it (https://arxiv.org/html/2105.11827v4, https://gregnazario.github.io/AIPs/aips/26/, https://docs.wal.app/design/architecture.html).
- **Hiero today.** `acknowledgeBlocks` passes only the number to the buffer; a search of `CN:streaming/` for `blockRootHash` returns nothing. An ack above the produced or streamed block advances the cursor with `Math.max(current, ack+1)` (CN:streaming/BlockNodeStreamingConnection.java:278-320). `EndOfStream.block_number` is also treated as an ack (CN:streaming/BlockNodeObservingConnection.java:139-143; CN:streaming/BlockNodeStreamingConnection.java:341, from the study). The BN sends the hash, or `Bytes.EMPTY` when the ack is clamped (BN:publisher/LiveStreamPublisherManager.java:622-631).
- **Gap.** A BN on the wrong network, restored from a stale or foreign data set, or simply faulty, makes the CN mark everything up to its number acknowledged, prune to `ackedBlocksToRetain`=10, and skip streaming those blocks. With `minAcksRequiredPerBlock`=1 one BN suffices; with TLS off (the default) an on-path party can forge acks. The check that would catch it costs no wire bytes.
- **Sketch.**
  1. Keep a small `blockNumber -> rootHash` map on the CN covering recent blocks, retained past pruning.
  2. On ack: if `block_number` > last block this CN has closed, do not count it and do not jump; hold it until the local block exists, then compare. Treat a far-ahead ack as a BN fault.
  3. If `block_root_hash` is non-empty and differs: do not advance the watermark, close with a non-transient reason, raise a metric. Empty means unverifiable, never a match.
  4. Protocol: make the hash mandatory for the exact block acked (the BN can ack `(n, hash_n)` for the clamped block instead of sending empty). Apply the same checks to `EndOfStream.block_number`.
- **Tests this implies.** A BN that acks far above the CN tip; a BN that acks the right number with a wrong hash (x-safety-13 notes neither exists today).

#### CMP-2 Define what an ack promises: synced or replicated (impact high, effort medium, confirmed)

- **Others.** Kafka `acks=all` + `min.insync.replicas` replicates instead of fsyncing per message (https://kafka.apache.org/documentation/#design). BookKeeper acks after `ackQuorum` bookies have journaled with group-commit fsync (https://bookkeeper.apache.org/docs/development/protocol). PostgreSQL names the level (`remote_write` / `on` / `remote_apply`, `ANY k`; https://www.postgresql.org/docs/current/runtime-config-replication.html). Quorum Store validators sign only after persisting and promise to serve until expiry (https://gregnazario.github.io/AIPs/aips/26/).
- **Hiero today.** The BN acks every handler on the first successful `PersistedNotification` above the last acked number, whatever plugin or source produced it (BN:publisher/LiveStreamPublisherManager.java:586-634). No `force(`, `sync()`, `DSYNC` or `ATOMIC_MOVE` appears in `blocks-file-recent` or `base` main sources (re-run for this section); the recent-files plugin writes to the final path and notifies after flush/close (BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileRecentPlugin.java:395-448, from the study). CN defaults: `minAcksRequiredPerBlock`=1, `ackedBlocksToRetain`=10 (CN:config/BlockBufferConfig.java:60-62). The proto says only "verified, and that block is persisted" (BN:proto/block_stream_publish_service.proto:270-278).
- **Gap.** A default ack is neither synced nor replicated, weaker than either Kafka mode. A BN host crash inside the OS writeback window after acking loses blocks the CN has already pruned; in `GRPC` writer mode there is no CN-side file. A torn file can sit at the final path (bn-messaging-verify-persist-ack-1, high).
- **Sketch.** Pick one and write it into the proto comment and docs:
  - *Synced*: write to a temp name, fsync file, atomic rename, fsync directory, then emit `PersistedNotification`. At a 2 s cadence, group-committing a few blocks per fsync is cheap.
  - *Replicated*: state that a single ack is not durable; mainnet runs `minAcksRequiredPerBlock`>=2 across failure domains (needs CMP-3 to be safe).
  - Either way, add a `durability` enum to `BlockAcknowledgement` or `serverStatus` (e.g. `PAGE_CACHE`, `LOCAL_SYNCED`, `LOCAL_AND_ARCHIVE`) so operators can require a level.
  - Validate with kill -9 / power-loss on a fault-injecting filesystem (dm-flakey, LazyFS); bn-tests-8 notes no such test exists.

#### CMP-15 Authenticate publishers at the BN; make TLS the CN default (impact medium here, audit severity high via x-security-1; effort medium; partially-confirmed)

- **Others.** Engine API requires JWT on a dedicated port (https://github.com/ethereum/execution-apis/tree/main/src/engine). CometBFT ADR-101 puts the pruning service on a separate privileged port. Kafka keys quotas by principal and fences zombies by producer epoch (KIP-98).
- **Hiero today.** CN->BN TLS defaults to `DISABLED` per BN entry (CN:streaming/config/BlockNodeConfiguration.java:73-76); pinning is available when enabled (CN:streaming/config/BlockNodeTlsConfiguration.java:91-114). The CN design doc says mutual TLS is not supported (CN:hedera-node/docs/design/app/blocks/block-nodes-json.md, from the study). The publish proto has no node id, epoch or signature; the only identification is an optional `hiero-correlation-id` header (CN:streaming/BlockNodeClientFactory.java). The helm ingress TLS block is commented out (BN:charts/block-node-server/values.yaml:87-94, from the study). The first client to present the next header wins ACCEPT (BN:publisher/LiveStreamPublisherManager.java:1220-1227). Budgets and penalties are keyed by server-assigned handler id (BN:publisher/LiveStreamPublisherManager.java:1437-1470, from the study), so they reset on reconnect.
- **Gap.** Block proofs protect the integrity of stored data but not the liveness of ingestion: any peer can take ACCEPT slots and stall, and consumes the aggregate budget (`totalMessageBudgetPerInterval`=1000, BN:publisher/PublisherConfig.java:54) shared by all publishers. The BN cannot attribute a bad stream to a consensus node.
- **Sketch.** A signed `Hello` (CMP-13) using the CN's roster signing key, or mTLS with certificates from the roster; the BN already tracks network verification data. Key priority, budgets and penalties by authenticated node id; close older session epochs from the same node. Flip CN-side TLS to on for non-loopback BNs before the cutover. cn-transport-6 and cn-transport-7 list TLS client defects to fix first.

#### CMP-16 Signed receipts and a network-level availability checkpoint (impact medium, effort large, partially-confirmed)

- **Others.** Walrus posts an aggregated 2/3 receipt certificate on-chain as the point of availability (https://docs.wal.app/design/architecture.html). Polkadot records signed availability bitfields on the relay chain (https://wiki.polkadot.com/docs/learn-parachains-protocol). Narwhal and Quorum Store carry the availability proof in consensus messages.
- **Hiero today.** `BlockAcknowledgement` has a number and an optional hash, no signer (BN:proto/block_stream_publish_service.proto:279-306). The CN keys acks by configured endpoint (CN:streaming/BlockBufferService.java:531-547). Each CN decides alone when a block is safe to forget; nothing is recorded network-wide.
- **Gap.** No party can prove afterwards which BNs claimed block N, so a BN that acks and loses data is not accountable, and there is no network fact "block N is held by >= k independent BNs" for pruning of CN block files or upgrade freezes to depend on (compare x-safety-11, x-lifecycle-upgrade-1).
- **Sketch.** Registered BN key; BN signs `(block_number, root_hash)` over a range tip to keep cost low; CNs aggregate k distinct signatures into an availability certificate and record a periodic checkpoint (highest certified block) in state. This is also the natural property for a formal model of the protocol. Do CMP-1 and CMP-2 first; they give most of the safety at a fraction of the cost.

### Resilience and availability

#### CMP-3 Make k>=2 self-sufficient per CN (impact high, effort medium, partially-confirmed)

- **Others.** Sui recommends 2-3 redundant idempotent writers (https://docs.sui.io/operators/data-management/remote-store-setup). Firehose runs redundant readers behind a deduplicating relayer (https://firehose.streamingfast.io/). gRPC hedging sends one call to several backends (https://github.com/grpc/proposal/blob/master/A6-client-retries.md). Narwhal needs 2f+1 signed acks.
- **Hiero today.** One active streaming connection (CN:streaming/BlockNodeConnectionManager.java:82). With k>1 the CN opens observers that send only `AcknowledgeOnly` (CN:streaming/BlockNodeObservingConnection.java:22-27, 168-176) and computes the k-th highest watermark (CN:streaming/BlockBufferService.java:579-604). A disconnected endpoint's ack counts for 60 s. No path promoting an observer to a full stream was found (medium confidence in the study).
- **Gap.** At k=1 a pruned block exists on one BN. At k>=2 the second copy exists only if another CN or backfill delivers it to the observed BN; default backfill cadence (60 s scan) is slower than `maxObserverIdleSeconds`=30 (gap-x-multi-ack-observer-mode-2). Fewer than k acking endpoints freezes the watermark with no degraded mode (gap-x-multi-ack-observer-mode-1), which in `BLOCKS`+`GRPC` reaches back pressure after 150 blocks. The threshold counts endpoints, not operators. Failover of the single stream is detect-then-switch.
- **Sketch.**
  - Allow N>=2 concurrent streaming connections to BNs in distinct failure domains; add a `failureDomain` (operator/region) field per entry in block-nodes.json and count acks per domain.
  - Cheaper variant: when an observed BN's watermark lags the streaming BN by more than a few blocks, start sending `block_items` on that connection. The proto already says a publisher that sends items becomes active again.
  - Pair with CMP-19 so the second stream costs headers, not bodies, when the BN already has the block.
  - Metric and alert: "blocks acked by fewer than k domains".

#### CMP-4 Durable spool with a retain watermark, replacing drop-or-stall at 150 blocks (impact high, effort large, confirmed)

- **Others.** CometBFT ADR-101 (V): node serves `BlockService.GetByHeight`; `PruningService.SetBlockRetainHeight` holds back pruning; the cost of an absent companion is disk growth (https://github.com/cometbft/cometbft/blob/main/docs/references/architecture/adr-101-data-companion-pull-api.md). ADR-100, the push/ack/crash-when-full design, was rejected (https://github.com/cometbft/cometbft/blob/main/docs/references/architecture/adr-100-data-companion-push-api.md). PostgreSQL slots retain WAL until confirmed, bounded by `max_slot_wal_keep_size`. Cosmos ADR-038 makes halting an explicit operator choice (https://github.com/cosmos/cosmos-sdk/blob/main/docs/architecture/adr-038-state-listening.md). Solana's Geyser docs warn about the coupling (https://docs.anza.xyz/validator/geyser). Aptos, Sui and NEAR keep validators out of the export path.
- **Hiero today.** `maxBlocks`=150, `maxBytes`=15g, `recoveryThreshold`=85%, `workerInterval`=1s, in memory (CN:config/BlockBufferConfig.java:52-57); `blockPeriod`=2s (CN:config/BlockStreamConfig.java:53-54). In `BLOCKS`+`GRPC`, `HandleWorkflow.handleRound` calls `ensureNewBlocksPermitted()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/workflows/handle/HandleWorkflow.java:319), an untimed `cf.get()` that re-enters while the buffer is unavailable (CN:streaming/BlockBufferService.java:722-746). In every other mode, including the default, unacked blocks are removed once limits are exceeded (CN:streaming/BlockBufferService.java:958-982).
- **Gap.** About 5 minutes of BN unavailability or BN-side rejection either parks a CN's handle thread indefinitely or silently removes blocks from the only gRPC-servable store. If CNs with more than 1/3 of stake share a BN failure domain (operator, region, or a BN release that cannot verify a new block format and ends every stream), `GRPC` mode halts the network on infrastructure outside consensus; cn-block-buffer-1 adds that freeze and config transactions are blocked too and the state survives restart. Release needs saturation to fall to 85%, so recovery is slow.
- **Sketch.**
  - Append-only per-block spool on local disk, sized by time (hours) and bytes, with a small hot window in memory. Prune point = `min(ack watermark - retain, spool bound)`; the watermark is advanced by validated acks (CMP-1) or confirmed bucket writes (CMP-6).
  - Saturation raises alarms and consumes disk. If consensus back pressure is kept as a last resort: tie it to spool exhaustion, make it time-bounded and network-governed, and stagger it so not all CNs engage together.
  - Retain acked blocks for a time window covering a BN restart (minutes), not 10 blocks.
  - Decide and document before the cutover which `writerMode` mainnet runs; the two modes have opposite failure semantics (halt vs silent drop).

#### CMP-5 Let the CN serve history it already has on disk (impact high, effort medium, partially-confirmed)

- **Others.** Ethereum peers must serve `BeaconBlocksByRange` for a protocol-mandated window (https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/p2p-interface.md). Kafka followers catch up from the leader's on-disk log on the same fetch path. Solana has a repair protocol (https://docs.anza.xyz/consensus/turbine-block-propagation). Aptos GrpcManager pulls arbitrary version ranges (https://aptos.dev/build/indexer/txn-stream/self-hosted).
- **Hiero today.** `ResendBlock`/`BehindPublisher` are served only from the in-memory buffer; otherwise the CN closes with `EndStream(TOO_FAR_BEHIND)` (CN:streaming/BlockNodeStreamingConnection.java:410-431, 442-491, 1195-1206). In `FILE_AND_GRPC` every block is also written to a local file (CN:streaming/FileAndGrpcBlockItemWriter.java) that the protocol cannot reach. The BN then depends on peer backfill (`scanInterval`=60000, BN:backfill/BackfillConfiguration.java:43) or the bucket poller (`pollIntervalMs`=10000, `aheadThresholdBlocks`=10, BN:download/CloudStorageDownloadConfig.java:39-40).
- **Gap.** A BN more than about 10 blocks (20 s) behind the acked tip when a CN fails over to it cannot be served by the node that authored the data and still holds it. During a correlated BN outage every BN is in that state and there may be no healthy peer to backfill from.
- **Sketch.** Back `ResendBlock`/`BehindPublisher` with the spool (CMP-4) or, as an interim, the on-disk block files: stream below the hot window rate-limited and at lower priority than live blocks. Alternative: a read-only `GetBlockRange` on the CN for BNs. Define a minimum serve window as a network property, as Ethereum does.

#### CMP-6 Compose the bucket path with the ack path; do not depend on one bucket (impact high, effort medium, partially-confirmed)

- **Others.** NEAR Lake, Sui remote stores, Aptos file store, Solana Bigtable upload and Firehose merged blocks treat an object store as the durable system of record with live streams as a latency optimisation; Sui tracks progress with watermark files in the bucket. NEAR's hosted Lake stopped indexing new blocks on 2026-03-24 (https://docs.near.org/data-infrastructure/lake-framework/near-lake); Ethereum deliberately distributes history across era mirrors and Portal.
- **Hiero today.** BN HEAD polls "the bucket the consensus nodes upload blocks to" with exactly one `endpointUrl`/`bucketName`/credential set (BN:download/CloudStorageDownloadConfig.java:9-11, 33-43). The CN ack watermark is fed only by BN acks (CN:streaming/BlockBufferService.java:531-547). The uploader is outside both repos.
- **Gap.** The two paths are not composed. In `GRPC` mode a CN can stall waiting for acks on blocks already durable in a bucket; in the default mode it drops unacked blocks without knowing whether the upload succeeded, so the bucket silently becomes the backstop for every block no BN acked, as one endpoint with one credential and no in-protocol evidence of upload.
- **Sketch.**
  - Durability = "validated BN ack quorum OR confirmed bucket write"; the uploader reports confirmations through a local file/endpoint into the same watermark, or the CN uploads itself.
  - Specify the bucket as multi-writer idempotent with a published layout and a watermark object.
  - BN plugin: a list of bucket sources with failover; different CN operators upload to different providers.
  - Monitoring that reconciles CN-produced height, BN-acked height and bucket height per source.

#### CMP-7 Ack-age failure detector; make the stall check act (impact high, effort small, confirmed)

- **Others.** Kafka drops a follower from the ISR after `replica.lag.time.max.ms`=30 s (https://kafka.apache.org/documentation/#brokerconfigs). JetStream redelivers after `AckWait` (https://docs.nats.io/nats-concepts/jetstream/consumers).
- **Hiero today.** Ack latency (`highLatencyThreshold`=30s, 5 consecutive; CN:config/BlockNodeConnectionConfig.java:65-66) is evaluated only when an ack arrives (CN:streaming/BlockNodeStats.java:218-255, from the study). `checkActiveStreamingConnectionStalled` only logs (CN:streaming/BlockNodeConnectionManager.java:864-885). The remaining trigger is unacked saturation at the 50% action stage and not shrinking (CN:streaming/BlockNodeConnectionManager.java:788-826). `actionGracePeriod` is unread.
- **Gap.** A BN that keeps reading bytes but stops acking (stuck verification or storage, e.g. bn-publisher-handler-2, bn-messaging-verify-persist-ack-5) is not acted on for about 75 blocks = 150 s.
- **Sketch.** New trigger: "oldest block whose `BlockEnd` was sent on this connection and is unacked is older than T" (default 10-15 s), closing with a reason that selects another BN without penalising one that is merely catching up. Make the worker-stall check close after a threshold. Either wire `actionGracePeriod` to something or delete it.

#### CMP-8 BN-to-BN live announce/pull mesh (impact high, effort large, unverified)

- **Others.** Bitcoin relays by announce-then-pull or unsolicited compact block from up to 3 peers (https://github.com/bitcoin/bips/blob/master/bip-0152.mediawiki). Turbine has the leader send once into a fan-out tree with repair. Narwhal workers broadcast once and peers pull anything missing from certificate signers.
- **Hiero today.** BNs get live blocks only from CN publishers. BN-to-BN transfer is poll-based backfill from a static peer file, or the bucket poller. The BN acks all connected publishers when a block is persisted from any source (BN:publisher/LiveStreamPublisherManager.java:586-634).
- **Gap.** A BN listed by one CN has one live source. The observer/k-ack design needs BNs to hold blocks they were not sent, but the only way they get them is polling with tens of seconds of delay. Network-wide redundancy is an accident of operator configuration.
- **Sketch.** Each BN subscribes to a few peers and receives `(block_number, root_hash)` as soon as a peer has verified a block; if it is not already receiving that block from a publisher it pulls it immediately. The subscribe API and verification path carry the data; new parts are the announce message, peer selection, and a "do not pull what a publisher is mid-way through" rule. This turns k-of-n acks into one CN upload plus BN-to-BN relays and is the alternative to CMP-3's second stream; choose one as the primary mechanism.

#### CMP-9 Transport keepalive with an ACK deadline (impact medium, effort small, confirmed with correction)

- **Others.** gRPC keepalive: PING every `KEEPALIVE_TIME`, close if unacked within `KEEPALIVE_TIMEOUT` (default 20 s); recommended for long-lived streams (https://grpc.io/docs/guides/keepalive/).
- **Hiero today.** See the corrections table: PBJ pings on read timeout without a deadline; the Helidon `heartbeatPeriod` passthrough is not consumed on the PBJ path (cn-transport-5). BN server HTTP/2 config has no ping; idle reaper is 120 min and PINGs do not count as activity (gap-x-quiescence-idle-windows-2); dead peers are not detected server-side (bn-server-runtime-6).
- **Gap.** Half-open TCP (NAT/firewall state loss, host power loss, asymmetric partition) is found only when send windows fill and send timeouts fire, or via buffer saturation.
- **Sketch.** In PBJ: a keepalive period independent of the read timeout and a PING-ACK deadline that fails the call. On the BN: server-initiated PING with a deadline, and count PING as liveness but not as stream activity. Defaults around 20-30 s period, 10-20 s timeout. Test with one-direction packet drop and no RST (cn-tests-1).

#### CMP-10 Exponential backoff with jitter (impact medium, effort small, confirmed)

- **Others.** gRPC connection backoff 1 s, x1.6, 120 s cap, +/-20% jitter (https://github.com/grpc/grpc/blob/master/doc/connection-backoff.md); Kafka KIP-580; Envoy outlier ejection grows with each ejection (https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/outlier); AWS full jitter (https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/).
- **Hiero today.** `globalCoolDownSeconds`=10, `basicNodeCoolDownSeconds`=15, `extendedNodeCoolDownSeconds`=30 (CN:config/BlockNodeConnectionConfig.java:77-79), applied as now+N (CN:streaming/BlockNode.java:608-650, from the study). Jitter exists only for the 24 h reset.
- **Gap.** After a BN restart or regional blip every CN's cool-down expires on the same schedule; a persistently failing BN is retried every 15-30 s forever.
- **Sketch.** Per-BN full-jitter exponential backoff (base ~1 s, cap 60-120 s, reset after a sustained healthy period); jitter the global cool-down and status probes too.

#### CMP-11 Explicit flow-control signalling instead of silent parking (impact medium, effort medium, partially-confirmed)

- **Others.** Kafka returns `throttle_time_ms` and mutes the channel (https://kafka.apache.org/documentation/#design_quotas). HTTP/2 and gRPC flow control are byte-based (https://www.rfc-editor.org/rfc/rfc9113#name-flow-control). JetStream pull consumers request explicit batch/`max_bytes` credit. Yellowstone drops slow subscribers rather than slowing the node.
- **Hiero today.** `perHandlerMessageBudget`=100 and `totalMessageBudgetPerInterval`=1000 per `flowControlRefreshIntervalNanos`=10 ms; `consecutiveFullBudgetIntervalsForPenalty`=15 parks the handler for `penaltyDurationSeconds`=30 x count (BN:publisher/PublisherConfig.java:53-58; BN:publisher/PublisherHandler.java:226-240 and BN:publisher/LiveStreamPublisherManager.java:1394-1484, from the study). A `@todo` to pause on streamed-vs-persisted backlog is unimplemented (BN:publisher/PublisherHandler.java:259-261, from the study). CN send timeout: `opTimeoutBaseMillis`=2000 + 250 us/KB, cap 30000 ms, 3 timeouts in 60 s close the connection (CN:config/BlockNodeConnectionConfig.java:84-88).
- **Gap.** The budget counts messages, not bytes or persistence backlog (100 messages can be 100 x 2 MB or 100 x 40 B), and the publisher gets no signal. A penalty of 30 s or more exceeds the CN send timeout, so a throttle becomes timeouts, block restarts and a forced disconnect (bn-publisher-handler-6). How often an honest CN triggers the penalty is uncertain (about 1,500 messages in 150 ms). Independently, bn-publisher-handler-1 (high) reports the aggregate pause can latch permanently with >= 10 handlers; that is a bug to fix regardless of this redesign.
- **Sketch.** Add a `Throttle{retry_after_ms, reason}` response, or explicit credit (`Grant{bytes, blocks}`) tied to verified-but-unpersisted backlog. The CN treats it as flow control: keep the connection, suspend the send timeout for the stated duration, and pre-emptively promote another connection if saturation approaches the action stage. Minimum interim: cap the penalty below `opTimeoutMaxMillis`. Test with a catch-up burst of many small blocks (cn-tests-5).

#### CMP-12 Parallel multi-source backfill with ledger-based peer discovery (impact medium, effort medium, partially-confirmed)

- **Others.** Bitcoin: headers-first, then parallel block download from several peers with stall eviction (from memory). Solana repair and PeerDAS reconstruction request specific missing pieces from any peer (https://eips.ethereum.org/EIPS/eip-7594). Narwhal asks any certificate signer.
- **Hiero today.** `fetchBatchSize`=10, `delayBetweenBatches`=1000 ms, `scanInterval`=60000 ms, peers from `blockNodeSourcesPath` (BN:backfill/BackfillConfiguration.java:42-47). One historical and one live-tail thread, one node per chunk, retries on the same node (BN:backfill/BackfillPlugin.java:232-245; BN:backfill/BackfillFetcher.java:296-345, from the study).
- **Gap.** Roughly 10 blocks per round trip plus 1 s, about 20x real time at best: a BN down 24 h (43,200 blocks) needs over 70 minutes before it can be an ack source again; a week needs over 8 hours. One slow peer throttles the whole catch-up (bn-backfill-recovery-6); a bad copy at the preferred peer is re-fetched forever (bn-backfill-recovery-5). Peers cannot be discovered.
- **Sketch.** Because every block is proof-verified, fetch disjoint ranges from several peers and the bucket in parallel with a sliding window and per-source stall eviction; scale batch size and drop the fixed pause when far behind; take candidates from the on-ledger node registry as well as the file; fill the newest missing range first so the BN resumes acking live blocks while history fills behind.

#### CMP-13 In-band Hello/resume handshake, with sync state and session epoch (impact medium, effort medium, partially-confirmed)

- **Others.** Ethereum req/resp opens with `Status` (fork digest, finalized root/epoch, head) and disconnects on mismatch. CometBFT nodes blocksync and join consensus only when caught up. Aptos and Yellowstone start from a client-supplied `starting_version` / `from_slot`. Firehose uses a fork-aware cursor. Kafka producer epochs fence stale sessions.
- **Hiero today.** Resume is negotiated out of band: unary status call per BN, range filter against the buffer (CN:streaming/BlockNodeConnectionManager.java:1318-1408), then the stream opens at that block or at the latest produced block (CN:streaming/BlockNodeStreamingConnection.java:1174-1183, from the study). `PublishStreamRequest` has no hello (`block_items`, `end_stream`, `end_of_block`, `acknowledge_only`); the BN decides from the first header (BN:publisher/LiveStreamPublisherManager.java:1099-1131). A lagging BN answers `BehindPublisher`; the CN ignores repeats for `behindPublisherIgnorePeriod`=5s, tolerates `maxBehindPublishersAllowed`=3 per 30s, then closes (CN:config/BlockNodeConnectionConfig.java:60-62).
- **Gap.** The status result can be stale when the stream opens, so the first block is often answered with Skip/Behind/`DUPLICATE_BLOCK` after bytes are in flight, costing a round trip or a reconnect plus `basicNodeCoolDownSeconds`=15. Neither side confirms the same ledger or the hash of the last common block, so a BN from a previous network incarnation or a diverged CN is discovered only at proof verification (gap-cn-iss-fatal-path-1). There is no version or capability negotiation (spec-conformance-3). A BN that is backfilling keeps attracting, rejecting and cooling down CNs; CNs cannot tell "live in 20 s" from "broken".
- **Sketch.** First message on the publish stream:
  - `PublisherHello{ledger_id, node_id, session_epoch, protocol_version, earliest_buffered, latest_closed, hash_of_highest_acked, signature}`
  - `ServerHello{next_expected_block, hash_of_last_verified, sync_state: LIVE|CATCHING_UP, live_at_block, durability_level}`
  - Streaming starts only after the reply. A catching-up BN accepts only observing connections and states where it will go live, so the CN holds an observer and promotes it without a cool-down. Carry the same sync state in `serverStatus`. This is the natural place for CMP-15 authentication.

#### CMP-14 Treat a send timeout as stream failure (impact medium, effort medium, unverified)

- **Others.** Kafka clients treat a request timeout as a connection failure and retry on a new connection with the same idempotent sequence numbers (KIP-98). gRPC streaming writes are meant to block or signal readiness under flow control (https://grpc.io/docs/guides/flow-control/).
- **Hiero today (from the study and cn-streaming-connection-3).** `sendRequest` runs on an executor, waits `future.get(timeout)`, then `future.cancel(true)` (CN:streaming/BlockNodePublisherConnection.java:564-574); on timeout the block is resent from item 0 on the same stream (CN:streaming/BlockNodeStreamingConnection.java:889, 1076, 1155).
- **Gap.** Correctness depends on the interrupted write leaving framing intact and on nothing of the timed-out request arriving later. The timeout also fights HTTP/2 flow control (Helidon `flowControlBlockTimeout` default 15 s vs a 2 s base), and x-performance-1 notes it assumes about 6.4 Mbit/s on one TCP flow.
- **Sketch.** Timeout => close the stream, reconnect (same BN, no cool-down), resume by block number via CMP-13. Or move to readiness-based non-blocking writes. Add a test that stalls a write mid-request against a real BN (cn-tests-6).

### Performance

#### CMP-17 Completion-based multi-publisher ingest at the BN (impact medium, effort medium, partially-confirmed)

- **Others.** BIP152 high-bandwidth mode lets up to three peers push the same block so the first complete copy wins. FIBRE (from memory) and Turbine let a receiver complete a block from partial data from several senders.
- **Hiero today.** A CAS on `nextUnstreamedBlockNumber` gives ACCEPT to the first header for block N; everyone else gets SKIP (BN:publisher/LiveStreamPublisherManager.java:1099-1129, 1220-1228). A silent winner is detected only when another publisher completes a block more than `MaxFutureBlocksBeforeStalled`=3 later (BN:publisher/PublisherConfig.java:51; BN:publisher/LiveStreamPublisherManager.java:838-866, from the study), then the whole block is queued for resend. The CN rewinds on `ResendBlock` only if the block is still buffered (CN:streaming/BlockNodeStreamingConnection.java:383-431).
- **Gap.** The BN commits to one sender before seeing any body. A publisher with a fast first packet and a slow or lossy path delays that block by at least 4 block periods (about 8 s) plus a full retransmission, and delays acks to every CN on that BN. Slots are released only by later blocks completing, never by time (x-security-4, high; gap-x-quiescence-idle-windows-1 for the quiet-network case).
- **Sketch.** Accept the same block from two publishers concurrently and keep whichever completes and verifies first (bounded extra memory: one block). Replace the block-count stall rule with a time-based one tied to `blockPeriod`. With CMP-20, resume a partially received block from another publisher by item index.

#### CMP-18 Latency-aware BN selection (impact medium, effort small, confirmed)

- **Others.** Kafka KIP-392 fetches from the closest replica (https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica); Envoy least-request and outlier-aware balancing.
- **Hiero today.** Static priority group, then `Collections.shuffle` (CN:streaming/BlockNodeConnectionManager.java:300-347, 445-452). Probe latency is collected and sorted (1322-1342) but does not decide the streaming target.
- **Gap.** A CN may stream across an ocean while a nearer healthy BN sits in the same group; random selection can also leave a BN with zero or all publishers.
- **Sketch.** Within a priority group, power-of-two-choices on recent ack latency (not only the one-shot probe RTT), with hysteresis to avoid the flapping described in cn-connection-manager-3/-4.

#### CMP-22 Self-verifying archive bundles for the bucket (impact low, effort medium, unverified)

- **Others.** Ethereum era/era1 files: fixed-size groups with an accumulator root (https://eips.ethereum.org/EIPS/eip-4444, https://github.com/ethereum/portal-network-specs). Firehose merges 100-block bundles. Sui publishes `epochs.json` beside checkpoint blobs.
- **Hiero today.** The bucket poller reads per-block objects under a prefix and feeds them through normal verification (BN:download/CloudStorageDownloadConfig.java:18-25, 39-42). No cross-block accumulator or manifest for the CN upload bucket was found in either repo (not exhaustively searched).
- **Gap.** A BN repairing a long gap must list and fetch per-block objects (10 in parallel) and cannot check completeness of a range before downloading. Matters for disaster-recovery time and third-party consumers, not for live operation.
- **Sketch.** Fixed block-count bundles plus a manifest carrying the chain of block root hashes and the ledger-id/TSS verification data per range; backfill prefers bundles for ranges older than the live window.

### Efficiency

#### CMP-19 Role-based publishing to avoid duplicate block bytes (impact low-medium, effort medium, partially-confirmed)

- **Others.** gossipsub pushes full messages only to an eager mesh and sends IHAVE to the rest. BIP152 limits unsolicited push to 3 chosen peers; the rest announce. Solana's Bigtable uploader diffs before upload.
- **Hiero today.** Every CN whose active connection points at a BN streams every block's items; losers learn by `SkipBlock` (or `SKIP_AND_ACK` within `duplicateBlockSkipWindow`=5; BN:publisher/PublisherConfig.java:59) after the header, and the CN honours it only if still on that block (CN:streaming/BlockNodeStreamingConnection.java:383-401). `AcknowledgeOnly` exists but is used only by observers.
- **Gap.** With m CNs on one BN, m-1 send a header plus whatever fits in one WAN round trip per block; for small blocks that is the whole block, so the dedup saves little on the wire while the BN still pays parse and budget. cn-streaming-connection-8 adds that pipelined catch-up ignores `SkipBlock`. Not a correctness issue; magnitude not measured.
- **Sketch.** The BN assigns each connection a role: 2-3 eager publishers (by measured completion latency) push bodies; standby publishers send only the header (or number + hash) and wait a short grant window; the BN promotes a standby immediately on stall and rotates roles. This reuses existing messages and is what makes CMP-3's second stream cheap. Measure the duplicate-byte ratio in existing soak tests first; only worthwhile where several CNs share a BN.

#### CMP-20 In-block sequence / item offset (impact medium, effort medium, unverified)

- **Others.** Kafka's idempotent producer attaches `(producerId, epoch, sequence)` to every batch so the broker rejects gaps, duplicates and reordering immediately (KIP-98). Raft entries carry an index.
- **Hiero today.** `BlockItemSet` has no sequence or offset; dedup is at block granularity; any retry restarts the block at item 0 (CN:streaming/BlockNodeStreamingConnection.java:1155-1167, from the study).
- **Gap.** A lost, duplicated or reordered batch inside a block is detected only when proof verification fails at the end, with no identifiable cause (gap-x-concurrency-2-7 and bn-publisher-handler-11 are concrete instances). A mid-block failure on a block near the 20 MiB cap resends everything over WAN.
- **Sketch.** Optional `first_item_index` on `BlockItemSet` and `item_count` on `BlockEnd`; the BN rejects gaps immediately and `ResendBlock` gains an optional `from_item_index`. Optional fields keep wire compatibility.

#### CMP-21 Compress once (impact low, effort medium, partially-confirmed)

- **Others.** Kafka compresses per batch on the producer and the broker stores the batch as received.
- **Hiero today.** `grpcCompressionType`=ZSTD (CN:config/BlockNodeConnectionConfig.java:89) applied per gRPC message (CN:streaming/BlockNodeClientFactory.java:117-124); the BN decompresses, then recompresses for the block file (BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileRecentPlugin.java:434-436, from the study). x-performance-7 notes nothing verifies zstd is actually negotiated and metrics report uncompressed sizes; bn-messaging-verify-persist-ack-12 notes each block is serialised and compressed twice on the BN already.
- **Gap.** Each 100 ms flush is its own compression context, so ratios are poor for small batches, and the BN pays decompress plus recompress per block. Not measured.
- **Sketch.** Measure first (wire bytes vs uncompressed, BN CPU). If material: a trained zstd dictionary for block items, or compress once per block on the CN and let the BN store that representation after verification.

#### CMP-23 Erasure coding across BNs: evaluated, not recommended (impact low, effort large)

Turbine, Polkadot, PeerDAS and Walrus use coding because the storer set is large and each storer should hold a fraction. Hiero has few BNs, whole-block consumers and a 20 MiB block cap; coding would add reconstruction paths, a committee notion and new failure modes for little gain. Keep full replication with k>=2 or 3. Revisit only for cold-archive cost once an availability certificate (CMP-16) exists. Likewise not recommended now: QUIC/HTTP3, and converting the live path to pure pull (CMP-4, CMP-5, CMP-7 and CMP-11 capture most of the benefit).

### Suggested order

1. Before the `BLOCKS` cutover, small and CN- or BN-local: CMP-1, CMP-7, CMP-10, CMP-9, CMP-18, and the fsync half of CMP-2.
2. Before relying on k>=2: CMP-3 (or CMP-8), with failure-domain counting.
3. Before running `BLOCKS`+`GRPC` on mainnet at all: CMP-4 and CMP-5, or an explicit decision that BN acks gate consensus liveness with the 5-minute budget understood; and CMP-6 if the bucket is the intended backstop for `FILE_AND_GRPC`.
4. Protocol revision (one proto change set): CMP-13 with CMP-15, CMP-11, CMP-20, then CMP-17 and CMP-19 on top.
5. Longer term: CMP-16, CMP-12, CMP-22.

### Stress tests the comparison implies

- BN acks far above the CN tip, or with a wrong hash: assert no watermark advance and no prune (CMP-1).
- BN `kill -9` / power-off immediately after ack on a fault-injecting filesystem; assert every acked block is readable after restart (CMP-2).
- `minAcksRequiredPerBlock`=2 where the observed BN has no other publisher: assert the CN does not stall (CMP-3).
- All BNs down for 6+ minutes in `GRPC` vs `FILE_AND_GRPC`; repeat with a correlated outage across a supermajority of CNs (CMP-4).
- BN that reads and verifies but never emits `PersistedNotification`; black-holed BN->CN direction without RST; measure time to failover (CMP-7, CMP-9).
- Restart one BN that all CNs prefer; record reconnect timestamps to show synchronisation (CMP-10).
- `tc netem` 150-300 ms RTT, 1-2% loss, 5-10 Mbit/s cap with max-size blocks; catch-up burst 140 blocks behind with small blocks (CMP-11, CMP-14, CMP-20).
- 20+ CNs on one BN with one publisher on a 300 ms / 2% loss path winning header races: ack-latency tail and resend count (CMP-17, CMP-19).
- BN outage of 1 h, 24 h, 7 d: time to rejoin as an ack source (CMP-12).

### Confidence

- Hiero statements marked confirmed were re-read for this section; those marked "from the study" were read by the comparative-study authors and not re-read here.
- External facts: CometBFT ADR-100/101, Cosmos ADR-038, Solana Geyser, Aptos self-hosted stream, Sui remote store, NEAR Lake, gRPC keepalive and Helidon client defaults were fetched during the audit. Ethereum, Turbine, Quorum Store, Avalanche, Polkadot thresholds, Firehose, Bitcoin FIBRE, Kafka backoff defaults and the Linux writeback window are from memory.
- The PBJ keepalive correction rests on the PBJ client source unpacked from the published PBJ source jar during the audit, not on a file in either repo; confirm the PBJ version the CN ships.
- No magnitude in CMP-19 or CMP-21 was measured.
