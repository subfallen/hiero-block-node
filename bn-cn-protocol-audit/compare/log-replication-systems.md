# CN -> BN publish protocol vs. distributed log replication and WAN streaming practice

Scope: comparative research for the BN<->CN block-stream audit. BN HEAD 232ca055, CN HEAD 5c0d5a8c.
Citations: `CN:` paths are relative to `hedera-node/` in hiero-consensus-node unless they start with `hapi/`;
`BN:` paths are relative to the hiero-block-node repo root. `streaming/` abbreviates
`hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/`; `publisher/` abbreviates
`block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/`.

Everything in section 1 was read from production code. Statements about other systems come from their
primary docs/KIPs/papers (URLs in section 4) plus my own knowledge; where I did not re-verify a default
during this pass it is marked "(from memory)".

---

## 1. What Hiero does today (verified in code)

| Axis | Behaviour | Where |
|---|---|---|
| Topology | One CN holds exactly ONE active streaming connection (pushes block items) plus N "observing" connections that send only `AcknowledgeOnly` and receive acks from other BNs. A BN accepts many CN publishers and takes each block from whichever publisher's header wins a CAS on `nextUnstreamedBlockNumber`; the others get `SkipBlock`. | CN:streaming/BlockNodeConnectionManager.java:82-87; BN:publisher/LiveStreamPublisherManager.java:1099-1129, 1220-1227 |
| Direction | Push. The CN decides what to send; the BN steers with `SkipBlock`, `ResendBlock`, `BehindPublisher`, `EndOfStream`. Before connecting, the CN pulls `serverStatus` to learn the BN's next expected block and filters candidates by its buffer range. | BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto; CN:streaming/BlockNodeConnectionManager.java:379-438 |
| Unit of replication / resume | Whole block. No item offset: any retry restarts the block at item 0 (`resetForBlockStart`). | CN:streaming/BlockNodeStreamingConnection.java:889, 1076, 1155 |
| Ack semantics | Cumulative block-number ack, sent to ALL handlers when the BN publisher manager sees a successful `PersistedNotification`. The ack carries `block_root_hash`. | BN:publisher/LiveStreamPublisherManager.java:586-634 |
| Durability behind an ack | The recent-files plugin writes straight to the final path with `Files.newOutputStream` + flush/close and then notifies. No `fsync`/`FileChannel.force`, no temp-file + atomic rename anywhere in `blocks-file-recent`, `blocks-file-historic`, `base`, `app` (grep for `force(`, `sync()`, `DSYNC` returns nothing). | BN:block-node/blocks-file-recent/src/main/java/org/hiero/block/node/blocks/files/recent/BlockFileRecentPlugin.java:395-437 |
| Ack validation at the CN | The CN uses only `blockNumber`. `block_root_hash` is never read in the streaming package (no reference to `blockRootHash`). An ack above what the CN has streamed/produced makes it jump forward; an `EndOfStream.block_number` is also treated as an ack. | CN:streaming/BlockNodeStreamingConnection.java:204-208, 278-323, 341 |
| Quorum | `blockStream.buffer.minAcksRequiredPerBlock` default **1**; when >1 the watermark is the k-th highest per-BN watermark, with disconnected BN acks still counted for `disconnectedBlockNodeAckExpirationSeconds` = **60**. | CN:hedera-config/.../BlockBufferConfig.java:62-63; CN:streaming/BlockBufferService.java:531-611 |
| Sender buffer | In-memory map, `maxBlocks`=150, `maxBytes`=15g, `ackedBlocksToRetain`=10, worker tick 1s, optional disk persistence. | CN:hedera-config/.../BlockBufferConfig.java:52-60 |
| End-to-end backpressure | Only when `streamMode==BLOCKS && writerMode==GRPC`; then `HandleWorkflow` blocks on a future until saturation falls to `recoveryThreshold`=85%. With the default `writerMode=FILE_AND_GRPC`, unacked blocks are silently pruned when the buffer is full. | CN:streaming/BlockStreamingBase.java:79-82; CN:streaming/BlockBufferService.java:722-748, 958; CN:hedera-app/.../workflows/handle/HandleWorkflow.java:319; CN:hedera-config/.../BlockStreamConfig.java:45 |
| Batching | Items accumulated until soft limit 2 MB (hard limit default 125 MB), end of block, or `maxRequestDelay`=100 ms; worker sleep 10 ms. | CN:streaming/config/BlockNodeConfiguration.java:17; CN:hedera-config/.../BlockNodeConnectionConfig.java:68-69,74; CN:streaming/BlockNodeStreamingConnection.java:760, 842 |
| Send timeout | `2000 ms + 250 us/KB`, capped at 30 s, enforced with `future.get(timeout)` then `future.cancel(true)` on the thread executing `call.sendRequest`; on timeout the same block is resent from item 0 on the SAME HTTP/2 stream; 3 timeouts in 60 s close the connection. | CN:streaming/BlockNodePublisherConnection.java:232-243, 564-574, 708-775 |
| Liveness / failure detection | (a) worker-loop heartbeat older than 500 ms: log only; (b) ack latency > 30 s on 5 consecutive acks: close, but evaluated only when an ack arrives; (c) unacked buffer saturation >= 50% and not shrinking: switch BN. No "no ack for T" timer on the streaming connection. HTTP/2 ping and gRPC heartbeat are not set by the client unless the operator puts them in block-nodes.json (Helidon defaults: `ping=false`, `heartbeatPeriod=PT0S`). | CN:streaming/BlockNodeConnectionManager.java:864-885, 788-833; CN:streaming/BlockNodeStats.java:218-255; CN:streaming/config/BlockNodeHelidonHttpConfiguration.java (toHttp2ClientProtocolConfig), BlockNodeHelidonGrpcConfiguration.java:60-70 |
| Reconnect policy | Fixed cool-downs: global 10 s, per-node BASIC 15 s, EXTENDED 30 s. No exponential growth, no jitter. Jitter exists only for the 24 h periodic stream reset (30 min). Random choice within a priority group. | CN:hedera-config/.../BlockNodeConnectionConfig.java:63-64, 77-79; CN:streaming/BlockNode.java:608-650; CN:streaming/BlockNodeConnectionManager.java:445-455 |
| Receiver flow control | BN: message-COUNT token bucket, 100 `onNext` per handler per 10 ms, 1000 aggregate per 10 ms; exhausting it parks the PBJ delivery thread (HTTP/2 window then fills). 15 consecutive exhausted intervals => handler parked `30 s x penaltyCount`. No byte-based credit, no signal to the publisher. A `@todo` to pause on streamed-vs-persisted backlog is not implemented. | BN:publisher/PublisherConfig.java:53-58; BN:publisher/PublisherHandler.java:228-263; BN:publisher/LiveStreamPublisherManager.java:1394-1484 |
| Transport | PBJ gRPC over Helidon HTTP/2, one TCP connection per stream, zstd by default (`grpcCompressionType=ZSTD`). BN server: `initialWindowSize`=8 MiB, `maxFrameSize`=8 MiB, `maxMessageSizeBytes`=125 MB, `tcpNoDelay`=true, idle reaper 120 min. | CN:streaming/BlockNodeClientFactory.java (buildPbjConfig); CN:hedera-config/.../BlockNodeConnectionConfig.java:89; BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/WebServerHttp2Config.java:27,30; BN:.../ServerConfig.java |
| Publisher identity / fencing | None in the protocol. A handler is identified by a server-assigned id and an optional `hiero-correlation-id` metadata header. No node id, no session epoch, no signature on requests. | CN:streaming/BlockNodeClientFactory.java (CORRELATION_ID_HEADER); proto above |

---

## 2. Comparison tables per design axis

### 2.1 Durability and acknowledgement contract

| System | What an ack means | Hiero today | Gap |
|---|---|---|---|
| Kafka `acks=all` + `min.insync.replicas` | Record is in the log of every in-sync replica; producer fails fast with `NotEnoughReplicas` if ISR < min. Kafka deliberately does not fsync per message and relies on replication for durability. | Ack = one BN wrote the block to page cache. Default quorum 1. | A single-BN ack with no fsync is weaker than either Kafka mode: neither replicated nor synced. |
| BookKeeper (Pulsar) | Entry acked to client only after `ackQuorum` bookies journaled it (journal is group-committed and fsynced by default). | Same as above. | BN has neither a journal nor group fsync. |
| Raft | Entry committed only when stored on a majority; followers must persist before replying to AppendEntries. | n/a | Persist-before-reply is not honoured in the strict sense. |
| PostgreSQL | `synchronous_commit` = `remote_write` / `on` (remote flush) / `remote_apply`; `synchronous_standby_names = ANY k (...)` gives quorum commit. The durability level is an explicit, named knob. | One implicit level. | No named durability level; operators cannot tell what an ack promises. |

### 2.2 Log matching / integrity on resume

| System | Mechanism | Hiero today | Gap |
|---|---|---|---|
| Raft | AppendEntries carries `prevLogIndex/prevLogTerm`; follower rejects on mismatch; leader backs off `nextIndex`. | BN verifies the block proof (separate plugin), acks with root hash. CN ignores the hash. Resume point comes from `serverStatus` + `BehindPublisher`/`ResendBlock`. | The sender never checks that the receiver's log matches its own. The data to do it is already on the wire. |
| Kafka KIP-101 | Followers truncate by leader epoch, not high watermark, to avoid divergence. | n/a (blocks are consensus-final) | Divergence can only arise from bugs/corruption, which is exactly what a hash check would catch cheaply. |

### 2.3 Idempotence, retries and fencing

| System | Mechanism | Hiero today | Gap |
|---|---|---|---|
| Kafka idempotent producer (KIP-98) | `(producerId, epoch, sequence)` per partition; broker de-dups and rejects out-of-order; a new epoch fences zombies. | Block number is a natural idempotency key; BN dedups at block granularity (`SKIP`, `SKIP_AND_ACK` within `duplicateBlockSkipWindow`=5, else `END_DUPLICATE`). Mid-block retries rely on "new header cancels the partial block". | No batch/item sequence, so the BN cannot detect a lost, duplicated or reordered `BlockItemSet` inside a block until proof verification fails at the end. No per-publisher identity or epoch. |
| BookKeeper fencing | Recovery fences the ledger so the old writer cannot add entries. | Many writers by design; first header wins. | Acceptable given deterministic content, but there is no way to attribute or exclude a misbehaving publisher by identity. |

### 2.4 Push vs pull, catch-up, and resume granularity

| System | Mechanism | Hiero today | Gap |
|---|---|---|---|
| Kafka follower fetch | Pull: follower sends its offset, leader returns bytes; follower self-paces; one code path for live and catch-up. | Push with receiver hints; catch-up beyond the 150-block buffer is a different subsystem (BN backfill from peers / CN bucket). | Two paths with a hand-off gap; the CN must hold state per receiver. |
| Raft | `nextIndex/matchIndex` per follower, `InstallSnapshot` when the log was compacted. | `serverStatus` pre-probe ~ `nextIndex` discovery; `TOO_FAR_BEHIND` ~ "go install a snapshot elsewhere". | Reasonable analogue. Resume is whole-block only. |
| NATS JetStream | Pull consumers with explicit batch/`max_bytes` requests; `AckWait` redelivery; `max_ack_pending` bounds in-flight. | No in-flight bound other than buffer saturation. | No explicit ack-wait timer. |
| PostgreSQL replication slots | Primary retains WAL until each slot's `confirmed_flush_lsn`; `max_slot_wal_keep_size` bounds it. | Buffer retains until k acks, bounded by 150 blocks/15 GB; overflow drops (FILE_AND_GRPC) or stalls consensus handling (GRPC). | Retention is short (about 5 minutes at 2 s blocks) and its overflow behaviour is binary. |

### 2.5 Flow control and overload

| System | Mechanism | Hiero today | Gap |
|---|---|---|---|
| HTTP/2 / gRPC | Byte-based windows; gRPC-core and grpc-java (Netty) auto-tune via BDP estimation; writes block or report "not ready". | Server advertises a static 8 MiB window; no BDP in Helidon (not verified in Helidon source; I found no such feature in its config). CN wraps a blocking write in a timeout and cancels the thread. | Static window is either too small for a high-BDP path or too generous for a slow BN. Timeout-plus-interrupt on a blocking stream write is not how gRPC expects flow control to be consumed. |
| Kafka quotas | Broker computes `throttle_time_ms`, returns it in the response and mutes the channel; the client knows it is being throttled. | BN parks the delivery thread silently; penalty is 30 s x n. | Publisher cannot distinguish "BN throttling me" from "BN dead"; a 30 s park exceeds the CN's 2-30 s send timeout, so a penalty converts into 3 timeouts and a forced disconnect. |
| Reactive-streams / RSocket / Flink | Credit-based: receiver grants N (or bytes) explicitly. | Message-count budget not tied to bytes or to persistence backlog. | 100 messages can be 100 x 2 MB or 100 x 40 B. |
| Envoy / SRE practice | Circuit breakers, outlier ejection with exponentially growing ejection time, load shedding with explicit `RESOURCE_EXHAUSTED` + retry-after. | Fixed cool-downs; EndOfStream rate limit (5 in 30 s => EXTENDED 30 s). | No growth of ejection time for a repeatedly failing BN; no retry-after hint. |

### 2.6 Failure detection

| System | Mechanism | Hiero today | Gap |
|---|---|---|---|
| gRPC keepalive | HTTP/2 PING every `KEEPALIVE_TIME`, close if no ack in `KEEPALIVE_TIMEOUT` (default 20 s); off by default on clients, recommended for long-lived streams. | Off unless configured per BN in block-nodes.json. | Half-open TCP (NAT/firewall drop, BN host power loss) is detected only via send timeouts once windows fill, or via buffer saturation. |
| Raft | Heartbeat AppendEntries; election timeout. | No application heartbeat on an idle stream (a quiescent network still produces blocks, so the stream is rarely idle; `quiescedHeartbeatInterval` exists on the CN side). | Low severity on its own. |
| Kafka | `replica.lag.time.max.ms` (30 s): a follower that has not caught up in that time leaves the ISR. | Ack-latency check runs only when an ack arrives; a BN that accepts bytes but never acks is noticed at 50% saturation = 75 blocks, about 150 s at the 2 s block period, then 20 s grace between actions. | Missing a direct "oldest unacked block age > T" trigger. |

### 2.7 Reconnect and retry

| System | Mechanism | Hiero today | Gap |
|---|---|---|---|
| gRPC connection backoff | Initial 1 s, x1.6, max 120 s, +/-20% jitter. | Fixed 10 s global / 15 s / 30 s per node. | Thundering herd: after a BN restart or a regional blip, every CN's cool-down expires on the same schedule and all re-probe together. |
| Kafka client | `reconnect.backoff.ms` 50 ms doubling to `reconnect.backoff.max.ms` 1 s with 20% jitter (from memory); `retry.backoff.max.ms` added by KIP-580. | As above. | Same. |
| gRPC hedging | Send the same request to several backends after a delay. | Not used; but observers + multi-publisher dedup give a similar effect across CNs. | Fine. A CN could dual-stream cheaply because BN dedups by block. |

### 2.8 Transport, head-of-line blocking and compression

| System | Mechanism | Hiero today | Gap |
|---|---|---|---|
| HTTP/2 over TCP | A lost segment stalls every stream on the connection. | One stream per connection, so no cross-stream HoL; acks share the connection with data, so an ack can be delayed behind a retransmit of the reverse direction only at TCP level (independent directions), i.e. negligible. | QUIC/HTTP3 would add little here: a block stream is a single ordered stream, which is what TCP already provides. Connection migration and 0-RTT resume are the only real wins. Not worth the cost now. |
| Kafka compression | Batch-level, producer-side; broker stores the compressed batch untouched (zero recompression); zstd since KIP-110. | zstd per gRPC message on the CN; BN decompresses, then recompresses when writing the block file (`config.compression().wrapStream`). Each 100 ms flush is a separate compression context. | Small messages compress poorly without a shared dictionary/context; CPU is spent twice on the BN. |
| Kafka `linger.ms`/`batch.size` | Trade latency for batch size. | `maxRequestDelay` 100 ms, soft limit 2 MB. | Comparable; fine. |

### 2.9 Geo / WAN replication topology

| System | Mechanism | Hiero today | Gap |
|---|---|---|---|
| Kafka MirrorMaker 2 / Cluster Linking | Consume-then-produce (pull) at the destination region; offsets preserved by Cluster Linking; rack-aware follower fetching (KIP-392) to read from the nearest replica. | Each CN picks a BN by static priority group, random within group. No latency or locality awareness; BN-to-BN propagation is via backfill/subscribe. | Selection ignores measured RTT/ack latency; correlated selection can leave a BN with zero or all publishers. |
| Pulsar geo-replication | Asynchronous per-namespace replicators with their own cursors (durable resume positions). | Buffer persistence gives a restart cursor of sorts. | OK. |

---

## 3. Ranked opportunities for Hiero

1. **Define and enforce what a BlockAcknowledgement promises (durability contract).**
   Today the CN releases a block after one BN's page-cache write (BN BlockFileRecentPlugin:434-437, no fsync; CN `minAcksRequiredPerBlock`=1). A BN host crash within the OS writeback window (default up to about 30 s on Linux) after acking loses blocks the CN has already pruned from its buffer (only 10 acked blocks retained). In BLOCKS mode with `writerMode=GRPC` that is the only copy outside CN state. Do what Kafka/BookKeeper/PostgreSQL do: either sync (group fsync of file + directory before the PersistedNotification) or replicate (default `minAcksRequiredPerBlock` >= 2 across independently operated BNs), and name the level in the protocol docs. Also write to a temp name and atomically rename so a torn file is never visible as a stored block.

2. **Verify `block_root_hash` in the ack at the CN (log-matching check).**
   The hash is already sent (BN LiveStreamPublisherManager:624-631) and ignored (CN BlockNodeStreamingConnection:204-323). Compare it with the CN's own block hash for the same number; on mismatch, do not count the ack, raise a metric/alarm and drop the BN. This is the Raft `prevLogTerm` check at zero wire cost, and it closes the case where a CN counts as durable a block the BN received from another publisher (acks above the CN's own streaming position are accepted and trigger a jump-ahead, lines 302-322). Note the BN sends an EMPTY hash when a gap clamps the ack (LiveStreamPublisherManager:624-626), so the CN must treat empty as "unverifiable", not "match".

3. **Add a direct ack-age failure detector and turn the stall log into an action.**
   Add "oldest fully-sent-but-unacked block older than T (for example 10-15 s)" as a close/switch trigger, independent of buffer percentage. Today a BN that keeps reading but stops acking costs about 150 s before the first reaction (50% of 150 blocks at 2 s), because the latency check only runs when an ack arrives (BlockNodeStats:218-255) and the stall check only logs (BlockNodeConnectionManager:864-885). Kafka's `replica.lag.time.max.ms` and JetStream's `AckWait` are the direct analogues.

4. **Turn on transport keepalive by default.**
   Set a default gRPC heartbeat / HTTP/2 ping (for example 20-30 s period, 10-20 s timeout) in the CN client config instead of leaving Helidon's `heartbeatPeriod=PT0S`, `ping=false`, and have the BN send server pings too. Half-open connections through NAT/firewalls are the commonest WAN failure and are otherwise found only through send timeouts.

5. **Exponential backoff with jitter for node cool-downs and status probes.**
   Replace fixed 10/15/30 s with full-jitter exponential backoff per BN (base about 1 s, cap 60-120 s, reset after a healthy period), as in the gRPC connection-backoff spec and Envoy outlier ejection. Fixed timers synchronise a few dozen CNs onto the same reconnect instants after a BN restart, and a permanently broken BN is re-probed every 15 s forever.

6. **Make BN throttling explicit and byte/backlog-based (credit or retry-after).**
   The count-based budget parks the delivery thread silently; a penalty (30 s x n, LiveStreamPublisherManager:1461) is longer than the CN's send timeout, so the CN sees three timeouts and tears down the connection (BlockNodePublisherConnection:708-775), which is the opposite of the intended throttle. Options: (a) a `Throttle{retry_after_ms}` response like Kafka's `throttle_time_ms`; (b) explicit credit in bytes/blocks tied to the BN's verified-but-unpersisted backlog (the existing `@todo` in PublisherHandler:259-261); (c) at minimum cap the penalty below the CN's `opTimeoutMaxMillis` and document the coupling.

7. **Stop using thread-interrupting timeouts on a blocking stream write; resume on a fresh stream.**
   `future.cancel(true)` on a thread inside `call.sendRequest` (BlockNodePublisherConnection:564-574) followed by re-sending the block from item 0 on the same HTTP/2 stream (BlockNodeStreamingConnection:1076) assumes the interrupted write left framing intact and that nothing of the timed-out request reaches the BN afterwards. Whether PBJ/Helidon guarantee that is not something I verified; if a partial gRPC frame was written the stream is corrupt, and if the full request was delivered late the BN sees header, items, header again (handled) or items after BlockEnd. Kafka's rule is simpler: a request timeout closes the connection, and the retry goes on a new one with the same sequence numbers. Recommend: timeout => close stream, reconnect, resume by block number.

8. **Add an in-block sequence (batch index or item offset) to `BlockItemSet`.**
   This gives the BN Kafka-style gap/duplicate detection inside a block (fail fast with a precise ResendBlock instead of waiting for proof verification), and enables item-level resume for large blocks (max block size default 20 MiB, CN BlockStreamConfig:56): a mid-block failure over WAN currently resends everything.

9. **Bounded disk spill instead of binary drop-or-stall when the buffer fills.**
   At 150 blocks (about 5 minutes) the CN either prunes unacked blocks (FILE_AND_GRPC) or blocks `HandleWorkflow` (GRPC), i.e. BN unavailability becomes consensus-node unavailability for that node, and if BN outages are correlated, for the network. PostgreSQL slots (`max_slot_wal_keep_size`) and Kafka retention show the pattern: retain on disk up to a large, explicit bound (hours), stream from disk for catch-up, and only then choose between stall and drop by policy. The on-disk block files already exist in FILE_AND_GRPC mode; reading them back for `ResendBlock`/`BehindPublisher` below the in-memory window would remove most `TOO_FAR_BEHIND` outcomes.

10. **Latency- and load-aware BN selection, with deliberate fan-out.**
    Selection is random within a static priority group. Use measured ack latency/RTT (already collected) as a tie-breaker (power-of-two-choices), and consider letting each CN stream to two BNs in different failure domains since the BN already dedups by block. This is the equivalent of Kafka's rack-aware replica selection (KIP-392) and gRPC hedging, and it makes `minAcksRequiredPerBlock=2` cheap to satisfy from live streams rather than relying on BN-to-BN propagation observed through AcknowledgeOnly connections.

11. **Publisher identity and session epoch in the stream handshake.**
    Add an authenticated node id and a monotonically increasing session epoch (first message or metadata, bound to the TLS identity). It lets the BN attribute bad blocks, apply per-node quotas correctly across reconnects (penalty counts are keyed by handler id today and reset on reconnect), and reject a stale duplicate session from the same CN, as Kafka producer epochs do.

12. **Compression: keep block bytes compressed end to end, or use a streaming context.**
    Per-message zstd on 100 ms batches gives poor ratios for small messages and the BN decompresses then recompresses for storage. Either compress per block once on the CN and let the BN store that representation (Kafka's zero-recompression model), or use a trained zstd dictionary. Lower priority: correctness and availability items above matter more.

Not recommended now: moving to QUIC/HTTP3 (single ordered stream per connection gains little); converting to a pure pull protocol (large redesign; items 3, 6 and 9 capture most of the benefit).

### Stress tests suggested by this comparison

- BN `kill -9` / host power-off immediately after ack, with fault-injected filesystem (dm-flakey or LazyFS) to drop unsynced pages; check that every acked block is readable after restart (Jepsen-style for item 1).
- Black-hole the BN->CN direction only (iptables DROP) and the full path without RST; measure time to failover (items 3, 4).
- BN that reads and verifies but never emits PersistedNotification (stuck storage plugin); measure time to switch and whether backpressure engages (item 3).
- Restart one BN that all CNs prefer; record reconnect timestamps across CNs to show synchronisation (item 5).
- tc netem with 150-300 ms RTT, 1-2% loss, and 5-10 Mbit/s cap while producing max-size blocks; watch send timeouts, block restarts and penalty triggering (items 6, 7, 8).
- Catch-up burst: BN 140 blocks behind with small blocks, to see whether the 100-msg/10 ms budget and 15-interval penalty trigger against an honest CN (item 6).
- All BNs down for 6+ minutes in `writerMode=GRPC` vs `FILE_AND_GRPC`; observe consensus handling stall vs silent stream loss (item 9).

---

## 4. Sources

- Kafka design, replication, ISR and durability: https://kafka.apache.org/documentation/#design
- Kafka producer/broker configs: https://kafka.apache.org/documentation/#producerconfigs , https://kafka.apache.org/documentation/#brokerconfigs
- KIP-98 idempotent/transactional producer: https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging
- KIP-101 leader-epoch truncation: https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation
- KIP-392 fetch from closest replica: https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica
- KIP-580 exponential retry backoff: https://cwiki.apache.org/confluence/display/KAFKA/KIP-580%3A+Exponential+Backoff+for+Kafka+Clients
- Kafka quotas (throttle time): https://kafka.apache.org/documentation/#design_quotas
- BookKeeper protocol (ensemble / write quorum / ack quorum, fencing, recovery): https://bookkeeper.apache.org/docs/development/protocol
- Pulsar geo-replication: https://pulsar.apache.org/docs/concepts-replication/
- Raft paper (AppendEntries consistency check, nextIndex/matchIndex, snapshots): https://raft.github.io/raft.pdf
- NATS JetStream consumers (AckWait, MaxAckPending, pull): https://docs.nats.io/nats-concepts/jetstream/consumers
- PostgreSQL replication settings and slots: https://www.postgresql.org/docs/current/runtime-config-replication.html , https://www.postgresql.org/docs/current/warm-standby.html
- gRPC keepalive (fetched this pass: client keepalive disabled by default, timeout 20 s): https://grpc.io/docs/guides/keepalive/
- gRPC flow control (fetched this pass): https://grpc.io/docs/guides/flow-control/
- gRPC connection backoff: https://github.com/grpc/grpc/blob/master/doc/connection-backoff.md
- gRPC retry and hedging design (A6): https://github.com/grpc/proposal/blob/master/A6-client-retries.md
- HTTP/2 flow control: https://www.rfc-editor.org/rfc/rfc9113#name-flow-control ; QUIC: https://www.rfc-editor.org/rfc/rfc9000
- Helidon gRPC client protocol config (fetched this pass: `heartbeatPeriod` PT0S, `pollWaitTime` PT10S): https://github.com/helidon-io/helidon/blob/main/webclient/grpc/src/main/java/io/helidon/webclient/grpc/GrpcClientProtocolConfigBlueprint.java
- Helidon HTTP/2 client protocol config (fetched this pass: `ping` false, `initialWindowSize` 65535, `flowControlBlockTimeout` PT15S): https://github.com/helidon-io/helidon/blob/main/webclient/http2/src/main/java/io/helidon/webclient/http2/Http2ClientProtocolConfigBlueprint.java
- Envoy outlier detection: https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/outlier
- AWS Builders' Library, timeouts, retries and backoff with jitter: https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/

## 5. Confidence notes

- High: everything in section 1 (read directly), except "no BDP in Helidon", which is an absence I did not prove.
- Medium: item 7. The hazard depends on PBJ/Helidon behaviour when a writer thread is interrupted mid-`sendRequest`; I did not read PBJ's client source.
- Medium: item 6's penalty scenario needs about 1,500 messages in 150 ms from one publisher; plausible on a fast link during catch-up with many small requests, unlikely over a constrained WAN. The mismatch between a 30 s park and the CN's timeout is certain; how often it triggers is not.
- Kafka client backoff defaults and the Linux writeback window are quoted from memory.
- I did not check whether the cloud-storage or historic plugins can emit the first successful PersistedNotification before the recent-files plugin; the publisher manager acks on any successful notification above the last acked number (LiveStreamPublisherManager:589-634) regardless of which plugin sent it.
