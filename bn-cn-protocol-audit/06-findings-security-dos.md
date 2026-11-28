## Security and denial of service

Scope: BN HEAD 232ca055, CN HEAD 5c0d5a8c. All findings are from static reading; nothing was executed. Severity and status are the post-verification values; where verifiers corrected the original claim, the corrected version is what is written here.

Two facts bound almost every finding in this section, so they are stated once:

- **Reachability is operator-controlled, not code-controlled.** The BN publish service has no in-process authentication, TLS or admission check. The only gate is network policy: BN:docs/block-node/operations/network-ports-and-protocols.md:243 tells operators to allow publisher port 40984 from CN source IPs only, and the LFH profile puts the publisher on that dedicated port (BN:charts/block-node-server/values-overrides/lfh-values.yaml:66). The chart ships no NetworkPolicy (same doc, :239), `loadBalancerSourceRanges` defaults to `[]` ("leave empty to allow all", BN:charts/block-node-server/values.yaml:60-64), and in the base chart `publisher.port` is null so the publisher shares public `server.port` 40840. Helm defaults are `service.type=ClusterIP`, `loadBalancer.enabled=false` (values.yaml:45-52). "Attacker" below therefore means: any host where the firewall rule is missing, any host inside the allow-list (including one faulty or compromised CN), or an on-path party on a plaintext link.
- **A CN stall needs non-default CN config.** Backpressure is on only for `streamMode=BLOCKS` and `writerMode=GRPC` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockStreamingBase.java:79-82). Defaults are `streamMode=BLOCKS`, `writerMode=FILE_AND_GRPC` (CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:42-46). At defaults the consequence of losing all acking BNs is pruning of unacked blocks from the CN buffer (CN:.../streaming/BlockBufferService.java:958-972) and BN gaps recoverable from block files / the upload bucket (BN#4029, commit 232ca055). With `writerMode=GRPC`, handle threads block in `ensureNewBlocksPermitted` on an untimed `cf.get()` (BlockBufferService.java:722-746).

### Summary

| id | title | repo | severity | status |
|---|---|---|---|---|
| x-security-1 (+ cn-transport-4, x-security-12) | Publish endpoint has no in-code authentication, authorisation, TLS or per-peer admission; control messages are unauthenticated on a plaintext-by-default link | both | high | partially-confirmed |
| x-security-2 (+ bn-publisher-manager-9) | One malformed item from one publisher ends every publisher's stream: sender-selectable verification failure types are mapped to END_ALL | BN | high | partially-confirmed |
| bn-messaging-verify-persist-ack-3 (+ x-lifecycle-upgrade-5) | RSA (wrapped-record-block) proof accepted with one valid node signature, at any block number, from any source; no previous-hash linkage check | BN | high | confirmed |
| bn-backfill-recovery-1 (+ x-lifecycle-upgrade-4, bn-messaging-verify-persist-ack-13) | TSS ledger id (trust root) adopted from unauthenticated peer BNs and from an unverified block 0 | BN | high | partially-confirmed |
| bn-server-runtime-3 (+ x-security-5) | Memory amplification on the publish port: full declared message size (up to 131,072,000 B) allocated per stream on the first payload byte; no cap on handlers | BN | medium (high if the publish port is internet-reachable) | partially-confirmed |
| bn-backfill-recovery-9 | Bucket objects decompressed and parsed with no size bound, 10 in parallel, before verification | BN | medium | partially-confirmed |
| x-security-10 | `serverStatus.nextExpectedBlock` is advanced by header-only claims and steers CN node selection | both | medium | partially-confirmed |
| x-security-13 | `EndStream(TOO_FAR_BEHIND)` from any peer triggers on-demand backfill scheduling with an unchecked `latest` | BN | low | partially-confirmed |

### x-security-1, cn-transport-4, x-security-12: no publisher identity, no admission control, unauthenticated control plane

**Severity: high. Status: partially-confirmed** (all code premises confirmed by two verifiers; reported as critical, reduced because reachability depends on operator firewalling and the default CN config does not stall).

**What the code does**

- BN admission: `StreamPublisherPlugin.open()` reads only the self-chosen `hiero-correlation-id` header (truncated to 64 chars, logging only) and builds a handler (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/StreamPublisherPlugin.java:145-168). `LiveStreamPublisherManager.addHandler` unconditionally creates a `PublisherHandler`, registers it in `handlers` and `handlerFlowState` and emits PUBLISHER_CONNECTED; there is no handler cap and no peer-address or identity lookup (BN:.../LiveStreamPublisherManager.java:227-248).
- Throttle: the plugin is deliberately `ThrottleExempt` (StreamPublisherPlugin.java:47-51); `ServiceBuilderImpl` wraps only `ThrottleSpec` services and registers exempt ones raw (BN:block-node/app/src/main/java/org/hiero/block/node/app/ServiceBuilderImpl.java:135-156). The per-remote-address GCRA throttle used by other services does not apply.
- TLS: the web server is built with protocols, socket options, backlog, `maxTcpConnections` and idle timeouts only; no TLS configuration exists (ServiceBuilderImpl.java:346-416). h2c only.
- Limits are global: `server.maxTcpConnections=1000` (BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:45), `server.http2.maxConcurrentStreams=100` (BN:.../WebServerHttp2Config.java:28), plus HTTP/2 `maxRapidResets`/`maxEmptyFrames` (BN:block-node/app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java:218-242).
- Publisher flow control exists but is keyed per handler, not per peer: `perHandlerMessageBudget=100`, `totalMessageBudgetPerInterval=1000`, 10 ms refresh, `penaltyDurationSeconds=30` (BN:.../PublisherConfig.java:53-58; enforcement LiveStreamPublisherManager.java:1395-1485). Opening more streams evades it, and the aggregate check (:1423-1440) zeroes every handler's budget once total consumption reaches 1000, so roughly 10 anonymous handlers exhausting their budgets pause honest publishers too.
- `knownPublishers` is derived from the address book (BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:576-594) but its only production consumer is the health status handler (BN:block-node/health/src/main/java/org/hiero/block/node/health/InboundStatusHandler.java:42-45). It is never used for admission.
- Documented intent: BN:docs/block-node/faq/operator-faq.md:116-151 states there is no authentication, none is planned ("trust is in the data"), and security is delegated to the network layer.
- CN side: an absent TLS block in block-nodes.json yields DISABLED for both streaming and service endpoints (CN:.../streaming/config/BlockNodeConfiguration.java:73-76; CN:.../config/BlockNodeTlsConfiguration.java:150-153). When enabled it is server-auth only: default trust store, or a pinned SHA-384 leaf fingerprint with endpoint identification off (BlockNodeTlsConfiguration.java:90-103). `BlockNodeClientFactory` picks http vs https purely from that config (CN:.../streaming/BlockNodeClientFactory.java:82-103). No key manager / client certificate / credential is presented anywhere in the streaming package, so even a TLS-terminating proxy cannot tell a CN from anyone else.
- Control plane: block content is proof-verified before persistence, but `BlockAcknowledgement`, `EndOfStream` (including the block number it carries), `SkipBlock`, `ResendBlock`, `BehindPublisher` and `serverStatus` have no integrity protection. On the CN, both the acknowledgement and the EndOfStream block number call `bufferService.acknowledgeBlock`, which prunes blocks and releases backpressure (CN:.../streaming/BlockNodeObservingConnection.java:100-116, 123-152). Slot assignment, skip/behind/resend decisions, EndOfStream to other publishers, flow-control budgets and memory allocation on the BN all happen before any proof is checked.
- Doc drift that worsens posture: BN:docs/block-node/faq/operator-faq.md:122-127 and BN:docs/block-node/operations/network-ports-and-protocols.md:17-39 tell operators TLS on the publisher port is not supported and must not be enabled because the CN PBJ client "disables TLS globally". That is stale against CN HEAD, which has per-endpoint TLS.

**Failure scenario**

This finding is the exposure precondition for x-security-2, bn-server-runtime-3, x-security-10 and x-security-13; it is not a self-contained network halt.

1. Off-allow-list or inside-allow-list peer: opens publish streams and runs the protocol-abuse primitives in the findings below with a handful of connections and negligible bandwidth.
2. On-path party on a plaintext WAN link (the documented deployment is cleartext h2c between CN data centres and independently operated BNs): forges acknowledgements or EndOfStream towards the CN so that it prunes blocks the BN never persisted, or flips bytes in one item so the BN ends all publishers (x-security-2).

**Impact**

Unauthenticated DoS surface on tier-1 BN ingest, with no in-code defence. No integrity or fork risk to persisted content from this finding alone (but see bn-messaging-verify-persist-ack-3). At CN defaults the outcome is BN gaps and unacked-block pruning, not a consensus stall; it becomes a stall of CN handle threads only if every BN a CN can use is affected and `writerMode=GRPC`. Forged acknowledgements are the one path here that causes silent loss on the CN side, and they require an on-path position on a link without TLS.

**Recommendation**

Make publisher identity a protocol requirement before the BLOCKS cutover. In increasing strength:

1. Source-address admission against `knownPublishers`, refusing unknown peers at `open()`. Treat this as a stopgap only: address-book service endpoints need not equal a CN's egress IP (NAT, proxy), and source-IP checks are meaningless behind an L7 / TLS-terminating LB without PROXY protocol.
2. In-process TLS with client certificates bound to the node's gossip/signing certificate in the roster; the CN presents it.
3. An application-level signed hello (node id plus signature over a BN nonce with the node's roster key) as the first message, so identity survives L4/L7 proxies. This or (2) is the robust fix.

Independently: one active streaming handler per node id, bounded handlers per remote address and in total, replace `ThrottleExempt` with a publisher-specific admission spec, and key the flow-control budget on identity so anonymous handlers cannot drain the aggregate. Ship a NetworkPolicy template and make `loadBalancerSourceRanges` required when the publisher port is exposed through the LB. Correct the BN TLS docs. On the CN, require TLS (with pinning) for any endpoint whose control messages it acts on, and note that leaf-fingerprint pinning needs a coordinated block-nodes.json change on every CN at rotation; prefer pinning a CA or SPKI with overlap. No tracked issue covers publisher authentication or admission (BN#1840 penalty box and BN#3571 port wedge under churn are adjacent only).

**How to test**

From a host that is not a CN, open `publishBlockStream` against a BN that 3+ simulated CNs are streaming to, run each attack script from the findings below, and assert whether honest publishers keep receiving acknowledgements within N seconds. Separately, with a plaintext link through a controllable proxy, inject a forged `BlockAcknowledgement(n)` for a block the BN has not persisted and assert the CN does not prune it.

### x-security-2, bn-publisher-manager-9: one malformed item ends every publisher's stream (END_ALL on sender-selectable failure types)

**Severity: high. Status: partially-confirmed** (mechanism confirmed end to end by two verifiers; reported as critical, reduced because blast radius is one BN per attack stream and reach to the publish port is required).

**What the code does**

- `resolveFailureAction` maps `MISSING_VERIFICATION_DATA`, `UNKNOWN_ERROR`, `UNRECOGNIZED_PROOF_TYPE`, `UNSUPPORTED_HAPI_VERSION` and `UNSUPPORTED_ITEM_TYPE` to `StreamScope.END_ALL` with `Code.ERROR` and no resend, on the documented rationale that these are "Block Node faults or capability limitations" (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:494-520 javadoc, :535-561 mapping). This is intentional and tested (LiveStreamPublisherManagerTest parameterises on `UNKNOWN_ERROR` and `UNSUPPORTED_ITEM_TYPE`), i.e. a design flaw, not a slip.
- END_ALL dispatches (:1836) to `endAllHandlersAndClearTracking` (:673-700): sets `nextUnstreamed` back to the failed block, calls `endStreamWithCode(ERROR, true, n)` on every handler, and clears `blocksToResend`, `activeResendBlocks`, `blockProofs`, `queueByBlockMap` and `endBlocksReceived`. Its own comment (:691-696) concedes nothing stops an immediate reconnect. Nothing marks the node unhealthy or stops it accepting the same block again (todo 2240/2236).
- The trigger guard is satisfiable by the sender: `handleVerification` (:478-491) acts on any failed notification with source PUBLISHER and `lastPersisted < n < nextUnstreamed`; `resolveActionForHeader` (:1220-1228) CASes `nextUnstreamed` from n to n+1 on ACCEPT, so the condition holds for the slot the sender just claimed.
- No per-item validation on ingest: `PublisherHandler` rejects only an empty item set (BN:.../PublisherHandler.java:416-426), parses only a leading BlockHeader (:530-600), and `handleAccept` enforces only a cumulative byte ceiling (:807-833). `MessagingForwarderTask` forwards non-proof batches mid-block (LiveStreamPublisherManager.java:1524-1560). `VerificationServicePlugin.validateAndProcess` checks only header presence, number and hash algorithm (BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/VerificationServicePlugin.java:356-376).
- The hasher fails on the first offending item, mid-block, with no proof needed (BN:.../block/verification/hasher/BlockHasher.java:186-197). Sender-selectable cases:
  - item with no field set: `UNKNOWN_ERROR` (BlockHasher.java:337-339);
  - `redacted_item` / `filtered_single_item`: `UNSUPPORTED_ITEM_TYPE` (:317);
  - unknown field number below 20: `UNSUPPORTED_ITEM_TYPE` (:346-350);
  - unknown field with `field % 20` in {1, 2, 16, 17, 18}: `UNSUPPORTED_ITEM_TYPE` (:360-362, :378-381);
  - record-file-proof block with no RECORD_FILE item: `MISSING_VERIFICATION_DATA` (BN:.../verifier/RecordFileSignedPayload.java:157-159; read by one verifier only);
  - any `RuntimeException` while handling live items: `UNKNOWN_ERROR` (VerificationServicePlugin.java:255-269).
- The failure type is passed through unchanged with source PUBLISHER (SessionResultHandler `processVerificationSessionFailedCompletion`, :222-241). There is no attribution to the supplying handler (todo 3436 at LiveStreamPublisherManager.java:473-476, :511) and no ban.
- CN reaction: only `TIMEOUT`, `DUPLICATE_BLOCK`, `BAD_BLOCK_PROOF` and `INVALID_REQUEST` are transient; `ERROR` closes with `END_STREAM_RECEIVED`, a BASIC cool-down (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeStreamingConnection.java:343-376). Defaults: `basicNodeCoolDownSeconds=15`, `extendedNodeCoolDownSeconds=30`, `maxEndOfStreamsAllowed=5` in `endOfStreamTimeFrame=30s`, `globalCoolDownSeconds=10` (CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:58-59, 77-79).

**Failure scenario**

1. Malicious: the attacker opens one stream and sends a BlockHeader for `nextExpectedBlock` (readable from the unauthenticated `serverStatus` API). At the tip that number is a block the network has not produced yet, so the attacker wins the ACCEPT CAS simply by sending early; no race against CNs is needed, and honest CNs then get SKIP for that block. It then sends one item set containing an empty `BlockItem`. Once earlier in-flight blocks have finished forwarding (the forwarder forwards only the lowest queued block), verification emits `UNKNOWN_ERROR` and the manager ends every CN stream with `EndOfStream(ERROR)`. Each CN applies a 15 s BASIC cool-down to that BN. The attacker has no cool-down and reclaims the slot at once; roughly 100 bytes per round keeps the BN unusable for all CNs. The 30 s EXTENDED cool-down is mostly not reached, because a 15 s cool-down per EndOfStream rarely produces 5 in 30 s; the repeating 15 s is sufficient. The existing flow-control budget and penalty are volume-based per handler and never trip for a low-volume reconnecting sender.
2. Non-malicious: a single buggy CN emitting one malformed item ejects every other CN from that BN. The originally reported "one CN on a newer HAPI ejects the others" is not realistic on mainnet (CNs upgrade together at a freeze). The realistic variant is a BN left on an older version after a network upgrade that adds an item type in the rejected ranges: it ejects all CNs on every block, which is the documented intent, but since nothing marks the node unhealthy or refuses the same block again the result is a 15-30 s reconnect/eject loop per CN rather than a clean "go elsewhere".

**Impact**

Cheap, sustained denial of a BN's ingest by any party with publish-port reach, including one faulty CN. Per attack stream the blast radius is one BN; CNs fail over to other configured BNs. Network-level only if run against every tier-1 BN the CNs use at once (then: CN buffer saturation, and at defaults BN gaps rather than a consensus stall). Cannot corrupt or fork output. Mitigating: `BlockHasher.processFutureItem` hashes unknown fields >= 20 in categories 3-15 and ignores categories 0 and 19 (:346-382), so most future item types do not trigger END_ALL.

**Recommendation**

- Never let a verification outcome on one publisher's bytes end other publishers' streams. Attribute each failure to the handler that supplied the block (`activeStreamHandlerByBlock` already has this; BN#3436) and end only that stream.
- Reserve END_ALL for failures that are provably local: persistence failure, or missing TSS/roster data determined before looking at publisher bytes. Classify "empty item" and "unknown/unsupported item" as publisher faults. When a failure really is a node capability limit, mark the plugin unhealthy and refuse new headers rather than looping.
- Add a per-identity strike counter with escalating refusal (BN#1840), which needs the identity from x-security-1.
- On the CN, treat `EndOfStream(ERROR)` proximate to a block this CN did not supply as transient.

Tracking: BN#3436 (attribution) and BN#1840 (penalty box) cover parts; BN#3996/#3995 and BN#2618 are adjacent. Reclassifying sender-selectable failure types away from END_ALL is not tracked.

**How to test**

With 4 simulated CNs streaming, a fifth publisher claims the next block and sends a single empty `BlockItem` every 3 s. Measure ack continuity for the honest CNs and count `publisher_block_endofstream_sent`. Expected today: every honest stream ended each round. Repeat with `redacted_item`, an unknown field number 7, and unknown field 21.

### bn-messaging-verify-persist-ack-3, x-lifecycle-upgrade-5: RSA (wrapped-record-block) proof accepted on a single signature, ungated, with no chain linkage

**Severity: high. Status: confirmed** (two verifiers; both note the finding is if anything understated).

**What the code does**

- Threshold: `RSAProofVerifier` skips signatures whose node id is not in the era key map (BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/verifier/RSAProofVerifier.java:146-155), skips duplicates and all-zero signatures (:156-172), rejects only when a signature from a known node is invalid (:177-190), and accepts on `validCount > 0` (:206-211). `rosterSize` (:133) is used only in log text. The javadoc (:105-109) documents "accept if at least one signature verified" with `@todo(2808)`. There is no count or stake threshold; record-stream consumers have historically required at least one third of nodes.
- No gating by source or block number: `BlockVerifier` builds a verifier purely from which proof oneof is present and accepts when all present verifiers pass (BN:.../verifier/BlockVerifier.java:63-79, 98-136). `blockSource()` is used only for failure reporting. Nothing consults TSS-active state or a cutover block.
- Open-ended era: `AddressBookHistoryLookup` treats `endBlock == -1` as covering every block >= `startBlock` (BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/AddressBookHistoryLookup.java:63-75), so the RSA key map is non-empty at the live tip indefinitely once an RSA book is loaded.
- No linkage: `BlockHasher` checks footer hashes for presence and digest size, then feeds `footer.previousBlockRootHash` in as a leaf of the root (BN:.../hasher/BlockHasher.java:414-477). No main-source code compares it with the stored root hash of N-1. The "chain continuity" wording in the RSAProofVerifier javadoc (:88) is not implemented.
- The signature does not bind the block: the signed payload is derived only from the first RECORD_FILE item's `record_file_contents` (BN:.../verifier/RecordFileSignedPayload.java:150-229); `blockNumber` is used for logging only; the computed block root hash is never passed to `RSAProofVerifier` (BlockVerifier.java:112-120). Header, footer and every other item in an RSA-proved block are unauthenticated, and nothing checks that the record file's own block number matches the header.
- Ack consequence: `BlockAcknowledgement` carries only a block number (BN:protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto:279-287) and the CN streaming package contains no root-hash comparison, so a CN cannot tell which copy was acknowledged.

**Preconditions**

- The BN must have an RSA address book loaded. `roster-bootstrap-rsa` is in the default chart plugin list (BN:charts/block-node-server/values.yaml:115 and the lfh/rfh/all profiles) but `mirrorNodeBaseUrl` and `blockNodeSourcesPath` default to blank; lfh-values.yaml:17 points it at the mainnet mirror node. With no book the verifier fails closed with `MISSING_VERIFICATION_DATA` (RSAProofVerifier.java:116-122). Any BN set up for the WRB phase will have the book loaded, and nothing closes the last era at the TSS cutover.
- The attacker needs an RSA private key for a node id in the era address book (a Byzantine or key-compromised consensus node). Reaching the publish port alone is not enough for forgery by signature.
- Unverified refinement from one verifier: because the record file is bound to neither block number, header nor footer, a genuine historical record file with its genuine signatures would appear to verify as a WRB for any block number whose era key map still contains one of the signers, and the non-record-file items of a genuine WRB can be altered without invalidating the proof. That would remove the key requirement. Whether such a block can win block N at the tip was not confirmed.

**Failure scenario**

One compromised or buggy consensus node streams block N at the live tip as a wrapped record block carrying a fabricated record file and a `SignedRecordFileProof` with exactly one signature from its own key. The BN verifies and persists it and acknowledges N; honest CNs offering the real N get SkipBlock/ack and prune their copy. The BN's history now contains a forged N that it serves to subscribers and to peer BNs via backfill. Block N+1 from honest nodes still verifies because there is no linkage check, so the BN does not notice. The downstream half (ack broadcast, CN pruning, backfill serving) was not re-traced by the verifiers. Because proof-kind selection ignores block number and source, this stays open on the live path after the TSS cutover.

**Impact**

A single Byzantine roster member defeats the BFT assumption for block node content: forged history persisted, acknowledged and propagated. Not critical only because it needs a real roster key (mainnet nodes are permissioned). A consumer that itself checks `previousBlockRootHash` across blocks could detect the forgery once a later TSS-proved block commits to the honest predecessor; the BN does not.

**Recommendation**

- Enforce a threshold of distinct valid signatures. The verifier is handed only a node-id-to-key map, so a count-based >= 1/3 of the era roster is the fix available today; a stake-weighted threshold needs weights plumbed from the era roster.
- Gate proof kind by era: RSA only below the TSS cutover block, and reject RSA proofs on the live PUBLISHER path once TSS is active. Close the last RSA era explicitly at cutover.
- Add a chain-continuity check: `footer.previousBlockRootHash` of N must equal the stored root hash of N-1 (persist the last root hash durably).
- Bind the RSA-signed payload to the block: check the record file's block number against the header and either cover the full block content or reject items that the signature does not cover.

Not tracked beyond `@todo(2808)`, which concerns skipping unknown-roster signatures.

**How to test**

Adversarial simulator tests: (a) publish a live block with a one-signature `SignedRecordFileProof` from a key in the bootstrap address book and assert `BAD_BLOCK_PROOF`; (b) publish a TSS-valid block N+1 whose `footer.previousBlockRootHash` does not match stored N and assert rejection; (c) replay a genuine historical record file and signatures under a different header block number and assert rejection; (d) mutate footer/extra items of a genuine WRB and assert rejection.

### bn-backfill-recovery-1, x-lifecycle-upgrade-4, bn-messaging-verify-persist-ack-13: TSS ledger id adopted from unauthenticated peers and from unverified block 0

**Severity: high (for a BN with TSS peers configured). Status: partially-confirmed** (mechanism confirmed by two verifiers; peer polling is opt-in and the vector is latent until TSS proofs are produced).

**What the code does**

- Peer poll: `RosterBootstrapTssPlugin` schedules `queryPeerTssData` at fixed rate and calls `applicationStateFacility.updateTssData` for every `TssData` returned (BN:block-node/roster-bootstrap-tss/src/main/java/org/hiero/block/node/roster/bootstrap/tss/RosterBootstrapTssPlugin.java:165-175). `TssDataFetcher` takes `serverStatusDetail().tssData()` from each configured peer with no validation (BN:.../TssDataFetcher.java:101-131). Defaults: `queryPeerInterval=60000` ms, `enableTLS=false`, `blockNodeSourcesPath=""` (BN:.../RosterBootstrapTssConfig.java:20-24). Backfill's `enableTLS` also defaults to false (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillConfiguration.java:55).
- Acceptance rule: `shouldInstall` is only `ledgerId.length() > 0 && (current == null || candidate.validFromBlock() > current.validFromBlock())` (BN:block-node/facility-app-state/src/main/java/org/hiero/block/node/app/state/ApplicationStateFacilityPlugin.java:279-300). No signature, chain to the previous ledger id, quorum of peers, or configured pin. `VerificationDataProvider.updateTssData` applies the same rule (BN:block-node/block-verification/src/main/java/org/hiero/block/node/block/verification/VerificationDataProvider.java:136-163).
- Persistence and fan-out: `syncTssData` (:326-331) writes `tss-bootstrap-roster.json` and sends `TssDataNotification`; `loadTssData` (:691-702) reinstalls it on restart. `ServerStatusServicePlugin` serves the value to this node's own peers through `serverStatusDetail` / `getTssData`, so it propagates.
- Use: `TSSVerifier` passes `currentTssData().ledgerId()` to the native library for every TSS proof and maps a mismatch to `BAD_BLOCK_PROOF` (BN:.../verifier/TSSVerifier.java:70-108). `validFromBlock` is never compared with the block being verified and has no upper bound, so a new ledger id applies to all blocks immediately.
- Block 0 trust-on-first-use: while hashing SIGNED_TRANSACTION items of block 0 on a node with no TSS data, `BlockHasher` extracts a `LedgerIdPublication` and installs it with `safeUpdateTssData(tssData, true)` (persisted) before the proof is checked; the proof is then verified against that same value (BN:.../hasher/BlockHasher.java:266-277).

**Preconditions**

- Peer polling is off by default: with no sources file the plugin logs "No BN Peers defined" and never starts the poller (RosterBootstrapTssPlugin.java:74-80, 149-154). The plugin is in every chart plugin profile (values.yaml:115) but no shipped helm values set the TSS sources path. It is, however, the likely bootstrap route on mainnet, where the ledger id is not in block 0.
- The attacker is one operator-chosen peer (malicious, compromised, or merely stale), or on-path of the plaintext channel.
- Latent today: BN:docs/block-node/operations/resetting-and-upgrading-the-block-node.md:263 states no public network produces TSS-signed blocks yet. It goes live when TSS proofs do.
- The block 0 path needs a node with no TSS data and a block 0 containing a `LedgerIdPublication`: fresh, test and Solo networks. Mainnet block 0 is a wrapped record block; mainnet reachability was not established. It installs `validFromBlock=0`, so any later peer datum with a higher value overrides it.

**Failure scenario**

A configured peer answers `serverStatusDetail` with `TssData{ledgerId=X, validFromBlock=Long.MAX_VALUE}`. Within 60 s the victim installs and persists it. Every genuine TSS block now fails with `BAD_BLOCK_PROOF`: live CN streams are ended, backfill and bucket recovery fail. Every BN that polls the victim adopts the value at its next poll. Because only a strictly greater `validFromBlock` wins, no honest value can ever displace it and a restart does not help; recovery is deleting or repairing `tss-bootstrap-roster.json` on all affected nodes together (the reset doc at :304 itself notes "a peer that still holds the old TSS data hands it straight back"). Acceptance of blocks signed under the attacker's key follows from the code but was not confirmed against the native library, and whether such blocks could be spliced into an existing chain was not traced.

**Impact**

Persistent, wormable verification DoS across BNs that peer for TSS data, with manual coordinated recovery; plausibly forged-proof acceptance. Reaches CNs only if a large share of their BNs are affected. Not critical: off by default and requires a configured-peer or on-path position.

**Recommendation**

- Pin the trust root: ledger id (or genesis address book / roster hash) in operator configuration or shipped with the release.
- Treat peer-supplied TSS data as a hint that must be proven: accept an update only with a proof chained from the currently trusted ledger id; at minimum require agreement of a configurable quorum of independent peers and never overwrite a persisted value without it.
- Bound `validFromBlock` (reject values beyond the node's known tip plus a margin) and honour it during verification (select the ledger id by block number).
- Do not install the block 0 ledger id until block 0's proof has been verified against an independently trusted value.
- Default `enableTLS=true` for BN-to-BN clients (TSS bootstrap, RSA bootstrap, backfill).

Not tracked.

**How to test**

Two-BN test: BN-B is a stub status server returning `TssData` with a random ledger id and `validFromBlock = Long.MAX_VALUE - 1`. Assert BN-A keeps verifying genuine blocks from a simulator publisher. Expected today: `BAD_BLOCK_PROOF` within one `queryPeerInterval`, persisting across restart. Add a third BN polling BN-A to demonstrate propagation, and a genesis test that publishes a block 0 with an attacker `LedgerIdPublication` to a node with no TSS data.

### bn-server-runtime-3, x-security-5: memory amplification on the publish port

**Severity: medium for a correctly firewalled mainnet LFH deployment; high where the publish port is internet-reachable (including the base chart default, where the publisher shares port 40840). Status: partially-confirmed** (reported high; the two verifiers split high/medium; core issue confirmed against PBJ 0.16.4, two sub-claims corrected).

**What the code does**

- `server.maxMessageSizeBytes` defaults to 131,072,000 (BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:40) and is passed into one `PbjConfig` shared by every listener and service (BN:block-node/app/src/main/java/org/hiero/block/node/app/ServiceBuilderImpl.java:338-341). There is no per-port or per-service limit. The CN's block size limit is 20 MB (`blockStream.maxBlockSizeBytes=20971520`), so the ceiling is about 6x any legitimate block and far above any single publish message.
- BN pins PBJ 0.16.4 (BN:settings.gradle.kts:6). The original finding read 0.14.0; verifiers read the v0.16.4 sources. In 0.16.4 `PbjProtocolHandler.data()` delegates to `GrpcDeframer`, which deliberately does not allocate on the length prefix alone (GrpcDeframer.java:180-196) but does `entityBytes = new byte[entityLength]` on the first payload byte (:200-204) and holds it until the message completes or the stream closes. No per-connection or global pending-bytes budget exists; the only deadline is the client-supplied grpc-timeout. HTTP/2 flow control does not help because allocation follows declared length, not received bytes.
- **Corrected:** the trigger is 6 bytes per stream (5-byte prefix plus one payload byte), not 5.
- **Refuted for 0.16.4:** unbounded gzip inflation. `GrpcCompression.decompress(..., maxMessageSizeBytes)` throws RESOURCE_EXHAUSTED past the bound (GrpcDeframer.java:120-128). A compressed message can still cost roughly 2 x 125 MB transiently.
- No cap on publishers: `ThrottleExempt` (BN:.../StreamPublisherPlugin.java:47-51), `addHandler` uncapped (BN:.../LiveStreamPublisherManager.java:227-247), `maxConcurrentStreams=100` x `maxTcpConnections=1000` (WebServerHttp2Config.java:28; ServerConfig.java:45).
- Heap: base chart `-Xms10G -Xmx10G -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath="/tmp/dump.hprof"` (BN:charts/block-node-server/values.yaml:208); LFH `-Xmx192G` with no heap-dump flag (BN:charts/block-node-server/values-overrides/lfh-values.yaml:13); RFH `-Xmx96G` (rfh-values.yaml:4). No `ExitOnOutOfMemoryError`. Container entrypoint is `app || sleep 30d` (BN:block-node/app/docker/Dockerfile:95).
- Reported by x-security-5 and not re-checked by the verifiers: `PublisherHandler` caps cumulative bytes per block at the same limit and queues item sets on heap (BN:.../PublisherHandler.java:185, 808-833); since only the lowest block is drained, K claimed slots could pin up to K x 125 MB, and the flow-control budget counts messages, not bytes. Treat as unverified.

**Failure scenario**

Base chart: one connection, about 80 `publishBlockStream` streams, each sending a prefix declaring ~125 MB plus one byte: ~10 GiB of `byte[]` requested for a few hundred bytes sent. LFH: about 1,540 stalled streams over ~16 connections and under 10 KB of traffic, still far inside the 100 x 1000 limit. The outcome is less clean than "dies": `data()` catches `Exception`, not `Error`, and there is no exit-on-OOM, so expect OutOfMemoryError on arbitrary threads (persistence, verification, honest publisher handlers) and, on the base chart only, a multi-GiB heap dump to container `/tmp` with a long stop-the-world pause. The BN is left degraded or wedged. Buffers are released when the attacking connection dies; the attacker reconnects.

**Impact**

Repeatable DoS of one BN at a time by any peer that can open publish streams; CNs fail over. The same allocate-on-first-byte behaviour exists on the public subscriber/status listeners because the limit is global; those services are throttled, and how far the throttle bounds it was not verified.

**Recommendation**

- Give the publisher listener its own message-size limit sized to what a CN actually sends (CN item-batch soft limit plus margin), and keep a larger limit only where needed (backfill).
- Cap handlers per remote address / per identity and in total; add a global pending-declared-bytes budget.
- Upstream to PBJ: grow the message buffer incrementally as bytes arrive, or in bounded chunks.
- Bound per-block queued bytes to the CN block limit rather than the transport limit, and make flow control byte-aware.
- Add `-XX:+ExitOnOutOfMemoryError` (or crash-on-OOM) so the pod restarts cleanly; move the heap dump path to a volume or disable it on the base chart.
- Network allow-listing by default (see x-security-1).

Not tracked (BN#1840 and BN#3571 adjacent only).

**How to test**

Adversarial client: N streams each sending a length prefix of `maxMessageSizeBytes` plus one payload byte, then stalling; watch heap, GC pause, pod restarts and ack latency for honest publishers. Variant: a small gzip message that expands to just under the limit, on many streams. Variant for the unverified sub-claim: claim K slots and send ~125 MB of items on each without proofs.

### bn-backfill-recovery-9: bucket objects decompressed and parsed without a size bound

**Severity: medium. Status: partially-confirmed** (one combined verifier; premises confirmed, failure outcome and exposure corrected).

**What the code does**

- `Download.call` opens the S3 object stream, wraps it in a bare `ZstdInputStream`, calls `readAllBytes()`, and parses with `ParseHelper.standardParse(BlockUnparsed.PROTOBUF, bytes, Integer.MAX_VALUE)` (BN:block-node/cloud-storage-download/src/main/java/org/hiero/block/node/cloud/storage/download/BucketPoller.java:396-405). No content-length check, no bounded stream, no in-flight-bytes bound. `requestTimeoutMs` (default 10000) covers response headers only.
- Every not-yet-stored block of the window is submitted to a virtual-thread executor before any is awaited or verified (BucketPoller.java:264-269); concurrency is bounded only by `downloadWindow`, default 10 (BN:.../CloudStorageDownloadConfig.java:41). Header/number checks (:406-414) and verification (:328-353) run after full decompression and parse.
- Folder selection: an exact-key listing of block `last + aheadThresholdBlocks` (default 10) in up to two randomly sampled roster-node folders (BucketPoller.java:207-227); the whole range is then read from that one folder (:238-246).
- Backfill, by contrast, enforces `maxProtobufMessageSizeBytes` default 131,072,000 (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillConfiguration.java:54).
- Plugin added at HEAD (232ca055, #4102); opt-in: it idles unless listed in `plugins.names` with all five bucket settings (BN:.../CloudStorageDownloadPlugin.java:102-123).

**Failure scenario**

One consensus node's upload credentials are compromised, or its uploader malfunctions, and its folder receives highly compressible multi-gigabyte objects. **Corrected exposure:** the probe is only a key listing of `last+10`, so objects pre-placed at future block numbers make a healthy BN at tip start a pull from that folder, not only lagging BNs. With N roster nodes the bad folder is sampled with probability roughly 1/N to 2/N per 10 s poll, so every plugin-enabled BN reaches it within minutes. **Corrected outcome:** the OutOfMemoryError inside the download task is captured by the Future, logged at WARNING as a failed download (:302-319), and the pull is retried at the next poll; the JVM does not exit. The harm is ten concurrent `readAllBytes` calls (each up to ~2 GiB of chunks plus a final copy) exhausting the shared 10 G default heap, so unrelated publisher, verification and persistence threads take the OOM, plus a 10 GB heap dump pause on the first OOM. Sustained instability, not a deterministic crash loop; not verified by execution.

**Impact**

One faulty or compromised CN uploader can destabilise many independently operated BNs. No data corruption: verification gates persistence. Precondition is privileged (write access to a roster node's folder in the CN upload bucket).

**Recommendation**

Reject objects whose stored size exceeds a configured maximum before opening them; decompress through a bounded stream that aborts at a configured maximum block size (reuse the backfill/publisher limit) and parse with the same limit; bound total bytes in flight per window. Prefer a folder only after its first block has verified, and fall back per block rather than per pull. BN#4080 / PR #4152 and the `TODO(#4080)` comments at BucketPoller.java:125, 293, 342 cover folder fallback and retry; the size bound itself is not tracked and is absent from docs/design/persistence/cloud-storage-download.md.

**How to test**

Integration test with an S3 stub serving a 1 MiB zstd object that inflates to 4 GiB at the probe key; assert the pull ends with a bounded-size error and heap stays flat. Repeat with the object at `last+10` on a BN that is at tip.

### x-security-10: `serverStatus.nextExpectedBlock` is driven by header-only claims and steers CN selection

**Severity: medium. Status: partially-confirmed** (one combined verifier; core premise confirmed, the ack-blackout claim corrected).

**What the code does**

- Every successful CAS on `nextUnstreamedBlockNumber` is published to application state (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java:1153-1170) and returned by `serverStatus` as `nextExpectedBlock` (BN:block-node/server-status/src/main/java/org/hiero/block/node/server/status/ServerStatusServicePlugin.java:103-117, 334-347).
- A header whose number equals `nextUnstreamed` gets ACCEPT and advances the value by one with no content or proof (LiveStreamPublisherManager.java:1220-1228). A new header arriving mid-block calls `blockIsEnding(old)` and `resetState()` (BN:.../PublisherHandler.java:559-566, 950-955), so one connection can send bare headers N, N+1, N+2, ... and walk the frontier forward one per message without bound. A header above the frontier gets SEND_BEHIND, so it is a walk, not a jump. Nothing lowers the value except `endAllHandlersAndClearTracking` and startup init.
- CN selection: a BN is "in range" only if `wantedBlock <= latestProducedBlock`; otherwise it is merely a lowest-ahead candidate (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeConnectionManager.java:406-436). The first priority group with any in-range candidate wins; ahead candidates are used only if no group has one (:300-348). `isBlockNodeWithinRange` rejects only `wantedBlock < earliestAvailable`; there is no cross-check against other BNs or the CN's own acked watermark. Service-endpoint TLS is optional (`blockNodeStatusTimeout=1s`).

**Failure scenario**

An attacker walks 1000 sequential bare headers on the priority-1 BNs. Their `serverStatus` reports tip+1000. CNs that (re)select (periodic reset, any error, or after an END_ALL from x-security-2) skip those BNs as "ahead" and attach to lower-priority BNs; if all are inflated they pick the lowest "ahead" one.

**Corrected impact**

Selection bias and transient degradation, not an ack blackout. Each abandoned slot goes to `blocksToResend` via `blockIsEnding` (LiveStreamPublisherManager.java:354-370) and is ACCEPTed from the first honest publisher offering it (:1097-1108). Only the block the attacker currently holds is blocked, until stall detection (`MaxFutureBlocksBeforeStalled` default 3, range 3-50; :848-855) ends that handler with TIMEOUT. Established CN streams are not steered. The skew clears when the real chain reaches the inflated frontier unless the attacker keeps re-inflating. TLS does not help: the BN itself reports the inflated value.

**Recommendation**

Report selection progress from verified/persisted state (`lastPersisted + 1`) and expose the speculative in-flight frontier as a separate field. Bound header-only claims per handler and globally (no new ACCEPT while the same handler has an unfinished block; cap frontier distance beyond `lastPersisted`). On the CN, sanity-check `wantedBlock` against values from other BNs and its own acked watermark. BN#4056 / BN#3994 (single next-expected-block value) are related; the unbounded unauthenticated frontier is not tracked.

**How to test**

Inflate `nextUnstreamed` with header-only claims on the priority-1 BN, trigger CN reconnects, and record which BNs are selected and how long CNs take to resume acked streaming. Assert that `serverStatus` does not move without persisted blocks.

### x-security-13: `EndStream(TOO_FAR_BEHIND)` from any peer triggers backfill scheduling with an unchecked `latest`

**Severity: low. Status: partially-confirmed** (one combined verifier; trigger path confirmed, the "enormous range" impact refuted).

**What the code does**

- `isEndStreamRequestValid` checks only `earliest >= 0 && latest >= earliest` for non-ERROR codes (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:703-720). With `TOO_FAR_BEHIND` and `latest` above the BN's latest block, `handleEndStreamBehind` calls `notifyTooFarBehind(latest)` (:747-750, :936-942), which emits `NewestBlockKnownToNetworkNotification` (BN:.../LiveStreamPublisherManager.java:381-387). No plausibility check, rate limit or identity check.
- `BackfillPlugin` builds a LIVE_TAIL gap `[max(lastPersisted+1, startBlock), min(endBlock, latest)]`; `backfill.endBlock` defaults to -1 (uncapped) (BN:block-node/backfill/src/main/java/org/hiero/block/node/backfill/BackfillPlugin.java:686-706). The handler is registered only when `backfill.blockNodeSourcesPath` (default "") points at a parseable file (:186-203).
- Bounding the original report did not trace: `scheduleGap` deduplicates LIVE_TAIL gaps against `liveTailHighWaterMark` (:537-590), so after the first forged gap further triggers are dropped while it is queued or running; the live-tail queue is bounded (`liveTailQueueCapacity` default 10). `BackfillRunner` does not iterate the claimed range: it queries peer availability, fetches `fetchBatchSize` (default 10) chunks only for ranges a peer advertises, and exits EXHAUSTED when no peer covers the next block (BN:.../BackfillRunner.java:98-155, 199-243). On an incomplete gap the mark is pulled back to the last successful block (BackfillPlugin.java:725-733), so the next forged trigger is accepted again.

**Impact (corrected)**

A forged `latest` cannot cause fetching of an enormous range. It causes one extra peer availability/status round per accepted trigger, serialized on the live-tail worker and repeatable once per attacker reconnect; an early catch-up to the peers' real tip, which the default `backfill.greedy=true` scan would do within `scanInterval` (60000 ms) anyway; and, in non-greedy mode, an operator-unintended fetch up to the peers' tip (still capped by `endBlock` if set). The same message from an honest CN is the designed purpose of the hint. Side observation: on an empty node with `startBlock=0`, a gap `[0, Long.MAX_VALUE]` overflows `BlockRangeSet.size` (`end - start + 1`, BN:block-node/spi-plugins/src/main/java/org/hiero/block/node/spi/historicalblocks/BlockRangeSet.java:205-207) to a negative value and is rejected at BackfillPlugin.java:538. Not traced: cost on the messaging ring under a notification flood, and interaction of fetched BACKFILL blocks with live publishing (BN#3946 / BN#3945).

**Recommendation**

Hygiene: accept the hint only from identified publishers once x-security-1 is addressed, clamp `latest` to a bounded distance from what peers report, and coalesce/rate-limit on-demand triggers. Guard the `BlockRangeSet.size` overflow.

**How to test**

Send 100 `EndStream(TOO_FAR_BEHIND, latest=2^62)` messages per second on fresh streams and observe backfill scheduler queue length, outbound status requests to peers and live-ingest latency.

### Low-severity unverified items

None supplied as standalone findings. Sub-claims inside the findings above that remain unverified, for follow-up:

- x-security-5: K claimed slots pinning K x ~125 MB of queued item sets on heap (PublisherHandler.java:185, 808-833), and message-count-only flow control letting large messages through unthrottled.
- bn-messaging-verify-persist-ack-3: replay of genuine historical record files and signatures under a different block number without any compromised key; and the downstream ack/prune/backfill-serving half of the forged-block scenario.
- bn-backfill-recovery-1: acceptance by the native TSS library of blocks signed under an attacker-supplied ledger id; mainnet reachability of the block 0 path.
- bn-server-runtime-3: extent to which the per-address throttle bounds the same allocate-on-first-byte behaviour on the subscriber/status listeners.
- x-security-2: the `MISSING_VERIFICATION_DATA` path through RecordFileSignedPayload.java:157-159 was read by one verifier only.
