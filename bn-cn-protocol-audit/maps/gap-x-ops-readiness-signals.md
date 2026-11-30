# Cutover operability map: can each confirmed stall/loss mode be detected from what ships?

Scope: the shipped operational surface of both repos (metrics, dashboards, alert definitions, health endpoints,
log lines at the production log level), mapped against the liveness/safety modes already confirmed by the audit.
BN = hiero-block-node @ 232ca055, CN = hiero-consensus-node @ 5c0d5a8c. Static reading only.

## 1. What actually ships

### 1.1 Block node

| Surface | What exists | Where |
|---|---|---|
| Metrics endpoint | OpenMetrics HTTP server, port 16007 `/metrics`, all names prefixed `blocknode_`, counters get `_total` | BN:charts/block-node-server/values.yaml:306-312, BN:docs/block-node/troubleshooting.md (1.2) |
| Scrape | `ServiceMonitor` (15 s interval) rendered only when `kubepromstack.enabled` (default `false`) | BN:charts/block-node-server/templates/servicemonitor.yaml:6-24, values.yaml:367-368 |
| Dashboards | 17 Grafana JSON files (overview, full-history, performance, one per plugin), published as ConfigMaps only when `kubepromstack.enabled` | BN:charts/block-node-server/templates/grafana-dashboard-configmap.yaml:9-22, dashboards/README.md |
| Alert rules | **None.** No `PrometheusRule`, no Grafana alert object, no alertmanager config in the chart. The string "alert" in the dashboards is only the default "Annotations & Alerts" annotation | grep over BN:charts; BN:charts/block-node-server/dashboards/block-node/*.json:13 |
| Alert guidance | A doc table of suggested rules; "High level alerts are intentionally left out during the beta 1 phase" | BN:docs/block-node/metrics.md:394-463 |
| Health | `/healthz/livez` and `/healthz/readyz` on port 40983, both return 200 iff `healthFacility.isRunning()` (state == RUNNING, set once after plugin start, cleared only on shutdown) | BN:block-node/health/.../HealthServicePlugin.java:112-149, BN:block-node/app/.../BlockNodeApp.java:313,340, BN:block-node/spi-plugins/.../HealthFacility.java:32-33 |
| Probes | liveness: period 10 s, timeout 2 s, failureThreshold 3; readiness: initialDelay 5 s, timeout 2 s; no startupProbe | BN:charts/block-node-server/values.yaml:294-304, templates/statefulset.yaml:256-270 |
| statusz | `/statusz/inbound`, `/statusz/outbound`: JSON of *configured* endpoint lists held by the app-state facility (known publishers from file + address book, partners, backfill sources). Not live connections. `inbound` returns an empty object when `knownPublishers` is empty, even if partners/backfill sources exist | BN:block-node/health/.../InboundStatusHandler.java:40-51, OutboundStatusHandler.java:42-50, BN:block-node/facility-app-state/.../ApplicationStateFacilityPlugin.java:574-595,680-682 |
| Logs | JUL, production level `INFO` for root, `org.hiero.block`, `io.helidon` | BN:charts/block-node-server/values.yaml:314-322, templates/configmap-logging.yaml |
| Heartbeat log | One INFO line every `serverStatus.heartbeatPeriodSeconds` = **300 s**: `Status heartbeat: oldestBlock=… newestBlock=… nextExpected=… managerNextExpected=… publisherNextExpected=…` | BN:block-node/server-status/.../ServerStatusConfig.java:26, ServerStatusServicePlugin.java:353-369 |
| Central monitoring (LFH runbook) | "Hashgraph adds the Block Node `/healthz` health endpoint to the central health monitor and standard dashboards"; telemetry via Grafana Alloy remote-write | BN:docs/block-node/operations/production-guide/network-validation-go-live.md:64-69, configure-alloy-telemetry.md |

Publisher-plane metrics (all unlabelled, one series per BN; BN:block-node/stream-publisher/.../StreamPublisherPlugin.java:59-116,
registrations in PublisherHandler.java:1281-1347 and LiveStreamPublisherManager.java:1668-1711):

| Metric | Type | Updated where | Notes for stall detection |
|---|---|---|---|
| `publisher_open_connections` | gauge | add/remove handler (Manager:244,274) | counts handlers, including parked/penalised/dead-socket ones |
| `publisher_active_handlers` / `publisher_passive_handlers` | observable gauge | Handler:188,467-469 | passive = last request was AcknowledgeOnly (CN observers) |
| `publisher_block_items_received` | counter | Handler:828 | sum over all publishers |
| `publisher_blocks_closed_complete` | counter | Manager:375 | header+proof received by any handler |
| `publisher_block_items_messaged`, `publisher_block_batches_messaged` | counter | forwarder (Manager:1305,1562,1596) | flat when the forwarder is parked behind a wedged block |
| `publisher_highest_block_number_inbound` | gauge | Manager:1192-1200 | max(header claim, nextUnstreamed-1): advances on header claims alone |
| `publisher_lowest_block_number_inbound` | gauge | Manager:1212 | set once in the restart edge case |
| `publisher_latest_block_number_acknowledged` | gauge | Manager:633, **after** the `parallelStream().forEach(sendAcknowledgement)` returns | 0 until the first ack after a restart; frozen while an ack write is blocked |
| `publisher_blocks_ack_sent` | counter | Handler:321 | one per handler per ack |
| `publisher_blocks_skips_sent`, `_resend_sent`, `publisher_block_node_behind_sent` | counter | Handler:1098,1158,1194 | no block number, no publisher |
| `publisher_block_endofstream_sent` | counter | Handler:770 | **no code label** (`@todo(1415) add label`) |
| `publisher_block_endstream_received` | counter | Handler:930 | no code label |
| `publisher_stream_errors`, `publisher_block_send_response_failed`, `publisher_stream_sets_dropped`, `publisher_disconnected_oversize` | counter | Handler:909,796-802,581,823 | |
| `publisher_stall_timeouts_sent` | counter | Manager:887 | silent ACCEPT winner ended |
| `publisher_flow_control_individual_pauses` | counter | Handler:238 | per pause |
| `publisher_flow_control_aggregate_pauses` | counter | Manager:1434 | +1 per refresh interval (default `flowControlRefreshIntervalNanos` = 10 ms, PublisherConfig.java:55) while the aggregate budget is exceeded: a latched state shows as a sustained ~100/s |
| `publisher_flow_control_penalties_applied` | counter | Manager:1465 | INFO log names handler id and correlation id |
| `publisher_receive_latency_ns` | **counter of summed ns** | Handler:670 | not a latency value; must be divided by blocks_closed_complete |

Other BN planes used below: `messaging_block_persisted_notifications` (counter; incremented for every PersistedNotification,
`succeeded` true **or false**, BN:block-node/facility-messaging/.../BlockMessagingFacilityImpl.java:571-582),
`messaging_block_verification_notifications` (same, success or failure, :552-565), `messaging_*_queue_percent_used`,
`messaging_handler_failures`, `verification_blocks_{received,verified,failed,error}`, `verification_proof_total{proof_type,result}`,
`verification_sessions_{evicted,superseded}`, `files_recent_blocks_written`, `files_recent_persistence_time_latency_ns` (summed ns),
`app_state_status` (0/1/2), `app_historical_{oldest,newest}_block` (min/max of the available range set), `backfill_*`.
There is **no persistence-failure counter**: the only trace of a failed write is a WARNING
(`Failed to persist block N due to …`, BN:block-node/blocks-file-recent/.../BlockFileRecentPlugin.java:402-405, also :362-369, :451, :464).

What BN logs at INFO or above in the publish path (everything else is DEBUG/TRACE and therefore off in production):

| Line | Level | Location |
|---|---|---|
| `Handler {id} is ending mid-block {n}` | INFO | LiveStreamPublisherManager.java:356 |
| `[corr] Handler {id} penalized (count n): paused for Ns` | INFO | Manager:1466 |
| `Verification of block N failed with X, ending the supplying stream with C` / `…ending all publisher streams` | WARNING | Manager:1798-1814 |
| `Block N has a collected proof but unforwarded batches…` | WARNING | Manager:1036-1040 |
| `Pruned stale resend entries beyond …` | WARNING | Manager:1079 |
| `Queue forwarder task failed, restarting it.` / `Flow control refresh task is not running…` | WARNING | Manager:1310,1361,1387 |
| `[corr] Error processing request` | INFO | PublisherHandler.java:254 |
| invalid EndStream / EndOfBlock while not streaming / wrong block number | INFO | Handler:634,653,662 |

Not logged at INFO+: handler added/removed (DEBUG, Manager:246,276), `Handler {id} ending with code {C}` (DEBUG, Handler:370),
every SKIP/RESEND/BEHIND/DUPLICATE sent (DEBUG, Handler:837-893), acknowledgements (TRACE, Handler:324-327), aggregate
flow-control pause (DEBUG, Manager:1435), stall timeout (DEBUG, Manager:881), and `endAllHandlersAndClearTracking`
(no log at all, Manager:672-700). The handler holds no peer address; the only identity of a publisher is the
client-supplied `hiero-correlation-id` header (StreamPublisherPlugin.java:155-163), which appears almost only in DEBUG lines.

### 1.2 Consensus node

| Surface | What exists | Where |
|---|---|---|
| Metrics | Platform metrics, category `blockStream`, exposed on the platform Prometheus endpoint (enabled by default, port 9999) with `node` label | CN:hedera-node/hedera-app/.../metrics/BlockStreamMetrics.java:29-35, CN:platform-sdk/consensus-metrics/.../PrometheusConfig.java:21-23 |
| Dashboards | `block-stream.json` (pre-0.80 metric names) and `block-stream-v80.json` (current names, 132 panels), Grafana v2 schema, variables `NodeId`, `environment`, `datasource` | CN:hedera-node/infrastructure/grafana/dashboards/production/hedera-node/ |
| Alert rules | **None** in the repo (no PrometheusRule, no Grafana alert objects) | grep over CN repo |
| Alert guidance | Doc table of suggested rules | CN:hedera-node/docs/design/app/blocks/BlockNodeStreamingMetrics.md:201-259 |
| Enhanced observability | `BlockStreamingObs`: one INFO report every 60 s, per-block lifecycle stats; off by default (`blockStream.enhancedObservabilityEnabled=false`) | CN:.../streaming/obs/BlockStreamingObs.java, CN:hedera-node/hedera-config/.../BlockStreamConfig.java:97-98 |
| Health | nothing block-stream specific | |

Buffer metrics (updated by the buffer worker each `blockStream.buffer.workerInterval` = 1 s, BlockBufferConfig.java:54;
CN:.../streaming/BlockBufferService.java:994-1041 unless noted):

| Metric | Meaning / caveat |
|---|---|
| `blockStream_buffer_latestBlockOpened` | set on open (:372) |
| `blockStream_buffer_latestBlockAcked` | the min-acks watermark (:639, :658); not clamped to produced blocks |
| `blockStream_buffer_numBlocksPendingAck`, `_numBlocks`, `_totalBytes`, `_oldestBlock`, `_newestBlock` | after each prune pass |
| `blockStream_buffer_saturation`, `_unackedBlocksSaturation`, `_unackedBytesSaturation`, `_inProgressBlocksSaturation` | percent of `maxBlocks`=150 / `maxBytes`=15g / `maxInProgressBlocks`=5 (BlockBufferConfig.java:52-61) |
| `blockStream_buffer_backPressureState` | 0 disabled, 1 action-stage (>= 50 %), 2 recovering, 3 active (:1195-1290, :1352) |
| `blockStream_buffer_numBlocksPruned` | one counter for acked and unacked prunes (:994); the unacked case is logged at TRACE (:969-974), incomplete at WARN (:965) |
| `blockStream_buffer_numBlocksMissing` | `getBlockState` returned null for a block <= lastProduced (:445-447): the worker hit a hole |
| `blockStream_buffer_minAcksRequired` | config echo |

Connection metrics: per connection type (`streamingConn*`, `observingConn*`, `serviceConn*`): `_opened`, `_closed`, `_onError`,
`_onComplete`, `_createFailure`, `_operationTimeout`, `_connClose_<reason>` for all 15 `CloseReason`s (BlockStreamMetrics.java:422-461,
CloseReason.java), `*ConnRecv_endStream_<code>`, `*ConnRecv_{acknowledgement,skipBlock,resendBlock,nodeBehindPublisher}`,
`*ConnSend_{failure,endStream_<code>,requestLatency,requestBytes}`. Singletons: `conn_activeStreamingConnectionCount`,
`conn_activeObservingConnectionCount`, `conn_activeConnIp` (all three written only from the monitor loop,
BlockNodeConnectionManager.java:549-560, every `connectionMonitorCheckIntervalMillis` = 200 ms), `conn_highLatencyEvents`,
`conn_endOfStreamLimitExceeded`, five `conn_*Latency` running averages (updated only when an acknowledgement arrives),
`connSend_streamingBlockNumber`, `connSend_latestBlockEndOfBlock`, `connRecv_latestBlock{EndOfStream,SkipBlock,ResendBlock,BehindPublisher}`,
`recordHashes_{lowestBlock,highestBlock,hasGaps}`. No metric carries a block-node label.

CN log lines that matter (log4j, WARN/ERROR/INFO are on): `!!! Block buffer is saturated; blocking thread…` (ERROR, BlockBufferService:730),
`Block buffer is saturated; backpressure is being enabled (…)` (WARN, :1354), `Block buffer has become unhealthy (reason: …)` (WARN, :1153),
`Not enough unique acknowledgements received…` (WARN, :596), `{conn} Received EndOfStream response (… responseCode: C)` (INFO,
BlockNodeStreamingConnection:333), `{conn} Active connection is slow/stalled (…)` (WARN each 200 ms tick, ConnectionManager:877),
`No block nodes available for streaming` (WARN, ConnectionManager:1595), `Configuration watcher interrupted or closed; exiting watcher loop`
/ `WatchKey could not be reset; exiting watcher loop` (WARN, BlockNodeConfigService:349,359), `Timed out sending request…` (WARN,
PublisherConnection:733), `Wanted block (N) is not obtainable; notifying block node it is too far behind` (WARN, StreamingConnection:1201),
freeze wait timeouts (WARN, CN:hedera-node/hedera-app/.../Hedera.java:1835-1860), `Freeze completion is waiting for {} pending block proof(s);
oldestPendingBlock={}` (INFO, BlockStreamManagerImpl:2135).

## 2. Detection matrix

Detection delay assumes ~2 s blocks, CN buffer worker 1 s, BN scrape 15 s. "Panel" = a shipped dashboard panel plots the series;
"Alert" = a shipped rule (none exist) / a doc recommendation.

| # | Confirmed mode | BN-side signal | CN-side signal | Shipped panel | Alert shipped / recommended | Delay | Health endpoint | Distinguishable? |
|---|---|---|---|---|---|---|---|---|
| 1 | Ack watermark stuck behind a wedged block (EndOfBlock without proof, unsuppliable resend, verification never completes) | `publisher_latest_block_number_acknowledged` flat while `publisher_highest_block_number_inbound` rises; `rate(publisher_blocks_ack_sent_total)==0`; `rate(messaging_block_persisted_notifications_total)==0`; heartbeat `newestBlock` flat. No log >= INFO, no metric naming the block | `buffer_latestBlockAcked` flat, `numBlocksPendingAck` and `saturation` rise | BN "Inbound Block Numbers" (three absolute series on one axis); CN "Lastest BlockEnd Sent vs. Latest Block Ack'd" (absolute), "Saturation Percent" | none / CN doc: saturation >10/20/30; BN doc: nothing on ack progress | CN: 30 s to 10 %, 150 s to action stage, 300 s to back pressure. BN: next heartbeat (<= 300 s) if someone reads logs | 200 | No: same picture as #2, #3, #6, #12 from the CN; BN cannot name the block |
| 2 | Aggregate flow-control latch (all handlers parked in onNext) | `rate(publisher_flow_control_aggregate_pauses_total)` pinned near 100/s; `rate(publisher_block_items_received_total)==0`; `publisher_open_connections` unchanged. Log is DEBUG | `streamingConn_operationTimeout`, `streamingConn_connClose_timeout`, WARN `Timed out sending request` | BN plugin dashboard "Flow-Control Pauses/s (fleet)" (fleet sum). Full-history dashboard plots individual pauses only | none / none | BN: one scrape (15 s) if anyone looks | 200 | From the CN it is identical to a black-holed BN |
| 3 | One publisher not reading blocks the ack fan-out | `messaging_notification_queue_percent_used` rises; acked gauge frozen (it is set after the send loop) | as #1 | BN "Notification Queue Used %" | none / BN doc L at 60 % | minutes (ring fills) | 200 | Not attributable to a publisher |
| 4 | PERSISTENCE_FAILED loop | WARNING `Failed to persist block N…`; `files_recent_blocks_written_total` flat; `publisher_block_endofstream_sent_total` rising (no code). `messaging_block_persisted_notifications_total` keeps rising because failures are counted | `streamingConnRecv_endStream_persistenceFailed_total`, INFO `Received EndOfStream … responseCode: PERSISTENCE_FAILED`, `connClose_endStreamReceived`, `endOfStreamLimitExceeded` | BN "Blocks Persisted/s" and "Block Pipeline Rate/s" plot the notification counter and stay non-zero; CN v80 dashboard has the code panels | none / CN doc names a metric that no longer exists (see finding) | CN: first EndOfStream (seconds) | 200, `app_state_status`=1 | Yes from the CN (code says BN fault); BN dashboards look alive |
| 5 | Verification END_ALL (bad proof, unsupported version) | WARNING `Verification of block N failed with X … ending all publisher streams`; `verification_blocks_failed/error`, `verification_proof_total{result}` | `streamingConnRecv_endStream_badBlockProof/error` | BN "Verification Failures & Errors/s"; CN code panels | none / BN doc M on `verification_blocks_error` >3/60 s | seconds | 200 | Cause (CN ahead vs bad CN vs BN key state) not distinguishable |
| 6 | CN streaming with no ack deadline (BN accepts, never acks) | as #1 | as #1; latency running averages freeze at the last healthy value | as #1 | as #1 | as #1 | 200 | no |
| 7 | CN buffer saturation / back pressure engaged | none | `buffer_saturation`, `backPressureState` (3), ERROR `!!! Block buffer is saturated`, WARN `backpressure is being enabled` | CN "Buffer State", "Saturation Percent" | none / CN doc H on state != 0 | 1 s + scrape | n/a | State gauge under-reports in the 85-100 % recovery band (already reported) |
| 8 | Unacked blocks pruned (FILE_AND_GRPC) | later: gap, backfill activity | `buffer_saturation` pinned near 100 with `backPressureState` never 3; derived `buffer_oldestBlock > buffer_latestBlockAcked + 1`; log TRACE only | panels for both gauges exist, no derived panel | none / saturation thresholds only | 300 s after acks stop | n/a | After acks resume nothing records that blocks were dropped |
| 9 | Freeze block crosses upgrade unacked / proofs dropped at freeze | none | WARN lines in Hedera.java:1835-1860 only; no metric | none | none | at freeze | n/a | log only |
| 10 | Config watcher dead or zero BNs configured | `publisher_open_connections` drops by one | `conn_activeStreamingConnectionCount`=0, `conn_activeConnIp`=0; WARN watcher lines once; WARN `No block nodes available for streaming` | CN "Streaming Connection Active Count", "Block Node Connections" | none / CN doc **L** on `activeConnIp`==0 for 60 s | 200 ms + scrape | n/a | Same gauges as "all BNs unreachable"; no configured-BN-count or watcher-alive gauge |
| 11 | No active streaming connection (all BNs down, cool-down, probing loop) | `publisher_open_connections` | as #10 plus `streamingConn_createFailure`, `serviceConn_*` | yes | none / L | seconds | n/a | see #10 |
| 12 | CN worker dead / active connection not progressing | items rate 0 from that CN (not attributable) | WARN `Active connection is slow/stalled` every 200 ms; derived `buffer_latestBlockOpened - connSend_streamingBlockNumber` grows; active count stays 1 | separate absolute panels | none / none | 500 ms in logs; no metric | 200 | Log only; the "active" gauges say healthy |
| 13 | Hole in CN buffer (worker idles) | none | `rate(buffer_numBlocksMissing_total)` > 0 | CN "Blocks Missing (1m Δ)" | none / none | seconds | n/a | yes, if alerted |
| 14 | Poisoned ack watermark (ack far ahead) | none | derived `buffer_latestBlockAcked > buffer_latestBlockOpened` | separate panels | none / none | seconds | n/a | derivable, not shipped |
| 15 | Proof backlog on CN (signer not ready, pending proofs) | BN stall timeouts / nothing | `buffer_inProgressBlocksSaturation` (of 5) as proxy; `block_numIndirectProofs` counter; no pending-proof gauge, no oldest-unproven age | CN "In-Progress Blocks Saturation" | none / none | seconds (proxy) | n/a | proxy only |
| 16 | BN backfill wedged / live tail gap | `backfill_status`, `backfill_pending_blocks` (drifts), `backfill_fetch_errors`; `app_historical_newest_block` is the max of the range set so it keeps rising past a hole | none | BN backfill dashboard; full-history "blocks behind the leader" uses newest block | none / L on fetch errors | none reliable | 200 | wedged vs catching up vs no source not distinguishable (already reported); a node with holes ranks as caught up |
| 17 | BN swallowed plugin start failure / cannot ingest | `publisher_open_connections`=0, items rate 0 | create failures | yes | BN doc L only when connections **exceed 40** | n/a | 200 | health says UP |

## 3. Structural gaps behind the matrix

1. No alert rule ships in either repo. BN doc recommendations contain no rule on ingest progress, ack progress or zero publishers,
   and state that high-severity alerts are deliberately absent. The LFH go-live runbook wires only `/healthz` into the central monitor.
2. `/healthz` is a single process-state boolean; it is 200 in every row of the matrix.
3. Progress is plotted as absolute block numbers on both sides. At mainnet heights a 150-block lag (the whole CN buffer) is not visible on a
   y-axis spanning the block height. Neither side exports a lag (blocks) or an age (seconds since last ack / last persisted block).
4. Averages hide stalls: CN latencies are running averages fed only on acknowledgement; BN latency panels divide `increase(sum_ns[$__range])`
   by `increase(count[$__range])`, an average over the whole dashboard window.
5. Counters that sound like success count failures too (`messaging_block_persisted_notifications`, `messaging_block_verification_notifications`).
6. No peer dimension: CN metrics have no block-node label; BN metrics have no publisher label, the handler has no peer address, and the
   EndOfStream code is neither a label nor an INFO log line. `/statusz/inbound` lists configured endpoints, not live streams.
7. Documentation drift makes hand-built alerts dead: the CN doc's rule table uses pre-0.80 metric names; the BN doc sets "exceeds 20s"
   thresholds on monotonically increasing nanosecond counters.

## 4. Who can tell whose side is at fault?

| Situation | CN operator can tell? | BN operator can tell? |
|---|---|---|
| BN returns an EndOfStream code (PERSISTENCE_FAILED, BAD_BLOCK_PROOF, ERROR…) | Yes: per-code counter and INFO line with the connection id; which BN only via the log line or `activeConnIp` | Only for persistence (WARNING) and verification END_ALL (WARNING). Which CN received which code: DEBUG only |
| BN accepts bytes and never acks (#1, #2, #3, #6) | No: only buffer saturation; cannot separate BN wedge, BN flow-control latch, network black hole, own worker stall without logs | Partly: can see acked gauge flat, aggregate pauses; cannot name the wedged block or the publisher |
| CN stops sending (#10, #11, #12, #15) | Yes with logs; gauges alone say "no connection" without the cause | Sees one fewer open connection, cannot name the CN (no peer address, correlation id in DEBUG) |
| CN sends a block the BN rejects deterministically | Sees repeated EndOfStream/Resend counters | Sees WARNING with block number; not the supplier |
| Data loss on CN (unacked prune) | Only by a derived expression at the time; no trace afterwards | Sees a gap filled by backfill, cannot tell why |

A shared key exists but is not usable in production: the CN sends `hiero-correlation-id` (`N<nodeId>-STR<n>-JVM<token>…`,
CN:.../AbstractBlockNodeConnection.java:159-172) and the BN stores it per handler, but the BN prints it at INFO only for penalties and
request-processing errors.

## 5. Minimal signal and alert set before the switch

BN (new metrics):
- `publisher_ack_lag_blocks` = highest complete block received minus latest acknowledged, and `publisher_seconds_since_last_ack` (gauge, monotonic clock).
- `publisher_oldest_unacked_block` (the wedged-block number: the clamp returned by `correctForResendAndStreaming`) and `publisher_oldest_unacked_age_seconds`.
- `publisher_seconds_since_last_item{publisher}` and `publisher_last_block_received{publisher}` with a bounded label (CN node id parsed from the correlation id or the authenticated peer), so the cardinality is the roster size.
- `publisher_block_endofstream_sent{code}`, `publisher_handlers_parked` (gauge: handlers currently blocked by flow control or penalty).
- `persistence_failures_total{provider}` and a `succeeded` label on the persisted/verified notification counters.
- `app_contiguous_newest_block` (highest block with no hole below it since earliestManagedBlock) and `backfill_lowest_missing_block`.
- INFO log on handler connect/disconnect with correlation id, peer address and EndOfStream code.
- Readiness that goes false when ingest is impossible (no persistence, plugin failed) while liveness stays process-level.

CN (new metrics):
- `blockStream_buffer_ackLagBlocks` (latest closed minus latest acked) and `blockStream_buffer_secondsSinceLastAck`; per-BN `secondsSinceLastAck{blockNode}` and `latestAcked{blockNode}` (label bounded by block-nodes.json).
- `blockStream_buffer_numUnackedBlocksPruned` (counter) and a WARN log with the pruned range.
- `blockStream_conn_secondsSinceLastSendProgress` for the active stream (export of the existing heartbeat) instead of a 200 ms WARN flood.
- `blockStream_config_blockNodesConfigured`, `blockStream_config_watcherAlive`.
- `block_pendingProofs` and `block_oldestUnprovenBlockAgeSeconds`; `blockStream_freeze_blockAcked` (0/1 at freeze).

Alerts to ship as rule files next to the dashboards (both repos):
- page: CN `secondsSinceLastAck > 30` while blocks are being closed; `backPressureState >= 2`; `activeStreamingConnectionCount == 0 for 30s`;
  `increase(numUnackedBlocksPruned[5m]) > 0`; `latestBlockAcked > latestBlockOpened`; `increase(numBlocksMissing[1m]) > 0`.
- page: BN `publisher_seconds_since_last_ack > 30 and publisher_open_connections > 0`; `publisher_open_connections == 0 for 60s` on a node that should ingest;
  `increase(persistence_failures_total[1m]) > 0`; `rate(publisher_flow_control_aggregate_pauses_total[1m]) > 50`;
  `app_contiguous_newest_block` not advancing for 60 s.
- ticket: any EndOfStream code other than SUCCESS; `messaging_notification_queue_percent_used > 60`; verification failures.

```mermaid
flowchart LR
  subgraph CN[Consensus node operator]
    A[buffer_latestBlockAcked flat] --> B{EndOfStream code seen?}
    B -- yes --> C[BN fault: code names it]
    B -- no --> D{send timeouts?}
    D -- yes --> E[network or BN flow control: cannot separate]
    D -- no --> F[BN wedged or CN worker stalled: cannot separate without logs]
  end
  subgraph BN[Block node operator]
    G[acked gauge flat] --> H{persist WARNING?}
    H -- yes --> I[own storage]
    H -- no --> J{aggregate pauses ~100/s?}
    J -- yes --> K[flow-control latch]
    J -- no --> L[wedged block: number unknown, publisher unknown]
  end
```
