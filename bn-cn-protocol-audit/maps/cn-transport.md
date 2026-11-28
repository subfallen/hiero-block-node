# CN transport and client stack: technical map

Scope: how a consensus node (CN) opens, secures, writes to, reads from and tears down its connections to a block node (BN): `BlockNodeClientFactory`, the Helidon/PBJ client configuration, TLS, the pre-serialised "bytes" client, the service (server status) and observing connections, and the metrics/observability around them.

Citation prefixes:

- `CN:S/` = `hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/` in the CN repo (HEAD 5c0d5a8c)
- `CN:` other CN-repo relative paths; `BN:` BN-repo relative paths (HEAD 232ca055)
- `LIB:` = third-party sources read from the local Gradle cache: **PBJ 0.14.0** (`pbj-grpc-client-helidon`, `pbj-runtime`) and **Helidon 4.3.4** (`helidon-webclient-http2`, `helidon-webclient-api`, `helidon-http-http2`, `helidon-common-socket`, `helidon-webserver-http2`).

> **Version caveat.** The CN pins PBJ **0.16.2** (CN:settings.gradle.kts:8) and Helidon **4.5.4** (CN:hiero-dependency-versions/build.gradle.kts:17); the BN pins PBJ 0.16.4 / Helidon 4.5.6. Only the 0.14.0 / 4.3.4 sources were available offline. Everything marked `LIB:` describes those older sources and must be re-verified against the pinned versions. The CN already uses one API that 0.14.0 lacks (`createCall(..., metadata)`, CN:S/BlockStreamPublishBytesClient.java:56-61), so the client did change between the two versions.

---

## 1. Components

| Component | Responsibility | Key locations |
|---|---|---|
| `BlockNodeClientFactory` | Builds one Helidon `WebClient` + one `PbjGrpcClient` per logical connection. Chooses port and TLS per client type (STREAMING vs SERVICE), sets compression, attaches the `hiero-correlation-id` header. | CN:S/BlockNodeClientFactory.java:70-106, 116-126, 198-203 |
| `BlockStreamPublishBytesClient` | Thin wrapper that opens the bidi `publishBlockStream` call with `PublishStreamRequestBytes` as the request codec, so block items go out as already-serialised bytes. | CN:S/BlockStreamPublishBytesClient.java:26-62 |
| `publish_stream_request_bytes.proto` | Wire-identical twin of `PublishStreamRequest` where `BlockItemSet.block_items` is `repeated bytes`. | CN:hapi/hapi/src/main/proto/blocks/publish_stream_request_bytes.proto |
| `BlockNodeConfiguration` (+ `BlockNodeEndpoint`) | Parsed per-BN entry of `block-nodes.json`: address, streaming/service port, priority, soft/hard message limits, Helidon overrides, TLS for each API, shared-endpoint TLS reconciliation. | CN:S/config/BlockNodeConfiguration.java:65-114, 132-157, 298-321 |
| `BlockNodeTlsConfiguration` / `PinnedCertificateTrustManager` | TLS off / TLS with platform trust store + hostname check / TLS pinned to one SHA-384 leaf-certificate fingerprint. | CN:S/config/BlockNodeTlsConfiguration.java:90-116; CN:S/config/PinnedCertificateTrustManager.java:55-69 |
| `BlockNodeHelidonHttpConfiguration` / `...GrpcConfiguration` | Pass-through of optional per-BN Helidon HTTP/2 and gRPC client protocol knobs. | CN:S/config/BlockNodeHelidonHttpConfiguration.java:78-91; CN:S/config/BlockNodeHelidonGrpcConfiguration.java:60-70 |
| `AbstractBlockNodeConnection` | Connection id, forward-only state machine, timestamps, close reason, IPv4-as-integer gauge helper. | CN:S/AbstractBlockNodeConnection.java:104-146, 235-275 |
| `BlockNodePublisherConnection` | Shared base of streaming and observing connections: creates the client and call, implements the response `Pipeline`, `sendRequest` with per-request timeout, close sequence. | CN:S/BlockNodePublisherConnection.java:161-204, 232-243, 262-299, 309-360, 510-616, 708-777 |
| `BlockNodeObservingConnection` | Sends an `AcknowledgeOnly` request once per block period and consumes acknowledgements from a BN it is not streaming to. | CN:S/BlockNodeObservingConnection.java:100-116, 123-152, 159-164, 280-330 |
| `BlockNodeServiceConnection` | One-shot unary `serverStatus` call on the service port. | CN:S/BlockNodeServiceConnection.java:91-120, 128-166, 216-262, 277-332 |
| `BlockNodeStatus` | Result of a status call: `wasReachable`, `latencyMicros`, `nextExpectedBlock`. | CN:S/BlockNodeStatus.java:11-33 |
| `BlockStreamMetrics`, `StreamingConnectionStatistics`, `BlockNodeStats`, `obs/BlockStreamingObs` | Platform metrics, per-connection counters, ack latency tracking, optional 60 s log summary. | CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/metrics/BlockStreamMetrics.java; CN:S/StreamingConnectionStatistics.java; CN:S/BlockNodeStats.java:218-256; CN:S/obs/BlockStreamingObs.java:46-75 |

---

## 2. What a "connection" physically is

Each `BlockNodePublisherConnection` or `BlockNodeServiceConnection` owns exactly one `PbjGrpcClient`, and each `PbjGrpcClient` owns exactly one TCP socket carrying one HTTP/2 connection (LIB: PbjGrpcClient.java:59-60, 154-171). There is no pooling or reuse: a streaming connection, each observer and every status poll each get a fresh TCP (+TLS) connection.

Construction path (CN:S/BlockNodeClientFactory.java:91-105):

1. `tlsConfig.toTls()` gives a new Helidon `Tls` on every call; the scheme is `https` when TLS is enabled, otherwise `http`.
2. `WebClient.builder().baseUri(scheme://address:port).tls(tls).addProtocolConfig(http2).addProtocolConfig(grpc).connectTimeout(timeout).build()`.
3. `new PbjGrpcClient(webClient, pbjConfig)`. The constructor blocks: DNS resolution via `InetAddress.getAllByName`, first address only (LIB: DefaultDnsResolver.java:49-60), TCP connect, TLS handshake (LIB: TcpClientConnection.java:106-150), then the HTTP/2 preface + SETTINGS, waited for up to 20 s (LIB: Http2ClientConnection.java:315-354).
4. `client.publishBlockStream(pipeline)` creates the `PbjGrpcCall`, writes the HEADERS frame and starts `receiveRepliesLoop` on Helidon's shared virtual-thread executor (LIB: PbjGrpcCall.java:97-114).

`PbjGrpcClientConfig` is built with `readTimeout = blockNode.grpcOverallTimeout`, authority `""` (so derived from host:port), content type `application/grpc`, and for ZSTD `encoding = "zstd"` (CN:S/BlockNodeClientFactory.java:116-126).

---

## 3. Config knobs and defaults

### 3.1 `blockNode.*` (CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:56-91)

| Property | Default | Transport meaning |
|---|---|---|
| `grpcOverallTimeout` | 30s | Passed as WebClient `connectTimeout` and PBJ `readTimeout`. In practice it is only the response-poll interval after which PBJ writes a PING (section 6). |
| `connectionManagementTimeout` | 3s | Real upper bound on client creation, on `completeRequests` at close, and on service client close. |
| `blockNodeStatusTimeout` | 1s | Wait for the unary `serverStatus` reply. |
| `operationTimeout.baseMillis` / `microsPerKilobyte` / `maxMillis` | 2000 / 250 / 30000 | Per-request send timeout = `min(base + (bytes/1024 + 1) * 250 µs, max)` (CN:S/BlockNodePublisherConnection.java:232-243). 2 MB gives about 2.5 s; the 30 s cap is reached at about 112 MB. |
| `operationTimeout.maxTimeoutsPerWindow` / `timeoutWindowDuration` | 3 / 60s | Third send timeout inside the window closes the connection with `TIMEOUT`. |
| `slowRequestThresholdMillis` | 250 | WARN log "Slow request detected". |
| `maxRequestDelay` / `connectionWorkerSleepDuration` | 100ms / 10ms | Batching cadence of the streaming worker. |
| `streamingRequestPaddingBytes` / `streamingRequestItemPaddingBytes` | 100 / 5 | Size estimation before the real request is built. |
| `defaultMessageHardLimitBytes` | 131072000 (125 MiB) | Hard limit when `block-nodes.json` gives none. Soft limit default is 2 MiB (CN:S/config/BlockNodeConfiguration.java:17). |
| `grpcCompressionType` | ZSTD | `NONE` or `ZSTD`, applied to both the streaming and the service client. |
| `highLatencyThreshold` / `highLatencyEventsBeforeSwitching` | 30s / 5 | Evaluated only when an acknowledgement arrives (CN:S/BlockNodeStreamingConnection.java:210-232). |
| `connectionMonitorCheckIntervalMillis` / `connectionStallThresholdMillis` | 200 / 500 | Monitor tick; the stall check only logs (CN:S/BlockNodeConnectionManager.java:864-885). |
| `maxObserverIdleSeconds` | 30 | Observer closes with `IDLE_RECEIVE` when its ack high-water mark has not moved for this long. |
| `streamResetPeriod` / `streamResetPeriodJitter` | 24h / 30m | Periodic reconnect of the streaming connection. |
| `basicNodeCoolDownSeconds` / `extendedNodeCoolDownSeconds` / `globalCoolDownSeconds` | 15 / 30 / 10 | Applied by the manager after deviant closes and status failures. |

Related: `blockStream.blockPeriod` = 2s, `blockStream.streamMode` = BLOCKS, `writerMode` = FILE_AND_GRPC (CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockStreamConfig.java:42-54); `blockStream.buffer.maxBlocks` = 150, `actionStageThreshold` = 50.0, `actionGracePeriod` = 20s (CN:.../BlockBufferConfig.java:52-56).

### 3.2 Per-BN `block-nodes.json` (CN:hapi/hapi/src/main/proto/network/block_node_connections.proto:35-137, 148-259)

`address`, `streaming_port`, `priority`, optional `message_size_soft_limit_bytes` (2 MiB), `message_size_hard_limit_bytes` (125 MiB), `service_port` (defaults to the streaming port), `streaming_tls`, `service_tls`, `client_http_config`, `client_grpc_config`. All Helidon overrides are wrapper types, so an absent field stays unset and the Helidon default applies.

Effect of each Helidon override on the PBJ client path (LIB, see caveat):

| Knob | Helidon default | Effective on the PBJ path? |
|---|---|---|
| `flow_control_block_timeout` | 15s | Yes. Maximum wait for a WINDOW_UPDATE once the outbound window is exhausted, then `Http2Exception(FLOW_CONTROL)` (LIB: WindowSizeImpl.java:167-186). The CN's own 2 s+ send timeout always fires first. |
| `initial_window_size` | 65535 | Yes, but it is the client's receive window (BN to CN responses), which only carries tiny acks. |
| `max_frame_size` | 16384 | Advertised to the BN for inbound frames. Outbound DATA is split at 16384 regardless, because PBJ hands the stream an empty server-settings object (LIB: PbjGrpcClient.java:120-122; Http2ClientStream.java:491-498). |
| `max_header_list_size` | unset | Yes. |
| `ping`, `ping_timeout` | false, 0.5s | No. Only consulted by Helidon's connection cache (`Http2ClientConnection.closed()`, LIB: Http2ClientConnection.java:212-228), which PBJ never calls. |
| `prior_knowledge` | false | No. PBJ always opens the socket itself and speaks HTTP/2 directly. |
| `client_grpc_config.*` (`heartbeat_period`, `poll_wait_time`, `abort_poll_time_expired`, `init_buffer_size`) | 0s, 10s, false, 2048 | No. They configure Helidon's own gRPC client; `PbjGrpcClient` only uses `webClient.client(Http2Client.PROTOCOL)` and has no reference to `GrpcClientProtocolConfig`. |

Not configurable from the CN at all: TCP_NODELAY (Helidon client default `false`, LIB: SocketOptionsBlueprint.java:113-114), SO_KEEPALIVE (`true`, OS timers), socket buffer sizes, SO_TIMEOUT (never set on this path, LIB: TcpClientConnection.java:216-226 is only called by HTTP/1).

### 3.3 BN server side, for comparison

| BN setting | Default | Location |
|---|---|---|
| `server.maxMessageSizeBytes` | 131072000 | BN:block-node/app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java:40 |
| `server.tcpNoDelay` | true | ServerConfig.java:48 |
| `server.socketSendBufferSizeBytes` / `socketReceiveBufferSizeBytes` | 0 (kernel autotune) | ServerConfig.java:41-42 |
| `server.idleConnectionPeriodMinutes` / `idleConnectionTimeoutMinutes` | 5 / 120 | ServerConfig.java:46-47 |
| `server.maxTcpConnections`, `backlogSize`, `writeQueueLength` | 1000, 8192, 8192 | ServerConfig.java:45, 49-50 |
| `server.http2.initialWindowSize` | 8388608 (8 MiB) | BN:.../WebServerHttp2Config.java:27 |
| `server.http2.maxFrameSize` | 8388608 | WebServerHttp2Config.java:30 |
| `server.http2.flowControlTimeout` | 10000 ms | WebServerHttp2Config.java:26 |
| `server.http2.maxConcurrentStreams` | 100 | WebServerHttp2Config.java:28 |
| TLS in process | none; terminated in front of the BN | BN:block-node/app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java:218-242; BN:docs/block-node/api-quickstart.md:16 |

The CN hard limit and the BN max message size are the same number (131072000). The 8 MiB BN frame size is unused by the CN, which always sends 16 KiB frames.

---

## 4. Connection state machine

`ConnectionState`: `UNINITIALIZED(0) -> READY(1) -> ACTIVE(2) -> CLOSING(3) -> CLOSED(4)`; only forward (or same-step) transitions are legal, anything else throws `IllegalConnectionStateTransition` (CN:S/ConnectionState.java; CN:S/AbstractBlockNodeConnection.java:235-275).

```mermaid
stateDiagram-v2
    [*] --> UNINITIALIZED
    UNINITIALIZED --> READY: publisher initialize() ok (client + call created within 3s)
    UNINITIALIZED --> ACTIVE: service connection CreateClientTask ok
    READY --> ACTIVE: manager updateConnectionState(ACTIVE), starts worker thread
    UNINITIALIZED --> CLOSING: initialize() failed, manager closes with INTERNAL_ERROR
    READY --> CLOSING: close()
    ACTIVE --> CLOSING: close(reason, callOnComplete, endStreamCode)
    CLOSING --> CLOSED: client closed, executor shut down
    CLOSED --> [*]
```

Triggers into `CLOSING` for publisher connections (CN:S/BlockNodePublisherConnection.java):

- `onError(Throwable)` from the PBJ receive loop: `CONNECTION_ERROR` (262-282).
- `onComplete()` not preceded by a local shutdown: `CONNECTION_ERROR` (284-299).
- Third send timeout in the window: `TIMEOUT`, with an attempt to send `EndStream(ERROR)` (756-766).
- Send failure while ACTIVE: `sendRequest` throws, the worker closes with `CONNECTION_ERROR` (625-648; CN:S/BlockNodeStreamingConnection.java:900, 1109).
- Protocol-level reasons decided by subclasses and the manager (EndOfStream, behind, high latency, buffer saturation, config update, periodic reset, higher priority).

Close sequence (309-360): optional `sendEndStream` (bounded by the request timeout), CAS to `CLOSING`, `completeRequests()` on the I/O executor bounded by 3 s, `client.close()` (GOAWAY + socket close), `blockingIoExecutor.shutdown()` with a 5 s `awaitTermination`, metric, `CLOSED`, `notifyConnectionClosed`, `postClose`.

---

## 5. Threading model

| Thread / executor | What runs there |
|---|---|
| Manager monitor thread | Selection, `fetchBlockNodeStatus` (blocks up to `3s + 1s + 0.5s`, CN:S/BlockNodeConnectionManager.java:1419), `initialize()` of new connections (blocks up to 3 s each), and `ipV4AddressAsInt()` (may do DNS, CN:S/BlockNodeConnectionManager.java:559-560). |
| `blockingIoExecutor` | `Executors.newVirtualThreadPerTaskExecutor()` (CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/BlockStreamModule.java:79-82). Each streaming/observing connection gets its own instance and shuts it down on close (CN:S/BlockNodeConnectionManager.java:1210, 1266; CN:S/BlockNodePublisherConnection.java:384-402). Service connections share the manager's instance. Every client creation, every `sendRequest`, `completeRequests` and status call is a task here, awaited with `Future.get(timeout)` by the caller. |
| `bn-conn-worker-<id>` (platform daemon thread, one per streaming/observing connection) | The worker loop; calls `sendRequest` and waits for its future. |
| Helidon client executor (shared virtual threads `helidon-client-N`) | Per connection: the HTTP/2 frame reader (`Http2ClientConnection.handle` loop) and per call the PBJ `receiveRepliesLoop`, which invokes `onNext` / `onError` / `onComplete` on the connection object. |

Consequence of virtual threads for timeouts: `future.cancel(true)` interrupts the task. A virtual thread interrupted while blocked in `java.net.Socket` I/O gets the socket closed underneath it (JDK behaviour), so a timed-out connect or socket-blocked write does terminate, but it also kills the TCP connection.

---

## 6. Send path, per request

```mermaid
sequenceDiagram
    participant W as worker thread
    participant X as blockingIoExecutor (virtual)
    participant P as PbjGrpcCall
    participant H as Helidon HTTP/2 writer
    participant BN as Block node
    W->>X: submit(sendRequest task)
    W->>W: future.get(timeoutMillis)
    X->>P: call.sendRequest(req, false)
    P->>P: codec.toBytes(req) (copy 1)
    P->>P: zstd compress (copy 2)
    P->>P: BufferData(5 + len), bytes.toByteArray() (copies 3, 4)
    P->>H: clientStream.writeData
    H->>H: split into 16 KiB frames (copy 5), per frame data().copy() (copy 6)
    loop per frame
        H->>H: cut to available window, else blockTillUpdate (<=15s)
        H->>BN: socket write (one write and one TLS record per frame)
    end
    BN-->>H: WINDOW_UPDATE as BN consumes
    X-->>W: done, or TimeoutException then cancel(true)
```

Facts:

- Block items are serialised once when they enter the buffer (CN:S/BlockState.java:214) and the request is a list of references to those `Bytes` (CN:S/BlockNodeStreamingConnection.java:973-979). The bytes proto therefore removes re-serialisation of each item, but not the copies below it.
- `req.protobufSize()` is computed at least three times per request (CN:S/BlockNodeStreamingConnection.java:980; CN:S/BlockNodePublisherConnection.java:780; inside the codec).
- Copies per payload byte inside PBJ/Helidon: `toBytes`, compressor output, `toByteArray`, `BufferData.write`, `Http2FrameData.split`, `frame.data().copy()` (LIB: PbjGrpcCall.java:123-137; Http2FrameData.java:57-70; Http2ConnectionWriter.java:187-201). Peak transient heap for one request is roughly 3 to 4 times its size.
- Flow control: the BN advertises an 8 MiB stream window and immediately raises the connection window to 8 MiB (LIB: webserver Http2Connection.java:470-472; client side applied at LIB: Http2ClientConnection.java:426-443). With an 8 MiB window the HTTP/2 layer is not the WAN throughput limit (8 MiB / 250 ms RTT = 32 MiB/s); TCP is.
- A request is "sent" when its last frame has been handed to the kernel, not when the BN has it. `requestLatency` therefore measures time to enqueue.
- Nagle is on at the CN (TCP_NODELAY false) and off at the BN.
- gRPC `:scheme` is hard-coded to `http` even over TLS, and no ALPN protocol list is passed to the TLS handshake (LIB: PbjGrpcCall.java:105; PbjGrpcClient.java:168-169).
- No gRPC deadline (`grpc-timeout`) is sent.

### Send timeout handling (CN:S/BlockNodePublisherConnection.java:559-584, 708-777)

`future.get(timeoutMillis)` expiring leads to `future.cancel(true)`, then:

- fewer than 3 timeouts in 60 s: returns `TIMEOUT`; the streaming worker rewinds to the start of the current block and resends on the same connection (CN:S/BlockNodeStreamingConnection.java:884-889, 1071-1076);
- third timeout: `close(TIMEOUT, true, EndStream.ERROR)`, returns `TIMEOUT_CLOSE`.

What the interrupt does to the in-flight write depends on where the task is blocked (LIB):

| Blocked in | Effect of interrupt | State of the gRPC stream afterwards |
|---|---|---|
| Executor not yet started, or `streamLock.lockInterruptibly()` | Nothing written | Intact, retry is safe |
| `blockTillUpdate()` (HTTP/2 window exhausted mid-message) | `Http2Exception(FLOW_CONTROL)`; frames already written stay written | A truncated length-prefixed gRPC message is on the wire; the next message is appended into it |
| Socket write (kernel send buffer full) | Socket closed by the JDK | Connection dead; next send fails and the connection closes with `CONNECTION_ERROR` |

---

## 7. Receive path and liveness

- `receiveRepliesLoop` polls the stream buffer with `readTimeout` (= `grpcOverallTimeout`, 30 s). On each poll timeout it writes one HTTP/2 PING and continues (LIB: PbjGrpcCall.java:178-187). Nothing waits for the PING ACK: `pong()` only releases a semaphore that is acquired solely by `Http2ClientConnection.ping()`, which this path never calls (LIB: Http2ClientConnection.java:216-232, 474-494).
- The frame reader blocks in `reader.ensureAvailable()` with no SO_TIMEOUT. On EOF, RST, GOAWAY or any exception it closes the connection but does not wake the per-stream buffer (LIB: Http2ClientConnection.java:333-344, 397-405). The application learns of it from the next write failing, or from the PING write failing at the next 30 s poll.
- A clean end from the BN (trailers with `grpc-status`) is delivered at once through the stream buffer: non-zero status gives `onError(GrpcException)`, zero gives `onComplete()` (LIB: PbjGrpcCall.java:228-257, 279-304).
- Response size: PBJ's datagram reader has a 10 MiB buffer limit (LIB: PbjGrpcDatagramReader.java:40); responses are a few bytes.
- `onSubscribe` requests `Long.MAX_VALUE`; there is no response backpressure (CN:S/BlockNodePublisherConnection.java:250-254).

Dead-peer detection, by failure type:

| Failure | Detected by | Approximate time |
|---|---|---|
| BN process exits, kernel sends FIN/RST | Next `sendRequest` throws (streaming sends at least every block; observers every 2 s) | Under about 2 s |
| BN sends EndOfStream / gRPC error | `onNext` / `onError` | Immediate |
| BN host or path silently drops packets (power loss, firewall or NAT state loss) | Kernel send buffer fills, write blocks, send timeout, socket closed. Otherwise buffer saturation. | Send-buffer fill time, which at low byte rates is minutes; buffer action stage at 50% of 150 blocks is about 150 s at 2 s blocks (CN:S/BlockNodeConnectionManager.java:575-578, 788-826) |
| BN process alive at TCP level but not reading or not acknowledging | 8 MiB HTTP/2 window fills then send timeouts; otherwise buffer saturation | Same order: minutes |
| Observer connection to a silent BN | `maxObserverIdleSeconds` | 30 s after a grace period |

There is no acknowledgement deadline on the streaming connection: high latency is computed only when an ack arrives, and the stall check only logs.

---

## 8. TLS and authentication

- Default is plaintext: an absent TLS block means `DISABLED` (CN:S/config/BlockNodeConfiguration.java:73-76; CN:S/config/BlockNodeTlsConfiguration.java:150-153).
- `enabled: true` without a fingerprint: Helidon default `Tls` (platform trust store, hostname verification).
- `enabled: true` with `certificate_sha384`: custom `SSLContext` whose only trust manager accepts a chain when the SHA-384 of the leaf certificate's DER encoding equals the configured value and the certificate is within its validity period; hostname verification is disabled (CN:S/config/BlockNodeTlsConfiguration.java:98-116; CN:S/config/PinnedCertificateTrustManager.java:55-69). One fingerprint per endpoint; no backup pin, no SPKI pin.
- Shared endpoint (service port equal to streaming port): one TLS state, "most secure wins", two different TLS blocks are rejected (CN:S/config/BlockNodeConfiguration.java:132-157).
- No client certificate, no token: the CN does not authenticate itself. The only identity it sends is the `hiero-correlation-id` header, a self-chosen string such as `N3-STR7-JVMxxxxxxxx` (CN:S/ConnectionId.java:108; CN:S/BlockNodeClientFactory.java:198-203). The BN uses it for logging only (BN:block-node/stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java:107).
- The BN has no in-process TLS and no publisher allow-list in the publisher plugin, the app or the status plugin; BN docs place TLS at an ingress or load balancer.
- Certificate rotation: `block-nodes.json` is watched and reloaded (CN:S/BlockNodeConfigService.java:124-141, 313-365); a changed fingerprint is a config change that replaces connections.

---

## 9. Server status: what the CN learns and how it uses it

- For each candidate BN the manager builds a new `BlockNodeServiceConnection`, runs `initialize()` (new TCP/TLS/HTTP-2 connection, bounded by 3 s), `getBlockNodeStatus()` (unary `serverStatus`, bounded by 1 s) and `close()`, all candidates in parallel with a batch bound of 4.5 s (CN:S/BlockNodeConnectionManager.java:353-369, 1410-1435).
- Of the four response fields (`first_available_block`, `last_available_block`, `only_latest_state`, `next_expected_block`; BN:protobuf-sources/src/main/proto/block-node/api/node_service.proto:170-208) the CN reads only `next_expected_block` (CN:S/BlockNodeServiceConnection.java:331). `uint64_max` arrives as `-1` and is treated as "any block" (CN:S/BlockNodeConnectionManager.java:1370-1386).
- Uses: range filter against the local buffer, latency ranking for observers (`latencyMicros` covers only the unary round trip, not connection setup; CN:S/BlockNodeConnectionManager.java:1318-1345), the starting block for a new streaming connection if the reading is younger than `wantedBlockExpirationMillis` = 2000 ms (CN:S/BlockNode.java:544-577), and a cool-down for any unreachable result (CN:S/BlockNode.java:544-550).
- `serverStatusDetail` (versions, capabilities) is not called; there is no protocol or version negotiation.
- Status is fetched when selecting a streaming node and when topping up observers, not periodically for the active connection.

---

## 10. Observing connections

Same transport as streaming. Worker every 10 ms: record heartbeat; if a block has closed that nobody acknowledged and this connection's own ack high-water mark has not moved for 30 s (after a 30 s grace from the first request), close with `IDLE_RECEIVE`; otherwise, once per `blockPeriod`, send `AcknowledgeOnly{block_number = last produced}` (CN:S/BlockNodeObservingConnection.java:217-330). Acks and the block number in an EndOfStream both call `bufferService.acknowledgeBlock(...)` (100-116, 123-152).

---

## 11. Observability

Metrics (category `blockStream`), all node-wide with no per-BN dimension: per connection type `opened`, `closed`, `createFailure`, `operationTimeout`, `onError`, `onComplete`, `connClose_<reason>`; send side `requestLatency` and `requestBytes` (running averages; bytes are the uncompressed protobuf size), `failure`, per request type and EndStream code counters, `blockItemCount`, `multiItemRequestExceedsSoftLimit`, `requestExceedsHardLimit`, `streamingBlockNumber`; receive side per response type and EndOfStream code, `latestBlock*` gauges; latency histograms header/blockEnd/closed to ack; `highLatencyEvents`; `activeStreamingConnectionCount`, `activeObservingConnectionCount`; `conn_activeConnIp` (IPv4 packed into a long).

Gaps: no bytes-on-wire or compression ratio, no time-blocked-on-flow-control, no socket-level counters, no ack-age gauge for the active connection, no per-BN label (the only way to tell which BN is active is the IP gauge, which is `-1` for IPv6 and re-resolved independently of the socket), no TLS handshake or certificate-expiry signal. `ipV4AddressAsInt()` performs a blocking `InetAddress.getByName` on the monitor thread every 200 ms tick until it succeeds with an IPv4 address (CN:S/AbstractBlockNodeConnection.java:104-146).

Logging: every connection log line carries `[connectionId/host:port/state]`; per-request correlation ids are CN-side only. `BlockStreamingObs` emits a 60 s INFO summary when `blockStream.enhancedObservabilityEnabled` is on.

---

## 12. Invariants the code relies on

1. A `PublishStreamRequestBytes` serialises byte-identically to the equivalent `PublishStreamRequest` (field numbers 1 to 4 and nested numbers must stay in lockstep with the BN proto).
2. One gRPC message is written atomically to the HTTP/2 stream. The send-timeout cancel path can break this (section 6).
3. `sendRequest` is only called from one worker thread per connection, so messages are not interleaved.
4. "Sent" means "handed to the kernel"; delivery is only known through acknowledgements.
5. The BN's HTTP/2 window (8 MiB) and max message size (125 MiB) are at least as large as the CN's soft and hard limits.
6. The BN supports the `zstd` gRPC encoding whenever the CN default is in force; in the PBJ 0.14.0 source an unknown encoding silently degrades to identity on the client (LIB: PbjGrpcCall.java:91-95). Neither repo registers a compressor explicitly, so support must come from the pinned PBJ versions.
7. Acknowledgements are trusted as received: they prune the buffer and release backpressure, and on a plaintext connection nothing authenticates them.

---

## 13. Failure paths at a glance

| Event | Outcome |
|---|---|
| DNS failure, connection refused, TLS failure, or setup longer than 3 s | `initialize()` throws; manager closes with `INTERNAL_ERROR` (basic cool-down 15 s) and tries another node later (CN:S/BlockNodeConnectionManager.java:1215-1222). |
| Hostname with several A records, first one dead | Only `addresses[0]` is tried per attempt. |
| Status call slower than 1 s or connection setup slower than 3 s | Node marked unreachable and cooled down (`ServiceConnectionFailure`). |
| Item larger than the hard limit | `!!! FATAL` log, close with `INTERNAL_ERROR`; the block cannot be streamed to that BN (CN:S/BlockNodeStreamingConnection.java:734-759). |
| Request needs longer than `min(2 s + 250 µs/KiB, 30 s)` to enter the kernel | Send timeout; see section 6. |
| Pin mismatch or expired pinned certificate | Handshake fails, treated as a create failure; repeated every selection cycle until the file is updated. |
| `block-nodes.json` deleted | Treated as an empty configuration (CN:S/BlockNodeConfigService.java:337-342). |
