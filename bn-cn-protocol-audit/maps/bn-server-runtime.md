# BN server runtime map (BlockNodeApp, ServiceBuilderImpl, Helidon/PBJ, throttling, threads, health, helm)

Scope: everything between the CN's TCP socket and `PublisherHandler.onNext`, plus process lifecycle
(start, shutdown, probes, container), as of BN HEAD 232ca055.

Path aliases used below (all under `BN:block-node/`):

| Alias | File |
|---|---|
| APP | `app/src/main/java/org/hiero/block/node/app/BlockNodeApp.java` |
| SB | `app/src/main/java/org/hiero/block/node/app/ServiceBuilderImpl.java` |
| TPM | `app/src/main/java/org/hiero/block/node/app/DefaultThreadPoolManager.java` |
| SBC | `app/src/main/java/org/hiero/block/node/app/SocketBufferCheck.java` |
| CFG-S | `app-config/src/main/java/org/hiero/block/node/app/config/ServerConfig.java` |
| CFG-H2 | `app-config/src/main/java/org/hiero/block/node/app/config/WebServerHttp2Config.java` |
| CFG-GT | `app-config/src/main/java/org/hiero/block/node/app/config/GlobalThrottleConfig.java` |
| HEALTH | `health/src/main/java/org/hiero/block/node/health/HealthServicePlugin.java` |
| TSI | `spi-plugins/src/main/java/org/hiero/block/node/spi/throttle/ThrottledServiceInterface.java` |
| SPP | `stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/StreamPublisherPlugin.java` |
| LSPM | `stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/LiveStreamPublisherManager.java` |
| PH | `stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherHandler.java` |
| PCFG | `stream-publisher/src/main/java/org/hiero/block/node/stream/publisher/PublisherConfig.java` |

**Library version caveat.** BN HEAD builds against Helidon 4.5.6 and PBJ 0.16.4
(`BN:hiero-dependency-versions/build.gradle.kts:11-12`, `BN:settings.gradle.kts:6`). The only source jars
available locally were Helidon 4.3.4 and PBJ 0.14.0. Everything below marked **[lib]** was read from those
older sources and must be re-verified against 4.5.6 / 0.16.4. Everything not so marked is BN repo code at HEAD.

---

## 1. Components and responsibilities

| Component | Responsibility | Where |
|---|---|---|
| `BlockNodeApp` | Process main. Loads facilities and plugins via `ServiceLoader`, builds config, metrics, thread pool manager, `BlockNodeContext`, the `ServiceBuilderImpl`; calls `init` on every plugin, builds the web server, then `start()`. Also *is* the `HealthFacility` (state + `shutdown`). | APP:58, 116-269, 304-328, 338-369 |
| `ServiceBuilderImpl` | Collects HTTP and PBJ gRPC routes per port, wraps `ThrottleSpec` services in `ThrottledServiceInterface`, builds one "general" Helidon `WebServer` (default socket = `server.port`, extra ports as named sockets `port-N`), plus "additional" web servers (only user today: health). Owns the throttle sweeper/permit-reaper executor and the shared `BlockReadBulkhead`. | SB:58-463 |
| `DefaultThreadPoolManager` | Factory for executors handed to plugins: virtual thread-per-task, single platform thread (unbounded `LinkedBlockingQueue`), `ScheduledThreadPoolExecutor` whose workers are *virtual* threads, single platform scheduled. | TPM:24-135 |
| `SocketBufferCheck` | Startup-only warning if the kernel caps an explicitly configured `SO_RCVBUF/SO_SNDBUF`. No-op with the default (0 = autotune). | SBC:35-46 |
| `HealthServicePlugin` | Own Helidon web server on `health.port` (40983): `/healthz/livez`, `/healthz/readyz`, `/statusz/{inbound,outbound}`. | HEALTH:79-105 |
| Throttle SPI | `ThrottledServiceInterface` (GCRA rate + per-client concurrency + global concurrency ceiling, keyed by remote IP). Applied only to services implementing `ThrottleSpec`; today only `ServerStatusServicePlugin`. | TSI:141-166; SB:135-172 |
| `StreamPublisherPlugin` | The `BlockStreamPublishService`. Marked `ThrottleExempt`: no admission control at the service layer. Has its own in-handler message-budget flow control (section 6). | SPP:47-51, 145-168 |
| Helidon WebServer **[lib]** | One platform accept thread per listener, one virtual thread per connection (HTTP/2 frame reader), one virtual thread per HTTP/2 stream. | Helidon `ServerListener.listen()`, `Http2Connection`, `Http2ServerStream` |
| PBJ `PbjProtocolHandler` **[lib]** | gRPC framing on a stream: 5-byte prefix, allocates the message buffer, calls `Pipeline.onNext` synchronously on the stream's virtual thread. | PBJ `PbjProtocolHandler.data()` |

Plugin set in the default chart (`BN:charts/block-node-server/values.yaml` `plugins.names`): backfill,
block-access-service, block-verification, blocks-file-historic, blocks-file-recent, facility-app-state,
facility-messaging, health, roster-bootstrap-rsa, roster-bootstrap-tss, server-status, stream-publisher,
stream-subscriber.

---

## 2. Process lifecycle state machine

`HealthFacility.State` = `STARTING`, `RUNNING`, `SHUTTING_DOWN`
(`BN:block-node/spi-plugins/src/main/java/org/hiero/block/node/spi/health/HealthFacility.java:11-18`).
There is no `DEGRADED` / `NOT_READY` state.

```mermaid
stateDiagram-v2
    [*] --> STARTING: new BlockNodeApp() (APP:76)
    STARTING --> STARTING: ctor: load plugins, config, plugin.init() serially (APP:249-252), buildGeneralWebServer (APP:255)
    STARTING --> RUNNING: start(): facilities.start() serially (APP:307-309), other plugins start() in parallelStream, failures SWALLOWED (APP:407-413), state.set(RUNNING) (APP:313)
    RUNNING --> RUNNING: serviceBuilder.startAll() opens listeners AFTER state=RUNNING (APP:314)
    RUNNING --> SHUTTING_DOWN: any plugin calls context.serverHealth().shutdown() (APP:338-340)
    STARTING --> SHUTTING_DOWN: a plugin calls shutdown() from its own init()/start()
    SHUTTING_DOWN --> [*]: park shutdownDelayMillis(500) -> stopAll() web servers -> stop other plugins -> stop facilities reversed -> metrics close -> System.exit(0) (APP:343-364)
    RUNNING --> [*]: SIGTERM: only Helidon's own JVM shutdown hook runs [lib]; BlockNodeApp.shutdown() is NOT invoked (no hook registered in BN code)
    RUNNING --> [*]: SIGKILL (default chart image: bash is PID 1, see section 9)
```

Facts that matter:

- **Start order.** `init()` for every plugin runs serially in load order in the constructor (APP:249-252); an
  exception there aborts the process (constructor throws from `main`). `start()` for the two startup facilities
  (messaging, app-state) is serial and unguarded (APP:307-309). All other plugins start in a `parallelStream`
  on the common ForkJoinPool; **any `Throwable` from a plugin `start()` is logged at WARNING and ignored**
  (APP:407-413). State then becomes `RUNNING` unconditionally (APP:313).
- `StreamPublisherPlugin.start()` creates the `LiveStreamPublisherManager` and its metrics (SPP:182-196). If it
  throws, `publisherManager` stays `null`, the gRPC route is still registered (done in `init`, SPP:178), and every
  CN stream hits an NPE in `initiatePublisherHandler` (SPP:212) while health reports OK.
- **Listeners open last.** No port is bound until `startAll()` (SB:301-306), which runs after every plugin
  `start()` returned. The health port is therefore closed for the whole plugin start phase.
- **`shutdown()` is the only graceful path** and is only reached when a plugin calls it
  (callers: `BlockFileRecentPlugin:176`, `BlockFileHistoricPlugin:199`, `ZipBlockArchive:188,245,394`,
  `VerificationServicePlugin:167`). It is not idempotent (no CAS on state), catches only `IOException`
  (APP:365), and runs on the calling plugin's thread.
- **Shutdown order** (APP:343-358): `parkNanos(500 ms)` -> `serviceBuilder.stopAll()` (additional servers in
  parallel, then the general server, then throttle sweeper, SB:309-316) -> every non-facility plugin `stop()`
  (failures logged, skipped) -> app-state facility -> messaging facility -> metrics -> `System.exit(0)`.
  Web servers are stopped **before** `StreamPublisherPlugin.stop()` (SPP:199-202) runs
  `LiveStreamPublisherManager.shutdown()`, which tries to send `EndOfStream(SUCCESS)` to each handler
  (LSPM:397-408). By then Helidon has closed the sockets, so that message cannot reach a CN.
- **SIGTERM.** BN code registers no JVM shutdown hook (no `addShutdownHook` anywhere under `block-node/`).
  Helidon's `WebServerConfig.shutdownHook` defaults to `true` **[lib]** (`WebServerConfig` builder default;
  `LoomServer.registerShutdownHook`), and neither `SB:357` nor the health server overrides it, so on SIGTERM
  each Helidon server closes its listen socket, calls `connection.close(false)`, waits
  `shutdownGracePeriod` (default 500 ms **[lib]**), then interrupts. No GOAWAY is written on that path **[lib]**.
  No plugin `stop()` runs: no `EndOfStream`, no app-state flush ("persists the state last", APP:352-355),
  no disruptor drain.

---

## 3. Listener / port topology

`ServiceBuilderImpl` buckets routes by port (SB:62-64). `null` port resolves to `server.port` (SB:264-266).

| Service | Config key for port | Default | LFH profile (`charts/block-node-server/values-overrides/lfh-values.yaml`) |
|---|---|---|---|
| general (`server.port`) | `server.port` / `SERVER_PORT` | 40840 (CFG-S:43) | 40840 |
| publisher (CN -> BN) | `producer.port` (PCFG:60) | null -> 40840 | 40984 |
| subscriber | subscriber plugin port | null -> 40840 | 40980 |
| block access | block-access plugin port | null -> 40840 | 40981 |
| server status | `server.status.port` | null -> 40840 | 40982 |
| health | `health.port` (HealthConfig:39) | 40983, separate WebServer | 40983 |
| metrics | `metrics.exporter.openmetrics.http.port` | 16007 (`app/src/main/resources/app.properties`) | 16007 |

- One Helidon `WebServer` hosts all general ports; each port is its own `ListenerConfig` and therefore its own
  accept thread, its own `maxTcpConnections` semaphore and its own idle reaper **[lib]** (SB:346-383).
- With the base chart (all `ports.*: null`) the CN publish stream, public subscribers, block access and
  serverStatus share one listener and one 1000-connection budget. Only per-port deployments (LFH) isolate them.
- No TLS in process on any port (`docs/block-node/operations/network-ports-and-protocols.md:17,219`);
  TLS terminates at an ingress/LB if at all. No authentication of publishers at the BN.

---

## 4. Config knobs and defaults (runtime layer)

### `server.*` (CFG-S:39-50)

| Key | Default | Bounds | Effect |
|---|---|---|---|
| `maxMessageSizeBytes` | 131_072_000 | 1 MiB .. 1.5 GiB | PBJ max gRPC message (wire length, i.e. compressed size) (SB:290-293, 338-341). Also passed to `standardParse` in the publisher (SPP:152-162). CN `blockNode.defaultMessageHardLimitBytes` is the same 131_072_000 (`CN:hedera-node/hedera-config/src/main/java/com/hedera/node/config/data/BlockNodeConnectionConfig.java:74`). |
| `socketSendBufferSizeBytes` | 0 (autotune) | 0 or >= 32_768 | `SO_SNDBUF` on accepted sockets if > 0 (APP:277-286) |
| `socketReceiveBufferSizeBytes` | 0 (autotune) | 0 or >= 32_768 | `SO_RCVBUF` on accepted sockets *and* on the listen socket so the window scale is right at handshake (SB:456-462) |
| `port` | 40840 | 1024..65535 | default listener |
| `shutdownDelayMillis` | 500 | none | park before `stopAll()` (APP:343) |
| `maxTcpConnections` | 1000 | none | per-listener semaphore acquired *before* `accept()` **[lib]**; when exhausted the accept loop blocks, SYNs complete in the kernel backlog and then hang |
| `idleConnectionPeriodMinutes` | 5 | 1..60 | idle reaper period |
| `idleConnectionTimeoutMinutes` | 120 | 1..1440 | idle reaper threshold. **[lib]**: `idleTime` is measured from the last *inbound stream frame*; the reaper calls `close(false)`, which only interrupts when the connection has **no open streams** (`Http2Connection.canInterrupt()`), so a connection with an open publish stream is never reaped. |
| `tcpNoDelay` | true | | `TCP_NODELAY` |
| `backlogSize` | 8192 | | listen backlog (also capped by `net.core.somaxconn`) |
| `writeQueueLength` | 8192 | | HTTP/1.1 only |

Not configurable / inherited Helidon defaults **[lib]**: `SO_KEEPALIVE=true` (OS timers, Linux default
7200 s + 9 x 75 s), no server `SO_TIMEOUT`, `shutdownGracePeriod=500ms`, `shutdownHook=true`, the server
never originates HTTP/2 PING.

### `server.http2.*` (CFG-H2:26-33), applied at APP:218-228 and again for the health server (HEALTH:192-205)

| Key | BN default | Helidon default | Notes |
|---|---|---|---|
| `flowControlTimeout` | 10_000 ms | 15 s | max time a BN *write* waits for peer WINDOW_UPDATE; on expiry Helidon GOAWAYs and closes the whole connection |
| `initialWindowSize` | 8_388_608 | 1 MiB | per-stream receive window; Helidon also raises the connection window to the same value by an immediate WINDOW_UPDATE **[lib]** |
| `maxConcurrentStreams` | 100 | 8192 | exceeding it is a connection error (GOAWAY), not a stream refusal **[lib]** |
| `maxEmptyFrames` | 10 | 10 | |
| `maxFrameSize` | 8_388_608 | 16384 | advertised SETTINGS_MAX_FRAME_SIZE; each frame is read fully into heap before dispatch |
| `maxHeaderListSize` | 8192 | 8192 | |
| `maxRapidResets` | 50 | 50 | per `rapidResetCheckPeriod` |
| `rapidResetCheckPeriod` | 10_000 ms | 10 s | |

Because `maxFrameSize * 4 > initialWindowSize`, Helidon picks the `SIMPLE` window strategy **[lib]**
(`WindowSizeImpl.Strategy.Type.select`): one WINDOW_UPDATE is written for every DATA frame consumed rather
than batching at half-window.

### Throttle (`throttle.global.*`, CFG-GT:27-44; `throttle.serverStatus.*`)

| Key | Default |
|---|---|
| `serverStatusMaxConcurrent` / `serverStatusDetailMaxConcurrent` | 1000 / 1000 |
| `getAddressBookMaxConcurrent` / `getTssDataMaxConcurrent` | 100 / 500 |
| `clientStateTtlMinutes` / `clientStateSweepIntervalMinutes` | 30 / 5 |
| `throttle.serverStatus.ratePerSecond` / `burstTolerance` / `maxConcurrentPerClient` / `maxPermitHoldSeconds` | 50 / 20 / 5 / 10 (`server-status/.../ServerStatusThrottleConfig.java`) |
| `blockReadBulkhead.permits` | 50 (1..1000) shared by subscriber + block-access reads |

### Publisher flow control (`producer.*`, PCFG:49-60) — the only throttle on the CN publish path

| Key | Default | Bounds |
|---|---|---|
| `perHandlerMessageBudget` | 100 `onNext` per interval | 10..100_000 |
| `totalMessageBudgetPerInterval` | 1000 | >= 10 |
| `flowControlRefreshIntervalNanos` | 10_000_000 (10 ms) | 0.1 ms .. 100 ms |
| `consecutiveFullBudgetIntervalsForPenalty` | 15 | >= 10 |
| `penaltyDurationSeconds` | 30 (multiplied by penalty count) | 2..600 |
| `penaltyResetIntervalSeconds` | 3600 | 600..86400 |
| `publisherUnavailabilityTimeout` | 300 s | |
| `port` | null (share `server.port`) | |

### Health (`health.*`, `health/.../HealthConfig.java:38-47`)

port 40983, send/recv buffers 32 KiB / 64 KiB, backlog 1024, `maxTcpConnections` 100, idle period 1 min,
idle timeout 2 min, `tcpNoDelay` true. Every HTTP/1.1 response sets `Connection: close` (HEALTH:33-39).

### Helm (`BN:charts/block-node-server/values.yaml`)

| Item | Base chart | LFH override | RFH override |
|---|---|---|---|
| CPU req/limit | 4 / 4 | 24 / 24 | 12 / ? |
| Memory req/limit | 12Gi / 15Gi | 212Gi / 212Gi | 108Gi |
| `JAVA_OPTS` | `-Xms10G -Xmx10G -XX:MaxMetaspaceSize=512m -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/tmp/dump.hprof` | `-Xms192G -Xmx192G -XX:+ZGenerational` (no `-XX:+UseZGC`) | `-Xms96G -Xmx96G` + heap dump |
| liveness | `/healthz/livez`, initialDelay 10 s, period 10 s, timeout 2 s, failureThreshold 3 | same | same |
| readiness | `/healthz/readyz`, initialDelay 5 s, timeout 2 s | same | same |
| startupProbe / preStop / terminationGracePeriodSeconds / PDB / NetworkPolicy | none (k8s default grace 30 s) | none | none |
| workload | StatefulSet, replicas default 1 | | |
| image | `ghcr.io/hiero-ledger/hiero-block-node` = Dockerfile target `base-image` (`.github/workflows/release-push-image.yaml:52-53`) | | |

Config is env-var driven through `AutomaticEnvironmentVariableConfigSource` (APP:185-188), e.g.
`SERVER_MAX_MESSAGE_SIZE_BYTES`, `SERVER_HTTP2_INITIAL_WINDOW_SIZE`, `PRODUCER_PORT`.

---

## 5. Threading model, CN socket to `PublisherHandler.onNext`

```mermaid
sequenceDiagram
    participant CN as CN (PBJ gRPC client)
    participant ACC as accept thread (platform, 1 per listener) [lib]
    participant CT as connection thread (virtual, 1 per TCP conn) [lib]
    participant ST as stream thread (virtual, 1 per HTTP/2 stream) [lib]
    participant PH as PublisherHandler.onNext
    participant MGR as LiveStreamPublisherManager (refresh task, virtual scheduled worker)

    CN->>ACC: TCP SYN (kernel backlog 8192)
    ACC->>ACC: connectionSemaphore.acquire() (maxTcpConnections=1000) then accept()
    ACC->>CT: readerExecutor.execute(ConnectionHandler)
    CT-->>CN: SETTINGS(max_frame 8MiB, init_window 8MiB, max_streams 100) + conn WINDOW_UPDATE
    CN->>CT: HEADERS (POST /org.hiero.block.api.BlockStreamPublishService/publishBlockStream)
    CT->>ST: start stream thread; PbjProtocolHandler.init() -> service.open() -> SPP.open -> manager.addHandler
    loop each DATA frame
        CN->>CT: DATA (<= 8 MiB)
        CT->>CT: stream window -= len; inboundData.put(frame)  (ArrayBlockingQueue(32), BLOCKS when full)
        ST->>ST: inboundData.take(); window += len -> WINDOW_UPDATE (SIMPLE strategy)
        ST->>ST: PBJ: read 5-byte prefix, new byte[len] (<= maxMessageSizeBytes), fill
        ST->>PH: pipeline.onNext(bytes) (synchronous)
        PH->>PH: while (messageBudget <= 0) parkNanos(10ms)  (PH:233-236)
        PH->>PH: budget--, processNextRequestUnparsed
    end
    MGR->>PH: every 10 ms: refreshFlowControl sets budgets (LSPM:1395-1483)
    PH-->>CN: acks / SkipBlock / EndOfStream via SendToClientSubscriber.onNext -> streamWriter.writeData (blocks <= flowControlTimeout on peer window)
```

Consequences that the code relies on or that follow from this:

- **Backpressure is real and end to end**, but coarse. A stream thread parked in `onNext` stops taking frames;
  the stream window (8 MiB) stops being replenished; after at most 32 queued frames the *connection* thread
  blocks in `put()`. From then on that TCP connection processes nothing: no other streams, no PING ack,
  no RST_STREAM, no inbound WINDOW_UPDATE, no GOAWAY, and it does not notice the peer closing the socket.
- **Memory bound per stream** is roughly `initialWindowSize` of queued frames + one message buffer of up to
  `maxMessageSizeBytes` (allocated as soon as the 4-byte length is read, before any payload arrives **[lib]**)
  + the decompressed copy if `grpc-encoding` is set.
- **Outbound** (acks) is written by whichever thread calls `replies.onNext` (manager/notification threads),
  serialized by Helidon's connection writer; it blocks up to `flowControlTimeout` (10 s) on a zero peer window
  and then kills the connection.
- **Abrupt TCP close** **[lib 4.3.4]**: the connection thread exits and releases the semaphore, but nothing
  signals open streams; the stream thread stays parked in `inboundData.take()` and PBJ's `Pipeline` gets neither
  `onError` nor `onComplete`. The `PublisherHandler` is only cleaned up when the BN next tries to write to it
  and the write throws (`PH:778-802`, `publisher_block_send_response_failed`). A clean RST_STREAM does reach
  `pipeline.onComplete()` (PBJ `rstStream`), on the connection thread.
- **Dead peer without FIN/RST**: only OS keepalive (about 2 h 11 min by default) or a failed BN write detects it.
- **Executors** (TPM): `getVirtualThreadExecutor()` = one static thread-per-task executor shared by all plugins
  (TPM:25, 53); `createVirtualThreadScheduledExecutor(n, ...)` = `ScheduledThreadPoolExecutor(n)` with virtual
  workers (TPM:105-120), used for the publisher's 10 ms refresh task with n = clamp(cpus/2, 2, MAX)
  (LSPM:215-224) and for the throttle sweeper (SB:180-184); `createSingleThreadExecutor` = platform thread with
  an **unbounded** queue (TPM:85-98).
- **Carriers.** All connection threads, stream threads, handler work, forwarder tasks and the scheduled refresh
  workers are virtual threads on the default scheduler (parallelism = available processors; 4 with the base
  chart's CPU limit). Virtual threads are not time-sliced. Runtime is Temurin 25
  (`BN:block-node/app/docker/Dockerfile:13`), so `synchronized` no longer pins; native calls (zstd-jni,
  TSS verification) still hold a carrier for their duration.

---

## 6. Publisher flow control ("can the BN throttle a CN?") — state machine

Per handler: `AtomicLong messageBudget` (PH:124, initial 100 at PH:186). Only writers:
decrement in `onNext` (PH:241), CAS refill by the refresh task (PH:280-282), `clearMessageBudget()` -> 0
(PH:286-288), `Long.MIN_VALUE` during delayed shutdown (PH:402), `1` on shutdown (PH:963).

```mermaid
stateDiagram-v2
    [*] --> Flowing: addHandler, budget=100
    Flowing --> Flowing: onNext, budget-- (PH:241)
    Flowing --> Parked: budget <= 0, stream thread loops parkNanos(10ms) (PH:233-236)
    Parked --> Flowing: refresh step 4 CAS(snapshot -> 100) (LSPM:1481)
    Flowing --> Penalized: 15 consecutive refreshes with snapshot <= 0 -> budget=-1 for 30s x penaltyCount (LSPM:1457-1479)
    Penalized --> Flowing: penalty over, CAS(-1 -> 100)
    Flowing --> AggregateHold: refresh step 3, totalConsumed >= 1000 -> all positive budgets := 0, return (LSPM:1425-1441)
    Parked --> AggregateHold: same
    AggregateHold --> AggregateHold: next refresh: every budget <= 0 counts as 100 consumed (LSPM:1418-1421), so with >= 10 handlers step 3 fires again
    AggregateHold --> Flowing: only if handler count x 100 < 1000 at a refresh (handlers removed), or new handlers arrive with fresh budget and old ones are gone
```

Refresh algorithm (LSPM:1395-1483), every 10 ms:

1. Tumbling penalty-count reset every `penaltyResetIntervalSeconds`.
2. Snapshot budgets; `totalConsumed = sum(min(100, max(0, 100 - budget)))`.
3. If `totalConsumed >= totalMessageBudgetPerInterval (1000)`: zero every positive budget and **return without
   refilling anyone**.
4. Otherwise per handler: streak/penalty bookkeeping, then CAS refill to 100 (or -1 while penalized).

Step 2 infers "consumed" from the remaining budget, so a handler that was zeroed by step 3 (and therefore did
nothing in the following interval) is counted as having consumed 100. With N handlers all at <= 0 the total is
100 x N; for N >= 10 (= total/perHandler with defaults) step 3 fires on every subsequent refresh and step 4 is
never reached. The unit test `LiveStreamPublisherManagerFlowControlTest.aggregateLimitDoesNotUpdateStreaks`
comments on exactly this ("aggregate fires every time"). Penalized handlers (budget -1) are also counted as 100.

What the CN observes while a handler is parked: nothing at the protocol level (no message, no status). Acks stop,
TCP/HTTP2 windows close, and after the 32-frame queue fills the whole connection is frozen (section 5).

---

## 7. Throttle SPI (not on the publish path)

- `registerGrpcService` (SB:135-156): `ThrottleSpec` -> wrapped; `ThrottleExempt` -> logged as deliberate;
  neither -> INFO "NOT throttled".
- `ThrottledServiceInterface.open` (TSI:141-166): per-method `ClientThrottle` (GCRA + per-client concurrency) keyed
  by `RemoteAddressKeyExtractor` = remote IP string, shared bucket `"unknown"` if absent
  (`spi-plugins/.../RemoteAddressKeyExtractor.java:43-54`); rejection = gRPC `RESOURCE_EXHAUSTED`, stream
  replaced by a no-op pipeline. Permit is released through `ReleasingPipeline` on the reply pipeline's
  `onComplete/onError`, or by the permit reaper after `maxPermitHoldSeconds`.
- Sweeper: stale client state every 5 min, TTL 30 min (SB:176-185); reaper period = max(1 s, smallestHold/2)
  (SB:193-207).
- The CN calls `serverStatus` on the BN's service port to pick/validate a BN
  (`CN:hedera-node/hedera-app/src/main/java/com/hedera/node/app/blocks/impl/streaming/BlockNodeServiceConnection.java:440-443`),
  with `blockNodeStatusTimeout` 1 s (`BlockNodeConnectionConfig.java:73`). That call *is* throttled: 50/s + 20
  burst and 5 concurrent **per remote IP**. Behind an ingress/LB that does not preserve the source address
  (the documented TLS posture) every CN and every other client share one bucket.

---

## 8. Health and probes

- `/healthz/livez` and `/healthz/readyz` are the same predicate: `healthFacility.isRunning()` i.e.
  `state == RUNNING` (HEALTH:112-149). 200 "OK" or 503.
- `RUNNING` is set once and only leaves on `shutdown()`. It does not depend on: publisher plugin started,
  messaging ring healthy, verification working, disk writable/space, backlog, last persisted block age, or
  number of connected publishers.
- During `STARTING` the health listener is not bound (section 2), so probes get connection refused, not 503.
  During `SHUTTING_DOWN` probes get 503 for `shutdownDelayMillis` (500 ms), then the health server is stopped.
- Kubernetes: liveness kills after ~10 s + 3 x 10 s of failures. No startupProbe, so plugin `init`+`start`
  must finish within roughly 40 s or the pod is restarted.
- `/statusz/inbound|outbound` expose known publishers / partners / backfill sources as JSON (informational).
- Docker `HEALTHCHECK` (Dockerfile:90-92) curls both endpoints; Docker does not restart unhealthy containers.

---

## 9. Container entrypoint and rolling upgrade as seen by a CN

- `base-image` (the default chart image): `ENTRYPOINT ["/bin/bash","-c","${BN_WORKDIR}/app-${VERSION}/bin/app || sleep 30d"]`
  (`BN:block-node/app/docker/Dockerfile:95`). Bash stays PID 1 (the command is a `||` list, so no exec); PID 1
  with default signal disposition does not receive SIGTERM, and bash does not forward it. Expected result of
  `kubectl delete pod` / helm upgrade: the JVM keeps running for `terminationGracePeriodSeconds` (30 s default,
  not set by the chart) and is then SIGKILLed. A non-zero JVM exit turns into `sleep 30d`; the pod stays
  "Running" until the liveness probe fails.
- `full` image: `ENTRYPOINT [... "bin/app"]` (Dockerfile:121) with no `||`; the JVM can become PID 1 and
  receives SIGTERM, in which case only Helidon's hook runs (section 2).
- Either way, during an upgrade the CN sees: normal service, then TCP close/reset with no `EndOfStream`, no
  GOAWAY, possibly mid-block; then connection refused until the new pod has finished plugin start and bound its
  ports. `docs/block-node/operations/zero-downtime-upgrade.md` relies on the CN's priority failover to a second
  BN and on backfill to close the gap; it does not describe a drain step.
- StatefulSet with `replicas: 1`: a "rolling" upgrade of one BN is a full outage of that BN.

---

## 10. Failure-path table

| Event | What the runtime does | CN-visible effect |
|---|---|---|
| Plugin `init()` throws | constructor throws, JVM exits non-zero (base image: `sleep 30d`) | connection refused |
| Plugin `start()` throws | logged, ignored, state RUNNING (APP:407-413) | BN looks healthy; behaviour depends on which plugin is dead |
| Plugin calls `shutdown()` | section 2 order; `System.exit(0)` | TCP close, no EndOfStream |
| `stopAll()` throws RuntimeException | not caught (APP:365 catches IOException only); plugins not stopped, no `System.exit` | ports closed, process may linger |
| SIGTERM (JVM is PID 1) | Helidon hook only | TCP close after <= 500 ms grace |
| SIGTERM (bash is PID 1) | ignored, SIGKILL after grace | abrupt reset after 30 s |
| > `maxConcurrentStreams` streams on a connection | connection-level error, GOAWAY **[lib]** | all streams on that connection die |
| Message length prefix > `maxMessageSizeBytes` | PBJ `GrpcException(INVALID_ARGUMENT)` -> `pipeline.onError` -> handler `endStreamWithCode(ERROR)` (PH:199-205) | EndOfStream(ERROR) / gRPC error |
| Listener at `maxTcpConnections` | accept loop blocks on semaphore **[lib]** | TCP connect succeeds (backlog) but no HTTP/2 SETTINGS; CN times out |
| CN vanishes without FIN | nothing until keepalive (~2 h) or a failed ack write | n/a; BN keeps a handler and a connection slot |
| Handler parked (budget, penalty, aggregate hold) | stream thread parks; connection thread blocks after 32 frames | acks stop, windows close, PINGs unanswered |
| BN ack write with CN window at 0 for 10 s | Helidon GOAWAY + close **[lib]** | connection reset |
| JVM OOM | heap dump to `/tmp/dump.hprof` (10 GiB+ into container ephemeral storage), JVM dies; base image then sleeps | connection reset; pod restarted only by liveness |

---

## 11. Invariants the code relies on (and where they can break)

1. `plugin.start()` succeeding is not required for `RUNNING` (APP:313) — health is not a correctness signal.
2. `LiveStreamPublisherManager.refreshFlowControl` is the sole source of budget refills; it must run every 10 ms
   and must reach step 4. Step 3's early return breaks this for >= 10 handlers (section 6).
3. Publisher admission control is delegated to the network perimeter: the service is `ThrottleExempt`, there is
   no cap on handlers, and no check that a publisher is a consensus node before buffers are allocated.
4. Handler cleanup relies on PBJ delivering `onComplete`/`onError`, or on a later write failing; an abrupt TCP
   close alone does not deliver either **[lib 4.3.4]**.
5. Graceful `EndOfStream(SUCCESS)` on shutdown assumes sockets are still open when plugins stop; `stopAll()`
   runs first (APP:344 vs APP:348-351).
6. Remote IP identifies a client (throttle key); false behind NAT, ingress or L7 LB.
7. HTTP/2 stream window == connection window == max frame (8 MiB each): one stream can consume the whole
   connection window; fine while a CN uses one publish stream per connection.
