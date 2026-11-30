// -*- mode: Bluespec; -*-
//
// BlockStreamPublish.qnt
//
// First-draft Quint model of the Hiero consensus node (CN) -> block node (BN)
// `publishBlockStream` protocol, written from the production code at
//   BN HEAD 232ca055  (block-node/stream-publisher: PublisherHandler [PH],
//                      LiveStreamPublisherManager [LSPM]; block-verification)
//   CN HEAD 5c0d5a8c  (hedera-app/.../blocks/impl/streaming: BlockBufferService [BBS],
//                      BlockNodeStreamingConnection [BNSC], BlockNodeConnectionManager [MGR])
//
// It models what the code does, not what the proto comments / design docs say.
// Every transition carries the code location it was derived from.
//
// ABSTRACTIONS (deliberate)
//  * A block is a number. Content, hashes and proofs are not modelled: every CN
//    produces the same block for a number, and a block is "closed" once its proof
//    exists (BBS.closeBlock follows the proof item).
//  * A block travels as two messages: Header(n), then End(n) (= remaining items +
//    BlockProof + BlockEnd). The interval between the two is the "mid-block" window
//    in which the BN handler holds ACCEPT. Item batches in between are elided.
//  * Time is nondeterministic. Cool-downs, rate limits (EndOfStream 5/30 s,
//    BehindPublisher 3/30 s + 5 s ignore window), the high-latency rule, the 24 h
//    reset, the buffer-saturation switch and send timeouts all collapse into the
//    nondeterministic `cnDisconnect` / `cnConnect` pair.
//  * A CN has at most one streaming connection (MGR.activeStreamingConnectionRef);
//    the one-block overlap while an old connection drains is not modelled.
//  * Disconnect is atomic on both sides (no half-open connections); a silent peer
//    is modelled by simply not scheduling it.
//  * BN flow control (message budgets / penalties), HTTP/2 windows, TLS, and
//    observer (AcknowledgeOnly) connections are out of scope.
//  * BN verification is ordered exactly as OrderingRules.waitsForOrder does
//    (wait iff lastVerified >= 0 and n > lastVerified + 1); persistence handles
//    verified blocks lowest first.
//  * The BN publisherUnavailabilityTimeout (default 300 s, LSPM:940-946, 1728-1755)
//    is not modelled: it fires only while NO handler is registered and only emits
//    a PublisherStatusUpdateNotification; it does not touch resend/ack tracking.
//  * Config values are scaled down (see the instances at the bottom).
//
// STATUS
//   Typechecked and executed with quint 0.33.0 (rust evaluator v0.7.0):
//     quint typecheck BlockStreamPublish.qnt                      -> ok
//     quint test --main=tests BlockStreamPublish.qnt              -> 4 passing
//     quint run  --main=<instance> --invariant=<Inv> ...          -> see ../11-quint-evaluation.md
//   `quint run` is random simulation: "no violation found" is evidence, not proof.
//   `quint verify` (Apalache) needs a file with a single instance module; see
//   ../11-quint-evaluation.md section 6.
//
// HOW TO RUN
//   quint run --main=est_nofault_2cn_1bn --invariant=NotAllDone --max-steps=150 BlockStreamPublish.qnt
//        (witness: a violation here is a complete happy-path execution)
//   quint run --main=est_persistfail_2cn_1bn --invariant=AckSound --max-steps=150 --mbt \
//        --out-itf=trace.itf.json BlockStreamPublish.qnt
//   quint run --main=est_disconnect_2cn_1bn --invariant=NoBackpressureDeadlock \
//        --max-steps=150 --max-samples=40000 BlockStreamPublish.qnt
//   python3 traces/acts.py <trace.itf.json> prints one line per step.

module BlockStreamPublish {

  // ------------------------------------------------------------------ constants

  const CNS: Set[str]
  const BNS: Set[str]
  /// Highest block number any CN will produce (model bound).
  const MAX_BLOCK: int
  /// CN blockStream.buffer.maxBlocks (code default 150).
  const BUFFER_MAX: int
  /// CN blockStream.buffer.ackedBlocksToRetain (code default 10).
  const ACK_RETAIN: int
  /// true  = streamMode BLOCKS + writerMode GRPC   (back pressure, unacked never pruned)
  /// false = writerMode FILE_AND_GRPC (the default): unacked blocks are dropped when over limit.
  const BACKPRESSURE: bool
  /// BN producer.duplicateBlockSkipWindow (code default 5).
  const SKIP_WINDOW: int
  /// BN producer.MaxFutureBlocksBeforeStalled (code default 3).
  const STALL_K: int
  /// BN producer.staleResendPruneBuffer (code default 100).
  const STALE_RESEND: int
  /// Bound on queued requests per connection (model bound only).
  const CHAN_MAX: int
  /// Total number of fault actions allowed in one behaviour (model bound only).
  const MAX_FAULTS: int
  /// Enabled fault kinds: "disconnect", "cnCrash", "bnCrash", "verifyResend",
  /// "badProof", "verifyEndAll", "persistFail".
  const FAULTS: Set[str]
  /// Whether BN-to-BN backfill may copy a block that another BN stores.
  const BACKFILL: bool
  /// true = model the start-up race the verification code documents
  /// (ResultOrderingManager.checkValidNextExpectedBlock: while lastVerified is
  /// unknown, the FIRST session to finish establishes it, whatever its number).
  /// false = assume sessions finish in block order until lastVerified is known.
  const VERIFY_RACE_AT_START: bool
  /// true  = established network: block 0 is already stored on every BN and
  ///         acknowledged to every CN, so BN lastVerified is known (>= 0).
  /// false = brand-new, empty BNs (lastVerified = -1 until the first result).
  const ESTABLISHED: bool

  // ---------------------------------------------------------------------- types

  /// CN -> BN (PublishStreamRequest). EndStream is folded into `cnDisconnect`.
  type Req =
    | Header(int)
    | End(int)

  /// BN -> CN (PublishStreamResponse): the five real response kinds.
  type Resp =
    | Ack(int)
    | Skip(int)
    | Resend(int)
    | Behind(int)
    | EndOfStream({ code: str, block: int })

  type CnState = {
    opened: int,       // BBS.lastProducedBlockNumber
    closed: int,       // BBS.lastBlockClosed
    buf: Set[int],     // BBS.blockBuffer key set
    acked: int,        // BBS.highestAckedBlockNumber
    bn: str,           // BN of the active streaming connection, "" if none
    cursor: int,       // BNSC.streamingBlockNumber (shared by worker and response thread)
    cur: int,          // worker-private `block` (block being sent), NONE if null
    hdrSent: bool      // worker has sent the header of `cur`
  }

  /// One entry of LSPM.queueByBlockMap (+ activeStreamHandlerByBlock / endBlocksReceived).
  type InFlight = { owner: str, ended: bool }

  type BnState = {
    up: bool,
    stored: Set[int],            // blocks durably persisted
    lastPersisted: int,          // LSPM.lastPersistedBlockNumber = the ack watermark
    nextUnstreamed: int,         // LSPM.nextUnstreamedBlockNumber
    lastVerified: int,           // VerificationServicePlugin.lastVerifiedBlock
    inflight: int -> InFlight,   // LSPM.queueByBlockMap
    fwdCur: int,                 // LSPM.lastForwardedBlockNumber (forwarder is sticky)
    forwarded: int -> str,       // complete blocks handed to verification -> supplying CN
    verified: Set[int],          // verified, PersistedNotification still pending
    toResend: Set[int],          // LSPM.blocksToResend
    activeResend: int -> int,    // LSPM.activeResendBlocks: block -> lastPersisted at claim
    persistedAhead: Set[int],    // LSPM.persistedAheadOfAck
    hlive: Set[str],             // CNs that have a registered PublisherHandler here
    hcur: str -> int             // PH.currentStreamingBlockNumber while holding ACCEPT, else NONE
  }

  type BnOut = { bn: BnState, out: List[(str, Resp)] }
  type CnOut = { cn: CnState, close: bool }

  // -------------------------------------------------------------------- helpers

  pure val NONE = -1
  pure val BIG = 1000000

  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def min(a: int, b: int): int = if (a < b) a else b
  /// BIG when the set is empty.
  pure def setMin(s: Set[int]): int = s.fold(BIG, (a, x) => min(a, x))
  /// -1 when the set is empty.
  pure def setMax(s: Set[int]): int = s.fold(-1, (a, x) => max(a, x))
  pure def mapRemove(m: a -> b, ks: Set[a]): a -> b =
    m.keys().exclude(ks).mapBy(k => m.get(k))

  // ============================================================ BN pure logic

  /// LSPM.isResendingLive (LSPM:900-902).
  pure def isLiveResend(b: BnState, k: int): bool =
    b.activeResend.keys().contains(k) and k > b.lastPersisted

  /// LSPM.scheduleResend (LSPM:1003-1011), earliestManagedBlock = 0.
  pure def scheduleResend(b: BnState, n: int): BnState =
    if (b.persistedAhead.contains(n) or n <= b.lastPersisted) b
    else { ...b, toResend: b.toResend.union(Set(n)) }

  pure def closeHandler(b: BnState, c: str): BnState =
    { ...b, hlive: b.hlive.exclude(Set(c)), hcur: b.hcur.set(c, NONE) }

  /// LSPM.blockIsEnding (LSPM:354-370). NOTE: the code removes the queue for the
  /// block number without checking that the caller owns it; modelled as written.
  pure def blockIsEnding(b: BnState, n: int): BnState = {
    val had = b.inflight.keys().contains(n)
    val b1 = { ...b,
      inflight: mapRemove(b.inflight, Set(n)),
      activeResend: mapRemove(b.activeResend, Set(n)) }
    if (had and n > b.lastPersisted and n < b.nextUnstreamed) scheduleResend(b1, n) else b1
  }

  /// Handler goes away because the publisher closed / the transport ended
  /// (PH.clientEndStreamReceived / onComplete / EndStream request -> shutdown).
  pure def handlerGone(b: BnState, c: str): BnState = {
    val n = b.hcur.get(c)
    val b1 = if (n != NONE) blockIsEnding(b, n) else b
    closeHandler(b1, c)
  }

  /// LSPM.checkForStalledHandlers + endStalledBlock (LSPM:836-888).
  /// Purely event driven: `m` is the block that just completed (endOfBlock) or
  /// was just persisted. There is no wall-clock timer in the code.
  pure def checkStalled(b: BnState, m: int): BnOut = {
    val open = b.inflight.keys().filter(k => not(b.inflight.get(k).ended))
    val abandoned = open.filter(k => k == m)
    val stalled = open.filter(k => k != m and m > k + STALL_K and not(isLiveResend(b, k)))
    val rstalled = open.filter(k =>
      k != m and isLiveResend(b, k) and m > b.activeResend.get(k) + STALL_K)
    val gone = abandoned.union(stalled).union(rstalled)
    val owners = gone.map(k => b.inflight.get(k).owner)
    val b1 = { ...b,
      inflight: mapRemove(b.inflight, gone),
      activeResend: mapRemove(b.activeResend, gone),
      hlive: b.hlive.exclude(owners),
      hcur: b.hcur.keys().mapBy(c => if (owners.contains(c)) NONE else b.hcur.get(c)) }
    val b2 = stalled.union(rstalled).fold(b1, (acc, k) => scheduleResend(acc, k))
    { bn: b2,
      out: owners.intersect(b.hlive).fold(List(), (l, c) =>
        l.append((c, EndOfStream({ code: "TIMEOUT", block: b.lastPersisted })))) }
  }

  pure def accept(b: BnState, c: str, n: int): BnState =
    { ...b, inflight: b.inflight.put(n, { owner: c, ended: false }), hcur: b.hcur.set(c, n) }

  /// PH.handleBlockItems for a batch starting with a BlockHeader (PH:530-614) +
  /// LSPM.getActionForBlock / getActionForHeader (LSPM:286-303, 1099-1130).
  pure def onHeader(b0: BnState, c: str, n: int): BnOut = {
    val prev = b0.hcur.get(c)
    // header for a different block while mid-block: drop the partial block (PH:558-566)
    val b = if (prev != NONE and prev != n) closeHandlerBlock(b0, c, prev) else b0
    if (prev == n) {
      // same-number header mid-block: previousAction == ACCEPT ->
      // getActionForCurrentlyStreaming (LSPM:1173-1182); a fresh queue replaces the old one.
      if (b.inflight.keys().contains(n))
        { bn: { ...b, inflight: b.inflight.put(n, { owner: c, ended: false }) }, out: List() }
      else
        { bn: { ...b, hcur: b.hcur.set(c, NONE) }, out: List((c, Skip(n))) }
    } else if (b.toResend.contains(n)) {
      // first publisher to offer a block scheduled for resend wins it (LSPM:1100-1108)
      val b1 = { ...b,
        toResend: b.toResend.exclude(Set(n)),
        activeResend: b.activeResend.put(n, b.lastPersisted) }
      { bn: accept(b1, c, n), out: List() }
    } else {
      val lp = b.lastPersisted
      val nu = max(b.nextUnstreamed, lp + 1) // ensureNextGreaterThanPersisted (LSPM:1133-1144)
      val b1 = { ...b, nextUnstreamed: nu }
      if (n <= lp) {
        if (lp - n <= SKIP_WINDOW)
          // SKIP_AND_ACK (LSPM:1119-1121, PH:1125-1133)
          { bn: b1, out: List((c, Skip(n)), (c, Ack(lp))) }
        else
          // END_DUPLICATE (LSPM:1122)
          { bn: closeHandler(b1, c),
            out: List((c, EndOfStream({ code: "DUPLICATE_BLOCK", block: lp }))) }
      } else if (n < nu) {
        // someone else holds / held this block (LSPM:1123-1124)
        { bn: b1, out: List((c, Skip(n))) }
      } else if (n == nu) {
        // first header for nextUnstreamed wins the CAS (LSPM:1220-1228)
        { bn: accept({ ...b1, nextUnstreamed: n + 1 }, c, n), out: List() }
      } else {
        // SEND_BEHIND carries lastPersisted, not nextUnstreamed - 1 (PH:874-887)
        { bn: b1, out: List((c, Behind(lp))) }
      }
    }
  }

  /// Helper for onHeader: handler abandons its partial block but stays connected.
  pure def closeHandlerBlock(b: BnState, c: str, n: int): BnState = {
    val b1 = blockIsEnding(b, n)
    { ...b1, hcur: b1.hcur.set(c, NONE) }
  }

  /// PH.handleEndOfBlock (PH:648-692) + LSPM.endOfBlock (LSPM:327-351).
  /// ResendBlock is only ever produced here, as the reply to some handler's
  /// own end_of_block.
  pure def onEnd(b: BnState, c: str): BnOut = {
    val n = b.hcur.get(c)
    if (n == NONE) { bn: b, out: List() } // "not currently streaming a block": ignored (PH:652-659)
    else {
      val b1 = { ...b,
        inflight:
          if (b.inflight.keys().contains(n)) b.inflight.setBy(n, q => { ...q, ended: true })
          else b.inflight,
        activeResend: mapRemove(b.activeResend, Set(n)),
        hcur: b.hcur.set(c, NONE) }
      val r = checkStalled(b1, n)
      val rs = setMin(r.bn.toResend)
      { bn: r.bn,
        out: if (rs != BIG and r.bn.hlive.contains(c)) r.out.append((c, Resend(rs))) else r.out }
    }
  }

  /// LSPM.handlePersisted, success branch (LSPM:586-647), for a block from any
  /// source. `clearObsoleteQueueItems(ack)` is omitted: the clamp in
  /// correctForResendAndStreaming makes `ack` lower than every key of
  /// queueByBlockMap, so that call can never remove anything.
  pure def handlePersisted(b: BnState, n: int): BnOut = {
    val r0 = checkStalled(b, n)
    val b0 = r0.bn
    val lp = b0.lastPersisted
    val b1 = { ...b0,
      persistedAhead: if (n > lp) b0.persistedAhead.union(Set(n)) else b0.persistedAhead,
      toResend: b0.toResend.exclude(Set(n)) }
    if (n <= lp) { bn: b1, out: r0.out }
    else {
      // pruneStaleResendEntries (LSPM:1062-1086): the gap is "owned by backfill"
      val b2 = { ...b1, toResend: b1.toResend.filter(k => k > n - STALE_RESEND) }
      // correctForResendAndStreaming (LSPM:715-728). Only blocks still in
      // queueByBlockMap / resend tracking clamp the ack; blocks already handed to
      // verification, and gaps the manager forgot, do not.
      val gap = min(min(setMin(b2.inflight.keys()), setMin(b2.activeResend.keys())),
                    setMin(b2.toResend))
      val ack = if (gap <= n) gap - 1 else n
      val doAck = ack >= 0 and ack > lp
      val b3 = if (doAck) { ...b2, lastPersisted: ack } else b2
      val forgetThrough = max(b3.lastPersisted, n - STALE_RESEND)
      val b4 = { ...b3,
        persistedAhead: b3.persistedAhead.filter(k => k > forgetThrough),
        nextUnstreamed: max(b3.nextUnstreamed, n + 1) } // ensureNextGreaterThanPersisted(n)
      { bn: b4,
        // cumulative ack broadcast to EVERY handler (LSPM:628-632)
        out: if (doAck) b4.hlive.fold(r0.out, (l, c) => l.append((c, Ack(ack)))) else r0.out }
    }
  }

  /// LSPM.endAllHandlersAndClearTracking (LSPM:673-700).
  pure def endAll(b: BnState, n: int, code: str): BnOut =
    { bn: { ...b,
        nextUnstreamed: n,
        inflight: Map(),
        toResend: Set(),
        activeResend: Map(),
        hlive: Set(),
        hcur: b.hcur.keys().mapBy(c => NONE) },
      out: b.hlive.fold(List(), (l, c) =>
        l.append((c, EndOfStream({ code: code, block: b.lastPersisted })))) }

  /// Forwarder block choice: sticky on the current block while its queue exists,
  /// else the lowest queued block (LSPM:1609-1630).
  pure def fwdPick(b: BnState): int =
    if (b.inflight.keys().contains(b.fwdCur)) b.fwdCur
    else if (b.inflight.keys().size() == 0) NONE
    else setMin(b.inflight.keys())

  pure def fwdEnabled(b: BnState): bool = {
    val k = fwdPick(b)
    k != NONE and (b.inflight.get(k).ended or k != b.fwdCur)
  }

  /// OrderingRules.waitsForOrder negated (firstOrderedBlock = 0): a result waits
  /// iff lastVerified >= 0 and n > lastVerified + 1.
  pure def orderOk(b: BnState, n: int): bool =
    if (b.lastVerified < 0) (VERIFY_RACE_AT_START or n == setMin(b.forwarded.keys()))
    else n <= b.lastVerified + 1

  /// SessionResultHandler.handleResult + ResultOrderingManager.checkValidNextExpectedBlock:
  /// lastVerified advances when verification succeeds, before persistence reports.
  pure def advanceVerified(lv: int, n: int): int =
    if (lv < 0) n else if (n > lv) lv + 1 else lv

  pure def bnAfterRestart(b: BnState): BnState =
    // LSPM.initializeBlockNumbers (LSPM:905-934): the watermark is the END of the
    // last stored range, whatever holes lie below it.
    { ...b,
      up: true,
      lastPersisted: setMax(b.stored),
      nextUnstreamed: setMax(b.stored) + 1,
      lastVerified: setMax(b.stored) }

  pure def bnVolatileCleared(b: BnState): BnState =
    { ...b,
      up: false,
      inflight: Map(),
      fwdCur: NONE,
      forwarded: Map(),
      verified: Set(),
      toResend: Set(),
      activeResend: Map(),
      persistedAhead: Set(),
      hlive: Set(),
      hcur: b.hcur.keys().mapBy(c => NONE) }

  // ============================================================ CN pure logic

  pure def unacked(s: CnState): int = s.buf.filter(n => n > s.acked).size()

  pure def cnBackpressured(s: CnState): bool = BACKPRESSURE and unacked(s) >= BUFFER_MAX

  pure def cnDisconnected(s: CnState): CnState =
    { ...s, bn: "", cursor: NONE, cur: NONE, hdrSent: false }

  /// ConnectionWorkerLoopTask.switchBlockIfNeeded (BNSC:1174-1224).
  pure def cnSwitch(s: CnState): CnOut = {
    val want = if (s.cursor == NONE) s.opened else s.cursor
    val s1 = { ...s, cursor: want }
    if (want == NONE or s1.cur == want) { cn: s1, close: false }
    else if (s1.buf.contains(want)) { cn: { ...s1, cur: want, hdrSent: false }, close: false }
    // wanted block older than the buffer -> EndStream(TOO_FAR_BEHIND) (BNSC:1199-1206)
    else if (s1.buf.size() > 0 and want < setMin(s1.buf)) { cn: s1, close: true }
    // wanted block not (yet) in the buffer: worker idles on block == null
    else { cn: { ...s1, cur: NONE, hdrSent: false }, close: false }
  }

  /// BNSC.onNext dispatch (BNSC:204-494). `acknowledgeBlock` takes the number
  /// verbatim (BBS:531-550): no check against what this CN produced, and
  /// block_root_hash is never read.
  pure def cnOnResp(s: CnState, r: Resp): CnOut =
    match r {
      | Ack(n) =>
        { cn: { ...s,
            acked: max(s.acked, n),
            cursor: if (n > s.opened or n > s.cursor) max(s.cursor, n + 1) else s.cursor },
          close: false }
      | Skip(n) =>
        // honoured only if it names the block the cursor is on (BNSC:383-401)
        { cn: if (n == s.cursor) { ...s, cursor: n + 1 } else s, close: false }
      | Resend(n) =>
        // unconditional rewind if buffered, else close (BNSC:410-433)
        if (s.buf.contains(n)) { cn: { ...s, cursor: n }, close: false }
        else { cn: s, close: true }
      | Behind(n) =>
        if (s.buf.contains(n + 1)) { cn: { ...s, cursor: n + 1 }, close: false }
        else { cn: s, close: true }
      | EndOfStream(e) =>
        // EndOfStream.block_number is fed into the ack watermark for every code (BNSC:341)
        { cn: { ...s, acked: max(s.acked, e.block) }, close: true }
    }

  /// BBS.pruneBuffer (BBS:900-992).
  pure def cnPruned(s: CnState): Set[int] = {
    val thr = if (s.acked < 0) -1 else min(setMax(s.buf), s.acked) - ACK_RETAIN + 1
    val excess = s.buf.size() - BUFFER_MAX
    s.buf.filter(n => {
      val isAcked = n <= s.acked
      val over = s.buf.filter(m => m < n).size() < excess
      not((isAcked and (over or n < thr)) or (not(isAcked) and not(BACKPRESSURE) and over))
    })
  }

  pure def cnWorkerEnabled(s: CnState): bool = and {
    s.bn != "",
    or {
      cnSwitch(s).close,
      cnSwitch(s).cn != s,
      s.cur != NONE and not(s.hdrSent),
      s.cur != NONE and s.hdrSent and s.cur <= s.closed,
    }
  }

  // ---------------------------------------------------------------------- state

  var cns: str -> CnState
  var bns: str -> BnState
  /// request channel of each CN's current connection (FIFO)
  var reqs: str -> List[Req]
  /// response channel of each CN's current connection (FIFO)
  var resps: str -> List[Resp]
  var faults: int

  pure val cnInit: CnState =
    if (ESTABLISHED)
      { opened: 0, closed: 0, buf: Set(0), acked: 0,
        bn: "", cursor: NONE, cur: NONE, hdrSent: false }
    else
      { opened: NONE, closed: NONE, buf: Set(), acked: NONE,
        bn: "", cursor: NONE, cur: NONE, hdrSent: false }

  val bnInit: BnState =
    { up: true,
      stored: if (ESTABLISHED) Set(0) else Set(),
      lastPersisted: if (ESTABLISHED) 0 else NONE,
      nextUnstreamed: if (ESTABLISHED) 1 else 0,
      lastVerified: if (ESTABLISHED) 0 else NONE,
      inflight: Map(), fwdCur: NONE, forwarded: Map(), verified: Set(),
      toResend: Set(), activeResend: Map(), persistedAhead: Set(),
      hlive: Set(), hcur: CNS.mapBy(c => NONE) }

  action init = all {
    cns' = CNS.mapBy(c => cnInit),
    bns' = BNS.mapBy(b => bnInit),
    reqs' = CNS.mapBy(c => List()),
    resps' = CNS.mapBy(c => List()),
    faults' = 0,
  }

  def deliver(rs: str -> List[Resp], out: List[(str, Resp)]): str -> List[Resp] =
    out.foldl(rs, (m, e) => m.setBy(e._1, l => l.append(e._2)))

  /// Commit a CN-side transition. `close` tears the connection down on both sides.
  action commitCn(c: str, s: CnState, close: bool, rq: List[Req], rp: List[Resp], df: int): bool = all {
    cns' = cns.set(c, if (close) cnDisconnected(s) else s),
    bns' = if (close and s.bn != "")
             bns.setBy(s.bn, b => if (b.up) handlerGone(b, c) else b)
           else bns,
    reqs' = reqs.set(c, if (close) List() else rq),
    resps' = resps.set(c, if (close) List() else rp),
    faults' = faults + df,
  }

  /// Commit a BN-side transition and deliver its responses.
  action commitBn(bid: str, r: BnOut, df: int): bool = all {
    bns' = bns.set(bid, r.bn),
    resps' = deliver(resps, r.out),
    cns' = cns,
    reqs' = reqs,
    faults' = faults + df,
  }

  // ================================================================ CN actions

  /// BlockStreamManagerImpl opens the next block (BBS.openBlock). In GRPC mode
  /// HandleWorkflow.handleRound parks in ensureNewBlocksPermitted when saturated.
  action cnOpen(c: str): bool = {
    val s = cns.get(c)
    all {
      s.opened < MAX_BLOCK,
      s.opened == s.closed,
      not(cnBackpressured(s)),
      commitCn(c, { ...s, opened: s.opened + 1, buf: s.buf.union(Set(s.opened + 1)) },
               false, reqs.get(c), resps.get(c), 0),
    }
  }

  /// Proof written, BBS.closeBlock.
  action cnCloseBlock(c: str): bool = {
    val s = cns.get(c)
    all {
      s.closed < s.opened,
      commitCn(c, { ...s, closed: s.opened }, false, reqs.get(c), resps.get(c), 0),
    }
  }

  /// Buffer worker tick (BBS.pruneBuffer).
  action cnPrune(c: str): bool = {
    val s = cns.get(c)
    all {
      cnPruned(s) != s.buf,
      commitCn(c, { ...s, buf: cnPruned(s) }, false, reqs.get(c), resps.get(c), 0),
    }
  }

  /// MGR.tryUpdateNewStreamingConnection. `fresh` = the serverStatus probe is
  /// younger than wantedBlockExpirationMillis, so the stream starts at the BN's
  /// next_expected_block (= nextUnstreamed); otherwise at the latest produced block.
  /// A BN whose wanted block is below the CN buffer is never selected (MGR:1357-1408).
  action cnConnect(c: str, bid: str, fresh: bool): bool = {
    val s = cns.get(c)
    val b = bns.get(bid)
    all {
      s.bn == "",
      b.up,
      s.opened == NONE or s.buf.size() == 0 or b.nextUnstreamed >= setMin(s.buf),
      cns' = cns.set(c, { ...s, bn: bid, cursor: if (fresh) b.nextUnstreamed else NONE,
                          cur: NONE, hdrSent: false }),
      bns' = bns.set(bid, { ...b, hlive: b.hlive.union(Set(c)), hcur: b.hcur.set(c, NONE) }),
      reqs' = reqs.set(c, List()),
      resps' = resps.set(c, List()),
      faults' = faults,
    }
  }

  action cnWorkerSwitch(c: str): bool = {
    val s = cns.get(c)
    val r = cnSwitch(s)
    all {
      s.bn != "",
      r.close or r.cn != s,
      commitCn(c, r.cn, r.close, reqs.get(c), resps.get(c), 0),
    }
  }

  /// First request of a block (header). May be sent while the block is still open.
  /// doWork re-reads the cursor only at the top of each iteration (BNSC:681) and
  /// after BlockEnd (BNSC:954), so a response that moves the cursor races with the
  /// send of the block already loaded: both orders are allowed here. The mid-block
  /// abandon (cursor moved, next iteration switches without sending BlockEnd) is
  /// `cnWorkerSwitch` with `hdrSent` true; the BN side is PH:558-566 in `onHeader`.
  action cnSendHeader(c: str): bool = {
    val s = cns.get(c)
    all {
      s.bn != "",
      s.cur != NONE,
      not(s.hdrSent),
      reqs.get(c).length() < CHAN_MAX,
      commitCn(c, { ...s, hdrSent: true }, false,
               reqs.get(c).append(Header(s.cur)), resps.get(c), 0),
    }
  }

  /// Remaining items + proof + BlockEnd, then maybeAdvanceBlock (BNSC:911-956).
  action cnSendEnd(c: str): bool = {
    val s = cns.get(c)
    val s1 = { ...s, cursor: if (s.cursor == s.cur) s.cur + 1 else s.cursor }
    val r = cnSwitch(s1)
    all {
      s.bn != "",
      s.cur != NONE,
      s.hdrSent,
      s.cur <= s.closed,
      reqs.get(c).length() < CHAN_MAX,
      commitCn(c, r.cn, r.close, reqs.get(c).append(End(s.cur)), resps.get(c), 0),
    }
  }

  action cnRecv(c: str): bool = {
    val s = cns.get(c)
    all {
      s.bn != "",
      resps.get(c).length() > 0,
      val r = cnOnResp(s, resps.get(c).head())
      commitCn(c, r.cn, r.close, reqs.get(c), resps.get(c).tail(), 0),
    }
  }

  /// Any connection loss or CN-initiated switch (timeouts, cool-down logic,
  /// buffer-saturation switch, periodic reset, network fault).
  action cnDisconnect(c: str): bool = {
    val s = cns.get(c)
    all {
      FAULTS.contains("disconnect"),
      faults < MAX_FAULTS,
      s.bn != "",
      commitCn(c, s, true, List(), List(), 1),
    }
  }

  /// CN process crash + restart. Optimistic: the buffer snapshot holds every
  /// closed unacked block (BBS.persistBufferImpl / loadBufferFromDisk); the ack
  /// watermark is in-memory only and restarts at -1.
  action cnCrash(c: str): bool = {
    val s = cns.get(c)
    all {
      FAULTS.contains("cnCrash"),
      faults < MAX_FAULTS,
      s.opened == s.closed,
      commitCn(c, { ...s, buf: s.buf.filter(n => n > s.acked and n <= s.closed), acked: NONE },
               true, List(), List(), 1),
    }
  }

  // ================================================================ BN actions

  /// PublisherHandler.onNext for the next queued request of CN `c`.
  action bnRecv(bid: str, c: str): bool = {
    val b = bns.get(bid)
    all {
      b.up,
      cns.get(c).bn == bid,
      reqs.get(c).length() > 0,
      val rq = reqs.get(c).head()
      val r = if (not(b.hlive.contains(c))) { bn: b, out: List() } // handler already shut down
              else match rq {
                | Header(n) => onHeader(b, c, n)
                | End(n) => onEnd(b, c)
              }
      all {
        bns' = bns.set(bid, r.bn),
        resps' = deliver(resps, r.out),
        reqs' = reqs.set(c, reqs.get(c).tail()),
        cns' = cns,
        faults' = faults,
      },
    }
  }

  /// MessagingForwarderTask: one block at a time, head-of-line (LSPM:1517-1630).
  action bnForward(bid: str): bool = {
    val b = bns.get(bid)
    val k = fwdPick(b)
    all {
      b.up,
      fwdEnabled(b),
      commitBn(bid,
        { bn: if (b.inflight.get(k).ended)
                { ...b, fwdCur: k,
                  inflight: mapRemove(b.inflight, Set(k)),
                  forwarded: b.forwarded.put(k, b.inflight.get(k).owner) }
              else { ...b, fwdCur: k },
          out: List() }, 0),
    }
  }

  action bnVerifyOk(bid: str, n: int): bool = {
    val b = bns.get(bid)
    all {
      b.up,
      b.forwarded.keys().contains(n),
      orderOk(b, n),
      commitBn(bid,
        { bn: { ...b,
            forwarded: mapRemove(b.forwarded, Set(n)),
            verified: b.verified.union(Set(n)),
            lastVerified: advanceVerified(b.lastVerified, n) },
          out: List() }, 0),
    }
  }

  /// LSPM.handleVerification for a failed PUBLISHER block (LSPM:478-561, 1791-1838).
  /// kind "verifyResend"  = UNABLE_TO_PARSE / MISSING_* / UNSUPPORTED_STREAM_FORMAT / CANCELLED
  ///      "badProof"      = BAD_BLOCK_PROOF (resend + end the supplier)
  ///      "verifyEndAll"  = MISSING_VERIFICATION_DATA / UNKNOWN_ERROR / UNSUPPORTED_* (end all)
  action bnVerifyFail(bid: str, n: int, kind: str): bool = {
    val b = bns.get(bid)
    val b0 = { ...b, forwarded: mapRemove(b.forwarded, Set(n)) }
    val handled = n > b.lastPersisted and n < b.nextUnstreamed
    all {
      b.up,
      FAULTS.contains(kind),
      faults < MAX_FAULTS,
      b.forwarded.keys().contains(n),
      val r =
        if (not(handled)) { bn: b0, out: List() }
        else if (kind == "verifyResend") { bn: scheduleResend(b0, n), out: List() }
        else if (kind == "badProof") {
          val sup = b.forwarded.get(n)
          val b1 = scheduleResend(b0, n)
          if (b1.hlive.contains(sup))
            { bn: handlerGone(b1, sup),
              out: List((sup, EndOfStream({ code: "BAD_BLOCK_PROOF", block: b.lastPersisted }))) }
          else { bn: b1, out: List() }
        }
        else endAll(b0, n, "ERROR")
      commitBn(bid, r, 1),
    }
  }

  /// PersistedNotification(succeeded) for the lowest verified block.
  action bnPersistOk(bid: str): bool = {
    val b = bns.get(bid)
    val n = setMin(b.verified)
    all {
      b.up,
      b.verified.size() > 0,
      commitBn(bid,
        handlePersisted({ ...b, verified: b.verified.exclude(Set(n)), stored: b.stored.union(Set(n)) }, n),
        0),
    }
  }

  /// PersistedNotification(!succeeded, PUBLISHER) from any storage plugin (LSPM:648-651).
  action bnPersistFail(bid: str): bool = {
    val b = bns.get(bid)
    val n = setMin(b.verified)
    all {
      b.up,
      FAULTS.contains("persistFail"),
      faults < MAX_FAULTS,
      b.verified.size() > 0,
      commitBn(bid, endAll({ ...b, verified: b.verified.exclude(Set(n)) }, n, "PERSISTENCE_FAILED"), 1),
    }
  }

  /// Backfill from a peer BN (verification.allSourcesRequireOrdering = true).
  action bnBackfill(bid: str, n: int): bool = {
    val b = bns.get(bid)
    all {
      BACKFILL,
      b.up,
      not(b.stored.contains(n)),
      BNS.exists(o => o != bid and bns.get(o).stored.contains(n)),
      orderOk(b, n),
      commitBn(bid,
        handlePersisted({ ...b, stored: b.stored.union(Set(n)),
                          lastVerified: advanceVerified(b.lastVerified, n) }, n),
        0),
    }
  }

  /// BN process crash: every in-memory structure is lost; connected CNs see the
  /// connection drop. Stored blocks survive (page-cache loss is not modelled).
  action bnCrash(bid: str): bool = {
    val b = bns.get(bid)
    all {
      FAULTS.contains("bnCrash"),
      faults < MAX_FAULTS,
      b.up,
      bns' = bns.set(bid, bnVolatileCleared(b)),
      cns' = cns.keys().mapBy(c => if (cns.get(c).bn == bid) cnDisconnected(cns.get(c)) else cns.get(c)),
      reqs' = reqs.keys().mapBy(c => if (cns.get(c).bn == bid) List() else reqs.get(c)),
      resps' = resps.keys().mapBy(c => if (cns.get(c).bn == bid) List() else resps.get(c)),
      faults' = faults + 1,
    }
  }

  action bnRestart(bid: str): bool = {
    val b = bns.get(bid)
    all {
      not(b.up),
      commitBn(bid, { bn: bnAfterRestart(b), out: List() }, 0),
    }
  }

  // ----------------------------------------------------------------------- step

  action cnStep(c: str): bool = any {
    cnOpen(c),
    cnCloseBlock(c),
    cnPrune(c),
    cnWorkerSwitch(c),
    cnSendHeader(c),
    cnSendEnd(c),
    cnRecv(c),
    cnDisconnect(c),
    cnCrash(c),
    nondet bid = oneOf(BNS)
    nondet fresh = oneOf(Set(true, false))
    cnConnect(c, bid, fresh),
  }

  action bnStep(bid: str): bool = any {
    nondet c = oneOf(CNS)
    bnRecv(bid, c),
    bnForward(bid),
    bnPersistOk(bid),
    bnPersistFail(bid),
    bnCrash(bid),
    bnRestart(bid),
    nondet n = oneOf(0.to(MAX_BLOCK))
    any {
      bnVerifyOk(bid, n),
      bnBackfill(bid, n),
      nondet kind = oneOf(Set("verifyResend", "badProof", "verifyEndAll"))
      bnVerifyFail(bid, n, kind),
    },
  }

  action step = any {
    nondet c = oneOf(CNS)
    cnStep(c),
    nondet bid = oneOf(BNS)
    bnStep(bid),
  }

  // ============================================================ SAFETY INVARIANTS

  /// I-ACK (proto block_stream_publish_service.proto "all blocks <= N acknowledged"):
  /// the BN ack watermark never passes a block the BN does not store.
  val AckSound = BNS.forall(b =>
    0.to(bns.get(b).lastPersisted).forall(n => bns.get(b).stored.contains(n)))

  /// The blocks a BN stores form a gap-free prefix.
  val StoredContiguous = BNS.forall(b =>
    0.to(setMax(bns.get(b).stored)).forall(n => bns.get(b).stored.contains(n)))

  /// A CN's ack watermark only covers blocks that some BN really stores.
  val CnAckTruthful = CNS.forall(c =>
    0.to(cns.get(c).acked).forall(n => BNS.exists(b => bns.get(b).stored.contains(n))))

  /// Custody: every block the network has closed is stored on some BN or is still
  /// in some CN's streaming buffer. (With BACKPRESSURE = false the code relies on
  /// the CN block files instead, which the streaming client cannot read back.)
  val NoBlockLost = {
    val tip = CNS.fold(-1, (a, c) => max(a, cns.get(c).closed))
    0.to(tip).forall(n => or {
      BNS.exists(b => bns.get(b).stored.contains(n)),
      CNS.exists(c => cns.get(c).buf.contains(n)),
    })
  }

  /// "next unstreamed must always be strictly greater" than the ack watermark
  /// (comment at LSPM:906-909) once the first header has been evaluated.
  val WatermarkOrder = BNS.forall(b =>
    bns.get(b).lastPersisted <= bns.get(b).nextUnstreamed)

  /// Resend bookkeeping never refers to an acknowledged block.
  val ResendAboveAck = BNS.forall(b =>
    bns.get(b).toResend.forall(n => n > bns.get(b).lastPersisted))

  /// Every block a handler believes it is streaming is, if still queued, queued for
  /// that handler. (The code never checks ownership in blockIsEnding / endOfBlock.)
  val HandlerOwnsItsBlock = BNS.forall(b => CNS.forall(c => {
    val n = bns.get(b).hcur.get(c)
    n == NONE or not(bns.get(b).inflight.keys().contains(n))
      or bns.get(b).inflight.get(n).owner == c
  }))

  /// No orphan ACCEPT: every queued block that has not ended has a live handler
  /// working on it. An orphan would block the head-of-line forwarder for good.
  val NoOrphanInFlight = BNS.forall(b =>
    bns.get(b).inflight.keys().forall(k => {
      val q = bns.get(b).inflight.get(k)
      q.ended or (bns.get(b).hlive.contains(q.owner) and bns.get(b).hcur.get(q.owner) == k)
    }))

  /// With back pressure on, a CN never drops a block it has no ack for.
  val BackpressureKeepsUnacked = BACKPRESSURE implies CNS.forall(c =>
    (cns.get(c).acked + 1).to(cns.get(c).closed).forall(n =>
      cns.get(c).buf.contains(n) or cns.get(c).acked == NONE))

  // ====================================================== DEADLOCK / LIVENESS

  def cnCanConnect(s: CnState): bool =
    BNS.exists(b => bns.get(b).up and
      (s.opened == NONE or s.buf.size() == 0 or bns.get(b).nextUnstreamed >= setMin(s.buf)))

  /// The BN has no enabled internal step: nothing to forward, nothing verified
  /// awaiting persistence, and any block still in verification is waiting for
  /// its predecessor (OrderingRules).
  def bnQuiet(b: BnState): bool = and {
    b.up,
    b.forwarded.keys().forall(n => not(orderOk(b, n))),
    b.verified.size() == 0,
    not(fwdEnabled(b)),
  }

  /// Network-wide halt that the protocol cannot leave on its own: every CN is
  /// parked by back pressure, has nothing left to send and nothing left to read,
  /// every BN has finished all its work, and there are still unacknowledged
  /// blocks. Only an outside event (a fault, an operator, a reconnect that happens
  /// to offer the right header) can make progress from here.
  val BackpressureDeadlock = and {
    CNS.forall(c => {
      val s = cns.get(c)
      and {
        cnBackpressured(s),
        s.opened == s.closed,
        cnPruned(s) == s.buf,
        or {
          s.bn != "" and reqs.get(c).length() == 0 and resps.get(c).length() == 0
            and not(cnWorkerEnabled(s)),
          s.bn == "" and not(cnCanConnect(s)),
        },
      }
    }),
    BNS.forall(b => bnQuiet(bns.get(b))),
  }

  val NoBackpressureDeadlock = not(BackpressureDeadlock)

  /// The sharper form: the halt above AND a reconnect cannot help, because the
  /// only block the BN is waiting for is one no CN will offer a header for
  /// (a new stream starts at next_expected_block or at the latest produced
  /// block, never at a block the BN has scheduled for resend).
  val ResendStarvation = and {
    BackpressureDeadlock,
    BNS.exists(b => and {
      bns.get(b).toResend.size() > 0,
      CNS.forall(c => and {
        not(bns.get(b).toResend.contains(cns.get(c).opened)),
        bns.get(b).nextUnstreamed > cns.get(c).opened,
      }),
    }),
  }

  val NoResendStarvation = not(ResendStarvation)

  /// Witness target: everything produced, stored on every BN and acknowledged to
  /// every CN. Check reachability with `--invariant=NotAllDone` (a violation is
  /// the witness).
  val AllDone = and {
    CNS.forall(c => cns.get(c).closed == MAX_BLOCK and cns.get(c).acked == MAX_BLOCK),
    BNS.forall(b => bns.get(b).lastPersisted == MAX_BLOCK),
  }
  val NotAllDone = not(AllDone)

  /// Witness target: a SkipBlock was produced by the multi-publisher race and a
  /// ResendBlock is in flight (shows the interesting interleavings are reachable).
  val ResendInFlight = CNS.exists(c =>
    resps.get(c).select(r => match r { | Resend(n) => true | _ => false }).length() > 0)
  val NoResendInFlight = not(ResendInFlight)

  /// Liveness (needs a fairness-aware checker; not checked by `quint run`):
  /// with weak fairness on `step` and finitely many faults, every block is
  /// eventually acknowledged everywhere.
  temporal EventuallyAllDone = eventually(AllDone)

  /// Liveness, per block: once a CN has closed block n, some BN eventually stores it.
  temporal EveryClosedBlockStored = always(
    CNS.forall(c => 0.to(cns.get(c).closed).forall(n =>
      eventually(BNS.exists(b => bns.get(b).stored.contains(n))))))
}

// =============================================================== INSTANCES

/// Brand-new empty BN, 2 CNs -> 1 BN, back pressure on, no fault actions at all.
module nofault_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 4, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 0, FAULTS = Set(), BACKFILL = false, VERIFY_RACE_AT_START = false, ESTABLISHED = false
  ).*
}

/// Same, but with the documented verification start-up race enabled.
module startrace_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 4, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 0, FAULTS = Set(), BACKFILL = false, VERIFY_RACE_AT_START = true, ESTABLISHED = false
  ).*
}

/// 2 CNs -> 1 BN with back pressure (BLOCKS + GRPC), all fault kinds, 2 faults.
module bp_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 2, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 2,
    FAULTS = Set("disconnect", "cnCrash", "bnCrash", "verifyResend", "badProof", "verifyEndAll", "persistFail"),
    BACKFILL = false, VERIFY_RACE_AT_START = false, ESTABLISHED = false
  ).*
}

/// Same, default writer mode (unacked blocks are dropped from the buffer when full).
module fg_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 2, ACK_RETAIN = 1, BACKPRESSURE = false,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 2,
    FAULTS = Set("disconnect", "cnCrash", "bnCrash", "verifyResend", "badProof", "verifyEndAll", "persistFail"),
    BACKFILL = false, VERIFY_RACE_AT_START = false, ESTABLISHED = false
  ).*
}

/// 2 CNs, 2 BNs, back pressure, connection faults + BN crash + backfill.
module bp_2cn_2bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1", "bn2"),
    MAX_BLOCK = 4, BUFFER_MAX = 2, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 2,
    FAULTS = Set("disconnect", "bnCrash", "verifyResend", "persistFail"),
    BACKFILL = true, VERIFY_RACE_AT_START = false, ESTABLISHED = false
  ).*
}


/// Established network (block 0 stored and acked everywhere), back pressure on,
/// NO fault actions: only interleavings, slow publishers and reconnects.
module est_nofault_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 0, FAULTS = Set(), BACKFILL = false,
    VERIFY_RACE_AT_START = false, ESTABLISHED = true
  ).*
}

/// Established network, default writer mode (no back pressure), no fault actions.
module est_nofault_fg_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = false,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 0, FAULTS = Set(), BACKFILL = false,
    VERIFY_RACE_AT_START = false, ESTABLISHED = true
  ).*
}

/// Established network, back pressure on, one fault of each single kind is
/// selected with --main; these are used to attribute violations to a fault.
module est_persistfail_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 1, FAULTS = Set("persistFail"), BACKFILL = false,
    VERIFY_RACE_AT_START = false, ESTABLISHED = true
  ).*
}
module est_bncrash_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 1, FAULTS = Set("bnCrash"), BACKFILL = false,
    VERIFY_RACE_AT_START = false, ESTABLISHED = true
  ).*
}
module est_cncrash_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 1, FAULTS = Set("cnCrash"), BACKFILL = false,
    VERIFY_RACE_AT_START = false, ESTABLISHED = true
  ).*
}
module est_disconnect_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 2, FAULTS = Set("disconnect"), BACKFILL = false,
    VERIFY_RACE_AT_START = false, ESTABLISHED = true
  ).*
}
module est_verifyfail_2cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 1, FAULTS = Set("verifyResend", "badProof", "verifyEndAll"), BACKFILL = false,
    VERIFY_RACE_AT_START = false, ESTABLISHED = true
  ).*
}
/// One CN, one BN, established, no faults: the degenerate single-publisher case.
module est_nofault_1cn_1bn {
  import BlockStreamPublish(
    CNS = Set("cn1"), BNS = Set("bn1"),
    MAX_BLOCK = 5, BUFFER_MAX = 3, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 2,
    MAX_FAULTS = 0, FAULTS = Set(), BACKFILL = false,
    VERIFY_RACE_AT_START = false, ESTABLISHED = true
  ).*
}

// ================================================================== TESTS
//
// Deterministic scenarios (`quint test --main=tests`). Each one is a regression
// scenario taken from the audit; the ones ending in `expect(not(...))` pin a
// behaviour of the CURRENT code that violates the stated invariant. When the
// code is fixed, the model is updated and the expectation flips.

module tests {
  import BlockStreamPublish(
    CNS = Set("cn1", "cn2"), BNS = Set("bn1"),
    MAX_BLOCK = 6, BUFFER_MAX = 2, ACK_RETAIN = 1, BACKPRESSURE = true,
    SKIP_WINDOW = 1, STALL_K = 1, STALE_RESEND = 3, CHAN_MAX = 3,
    MAX_FAULTS = 3,
    FAULTS = Set("disconnect", "cnCrash", "bnCrash", "verifyResend", "badProof", "verifyEndAll", "persistFail"),
    BACKFILL = false, VERIFY_RACE_AT_START = false, ESTABLISHED = false
  ).*

  /// cn streams one whole block n on its current connection and the BN takes it in.
  run sendBlock(c: str, n: int): bool =
    cnOpen(c).then(cnWorkerSwitch(c)).then(cnSendHeader(c)).then(cnCloseBlock(c))
      .then(cnSendEnd(c)).then(bnRecv("bn1", c)).then(bnRecv("bn1", c))

  /// Happy path, one publisher: block 0 is accepted, verified, persisted, acked.
  run happyPathTest =
    init.then(cnConnect("cn1", "bn1", true))
      .then(sendBlock("cn1", 0))
      .then(bnForward("bn1")).then(bnVerifyOk("bn1", 0)).then(bnPersistOk("bn1"))
      .then(cnRecv("cn1"))
      .expect(cns.get("cn1").acked == 0 and bns.get("bn1").stored == Set(0)
              and AckSound and CnAckTruthful and NoBlockLost)

  /// Two publishers race for block 0: first header wins, the other gets
  /// SkipBlock(0) and still receives the broadcast acknowledgement.
  run multiPublisherSkipTest =
    init.then(cnConnect("cn1", "bn1", true)).then(cnConnect("cn2", "bn1", true))
      .then(cnOpen("cn1")).then(cnOpen("cn2"))
      .then(cnWorkerSwitch("cn1")).then(cnWorkerSwitch("cn2"))
      .then(cnSendHeader("cn1")).then(cnSendHeader("cn2"))
      .then(bnRecv("bn1", "cn1")).then(bnRecv("bn1", "cn2"))
      .expect(bns.get("bn1").inflight.get(0).owner == "cn1"
              and resps.get("cn2") == List(Skip(0)))
      .then(cnRecv("cn2"))
      .expect(cns.get("cn2").cursor == 1)
      .then(cnCloseBlock("cn1")).then(cnSendEnd("cn1")).then(bnRecv("bn1", "cn1"))
      .then(bnForward("bn1")).then(bnVerifyOk("bn1", 0)).then(bnPersistOk("bn1"))
      .then(cnRecv("cn1")).then(cnRecv("cn2"))
      .expect(cns.get("cn1").acked == 0 and cns.get("cn2").acked == 0 and AckSound)

  /// AUDIT REGRESSION (current behaviour, violates AckSound):
  /// block 0 is verified, its persistence fails (endAllHandlersAndClearTracking
  /// forgets it), block 1 was already verified and persists -> Ack(1) is
  /// computed with no known gap, although block 0 is not stored.
  run persistFailureAckGapTest =
    init.then(cnConnect("cn1", "bn1", true))
      .then(sendBlock("cn1", 0)).then(sendBlock("cn1", 1))
      .then(bnForward("bn1")).then(bnForward("bn1"))
      .then(bnVerifyOk("bn1", 0)).then(bnVerifyOk("bn1", 1))
      .then(bnPersistFail("bn1"))
      .then(bnPersistOk("bn1"))
      .expect(bns.get("bn1").lastPersisted == 1
              and not(bns.get("bn1").stored.contains(0))
              and not(AckSound))

  /// AUDIT REGRESSION (current behaviour, violates NoResendStarvation):
  /// both CNs are parked by back pressure with everything sent; the BN then
  /// schedules a resend (retriable verification failure, e.g. CANCELLED after a
  /// session eviction). ResendBlock is only ever sent as the reply to an
  /// end_of_block, and no CN has anything left to end.
  run resendStarvationTest =
    init.then(cnConnect("cn1", "bn1", true)).then(cnConnect("cn2", "bn1", true))
      // block 0: cn1 wins it, cn2 is skipped, it is stored and acknowledged to both
      .then(sendBlock("cn1", 0)).then(sendBlock("cn2", 0)).then(cnRecv("cn2"))
      .then(bnForward("bn1")).then(bnVerifyOk("bn1", 0)).then(bnPersistOk("bn1"))
      .then(cnRecv("cn1")).then(cnRecv("cn2"))
      // blocks 1 and 2: same pattern, but nothing is acknowledged yet
      .then(sendBlock("cn1", 1)).then(sendBlock("cn2", 1)).then(cnRecv("cn2"))
      .then(sendBlock("cn1", 2)).then(sendBlock("cn2", 2)).then(cnRecv("cn2"))
      .then(cnPrune("cn1")).then(cnPrune("cn2"))
      .expect(cnBackpressured(cns.get("cn1")) and cnBackpressured(cns.get("cn2")))
      .then(bnForward("bn1")).then(bnForward("bn1"))
      // block 1 fails verification with a retriable error; block 2 waits for it
      .then(bnVerifyFail("bn1", 1, "verifyResend"))
      .expect(bns.get("bn1").toResend == Set(1) and ResendStarvation)
}
