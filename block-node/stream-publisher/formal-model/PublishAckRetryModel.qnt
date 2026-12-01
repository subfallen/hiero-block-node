// SPDX-License-Identifier: Apache-2.0
//
// Focused Quint pilot model for `publishBlockStream` acknowledgements and publisher retries.
// Scope (issue hiero-ledger/hiero-block-node#4156):
//   - One established Block Node (contiguous stored prefix 0..BASE_BLOCK; managed live range
//     starts at BASE_BLOCK + 1, e.g. block 9 when BASE_BLOCK = 8).
//   - One or two Publishers (pubA, pubB) with explicit reconnect support.
//   - Clean separation of: header offer, sender completing a block, forwarder handoff to
//     messaging, verification success/failure, storage success/failure, delayed shutdown drain,
//     and publisher observing replies.
//   - Independent protocol-contract properties computed strictly from storage/verification
//     ground truth and per-connection reply logs, never from comparing BN watermarks alone.
//
// Pinned Quint version: 0.33.0
// Source baseline modelled: LiveStreamPublisherManager.java & PublisherHandler.java on main.

module PublishAckRetryModel {

  // =========================================================================
  // Parameters (configured per instance below)
  // =========================================================================

  /// Set of publisher identities, e.g. Set("pubA", "pubB").
  const PUBS: Set[str]
  /// Highest block already verified and stored before the trace starts (established BN).
  /// Live managed range begins at BASE_BLOCK + 1 (default 9 for BASE_BLOCK = 8).
  const BASE_BLOCK: int
  /// Highest block number generated in this bounded scenario.
  const MAX_BLOCK: int
  /// Implementation policy: MaxFutureBlocksBeforeStalled (LiveStreamPublisherManager default 3).
  /// Protocol floor (publish-block-stream.md) is at least 2 block times.
  const STALL_K: int
  /// Implementation policy: duplicateBlockSkipWindow (LiveStreamPublisherManager default 5).
  const SKIP_WINDOW: int
  /// Storage callback ordering assumption:
  ///   true  -> storage reports PersistedNotification in ascending verified block order.
  ///   false -> storage may report PersistedNotification for verified blocks in any order.
  const IN_ORDER_STORAGE: bool
  /// Maximum number of fault actions permitted in a trace.
  const MAX_FAULTS: int
  /// Enabled fault kinds: subset of
  ///   { "disconnect", "persistFail", "badProof", "verifyCancelled", "verifyEndAll" }.
  const FAULTS: Set[str]

  // =========================================================================
  // Types
  // =========================================================================

  type Reply =
    | Ack(int)
    | Skip(int)
    | Resend(int)
    | Behind(int)
    | EndOfStream({ code: str, block: int })

  type PubState = {
    // Current connection ID (-1 when disconnected).
    connId: int,
    // Next block number this publisher intends to offer as a header.
    cursor: int,
    // Block currently being streamed (header sent, end not yet sent), or -1.
    streaming: int,
    // Highest cumulative ACK observed by this publisher.
    acked: int,
    // True once this publisher has observed an EndOfStream on its current connection.
    ended: bool,
  }

  type ConnState = {
    pub: str,
    // Still present in LiveStreamPublisherManager.handlers.
    registered: bool,
    // PublisherHandler.isActive (false after scheduleShutdown on BAD_BLOCK_PROOF).
    active: bool,
    // Delayed shutdown queued on scheduledExecutor (10ms window on TIMEOUT / END_ALL / PERSISTENCE_FAILED).
    pendingDelayedShutdown: bool,
    // Current block being streamed on this handler, or -1.
    currentBlock: int,
    // PublisherHandler.unacknowledgedStreamedBlocks (completed blocks not yet cleared by ACK).
    unackedStreamed: Set[int],
    // Complete ordered log of all replies emitted on this connection's pipeline.
    replies: List[Reply],
    // Index of next reply to be consumed by the publisher.
    readPos: int,
  }

  // =========================================================================
  // State variables
  // =========================================================================

  // --- Independent ground truth (used by contract invariants, never read by BN logic) ---
  /// Blocks whose storage succeeded (established prefix + persisted blocks).
  var stored: Set[int]
  /// Blocks whose verification succeeded (established prefix + verified blocks).
  var verified: Set[int]
  /// Latest connection ID that completed streaming each block (for BAD_BLOCK_PROOF attribution).
  var latestSupplier: int -> int
  /// Highest block number completed (EndOfBlock received) at the time a resend header was accepted.
  var resendStartTip: int -> int
  /// Highest block number for which EndOfBlock has ever been received.
  var highestCompletedTip: int
  /// Ordered list of block numbers as each EndOfBlock completes (records true completion order).
  var completionOrder: List[int]
  /// Highest Ack block number ever emitted to any connection.
  var globalHighestAckSent: int
  /// Contract violation latches (for temporal-style single-step checks).
  var resendOfAckedViolated: bool
  var prematureResendTimeoutViolated: bool
  var wrongSupplierViolated: bool

  // --- Block Node internal state (mirrors LiveStreamPublisherManager.java on main) ---
  var lastPersisted: int
  var nextUnstreamed: int
  var lastVerified: int
  /// Queued blocks in queueByBlockMap (block -> owning connId).
  var queueOwner: int -> int
  /// Blocks in activeStreamHandlerByBlock (block -> owning connId).
  var activeStream: int -> int
  /// Blocks in endBlocksReceived (completed by publisher, waiting for forwarder).
  var endReceived: Set[int]
  /// Blocks in blocksToResend.
  var toResend: Set[int]
  /// Blocks in activeResendBlocks (block -> stored stall reference baseline).
  var activeResend: int -> int
  /// Blocks in persistedAheadOfAck.
  var persistedAhead: Set[int]
  /// Forwarded blocks awaiting verification (in messaging / verification pipeline).
  var forwardedPendingVerify: Set[int]
  /// Verified blocks awaiting storage callback.
  var verifiedPendingPersist: Set[int]

  // --- Connections & Publishers ---
  var nextConnId: int
  var conns: int -> ConnState
  var pubs: str -> PubState
  var faultCount: int

  // =========================================================================
  // Pure helpers
  // =========================================================================

  pure def minOfSet(s: Set[int], fallback: int): int =
    if (s.size() == 0) fallback
    else s.fold(1000000000, (acc, x) => if (x < acc) x else acc)

  pure def maxInt(a: int, b: int): int = if (a > b) a else b

  pure def appendReply(cs: ConnState, r: Reply): ConnState =
    { ...cs, replies: cs.replies.append(r) }

  /// Mirrors LiveStreamPublisherManager.correctForResendAndStreaming(blockNumber).
  pure def correctForResendAndStreaming(
      blockNum: int,
      qKeys: Set[int],
      activeResendKeys: Set[int],
      resendKeys: Set[int]): int = {
    val defVal = blockNum + 1
    val eQueue = minOfSet(qKeys, defVal)
    val eActive = minOfSet(activeResendKeys, defVal)
    val eSched = minOfSet(resendKeys, defVal)
    val eResend = if (eActive < eSched) eActive else eSched
    val eGap = if (eQueue < eResend) eQueue else eResend
    if (eGap <= blockNum) eGap - 1 else blockNum
  }

  /// Mirrors LiveStreamPublisherManager.scheduleResend(blockNumber).
  pure def scheduleResendPure(
      blockNum: int,
      curToResend: Set[int],
      curPersistedAhead: Set[int],
      curLastPersisted: int): Set[int] =
    if (curPersistedAhead.contains(blockNum) or blockNum <= curLastPersisted)
      curToResend.exclude(Set(blockNum))
    else
      curToResend.union(Set(blockNum))

  /// Mirrors PublisherHandler.sendAcknowledgement + LiveStreamPublisherManager.handlePersisted
  /// broadcast to all currently registered handlers (note: does NOT filter out inactive or
  /// pending-delayed-shutdown handlers, matching LiveStreamPublisherManager.java:628).
  pure def broadcastAck(allConns: int -> ConnState, ackNum: int): int -> ConnState =
    allConns.keys().mapBy(cid => {
      val c = allConns.get(cid)
      if (c.registered) {
        val cleared = c.unackedStreamed.filter(b => b > ackNum)
        { ...appendReply(c, Ack(ackNum)), unackedStreamed: cleared }
      } else {
        c
      }
    })

  /// Mirrors LiveStreamPublisherManager.endAllHandlersAndClearTracking:
  /// sends EndOfStream to all registered handlers and schedules delayed shutdown.
  pure def endAllHandlers(allConns: int -> ConnState, code: str, blockNum: int): int -> ConnState =
    allConns.keys().mapBy(cid => {
      val c = allConns.get(cid)
      if (c.registered)
        { ...appendReply(c, EndOfStream({ code: code, block: blockNum })),
          currentBlock: -1,
          pendingDelayedShutdown: true }
      else
        c
    })

  /// Find lowest registered handler ID that still has `blockNum` in unackedStreamed
  /// (mirrors `for (PublisherHandler h : handlers.values())` in ConcurrentSkipListMap order).
  pure def firstRegisteredSupplier(allConns: int -> ConnState, blockNum: int): int = {
    val matches = allConns.keys().filter(cid =>
      allConns.get(cid).registered and allConns.get(cid).unackedStreamed.contains(blockNum)
    )
    if (matches.size() == 0) -1 else minOfSet(matches, 999999)
  }

  /// Mirrors LiveStreamPublisherManager.checkForStalledHandlers(completedBlockNumber).
  /// IMPLEMENTATION POLICY: timeout threshold is STALL_K (MaxFutureBlocksBeforeStalled).
  pure def stalledCandidates(
      completedBlock: int,
      curActiveStream: int -> int,
      curEndReceived: Set[int],
      curActiveResend: int -> int,
      curLastPersisted: int,
      k: int): Set[int] =
    curActiveStream.keys().filter(cand => {
      val isResendLive = curActiveResend.keys().contains(cand) and cand > curLastPersisted
      or {
        // Normal block stall
        completedBlock > cand + k and not(curEndReceived.contains(cand)) and not(isResendLive),
        // Live resend stall: uses activeResend.get(cand) as baseline!
        // On main, activeResend stores lastPersisted instead of the live tip (defect D2 / M3).
        isResendLive and completedBlock > curActiveResend.get(cand) + k,
      }
    })

  // =========================================================================
  // Initialization (established Block Node holding 0..BASE_BLOCK)
  // =========================================================================

  action init = {
    val initRange = 0.to(BASE_BLOCK)
    val pubList =
      if (PUBS == Set("pubA", "pubB")) ["pubA", "pubB"]
      else if (PUBS == Set("pubA")) ["pubA"]
      else PUBS.fold([], (acc, p) => acc.append(p))
    val initConns = 0.to(pubList.length() - 1).mapBy(i => {
      pub: pubList[i],
      registered: true,
      active: true,
      pendingDelayedShutdown: false,
      currentBlock: -1,
      unackedStreamed: Set(),
      replies: [],
      readPos: 0,
    })
    val initPubs = PUBS.mapBy(p => {
      val cid = 0.to(pubList.length() - 1).filter(i => pubList[i] == p)
      val myCid = minOfSet(cid, 0)
      {
        connId: myCid,
        cursor: BASE_BLOCK + 1,
        streaming: -1,
        acked: BASE_BLOCK,
        ended: false,
      }
    })
    all {
      stored' = initRange,
      verified' = initRange,
      latestSupplier' = Map(),
      resendStartTip' = Map(),
      highestCompletedTip' = BASE_BLOCK,
      completionOrder' = [],
      globalHighestAckSent' = BASE_BLOCK,
      resendOfAckedViolated' = false,
      prematureResendTimeoutViolated' = false,
      wrongSupplierViolated' = false,
      lastPersisted' = BASE_BLOCK,
      nextUnstreamed' = BASE_BLOCK + 1,
      lastVerified' = BASE_BLOCK,
      queueOwner' = Map(),
      activeStream' = Map(),
      endReceived' = Set(),
      toResend' = Set(),
      activeResend' = Map(),
      persistedAhead' = Set(),
      forwardedPendingVerify' = Set(),
      verifiedPendingPersist' = Set(),
      nextConnId' = pubList.length(),
      conns' = initConns,
      pubs' = initPubs,
      faultCount' = 0,
    }
  }

  // =========================================================================
  // Actions (each action corresponds 1-to-1 to a Java replay harness step)
  // =========================================================================

  /// 1. Publisher sends BlockHeader(n) on its active stream.
  action actSendHeader(p: str, n: int): bool = {
    val ps = pubs.get(p)
    val cid = ps.connId
    all {
      cid >= 0,
      not(ps.ended),
      ps.streaming == -1,
      n == ps.cursor,
      n >= BASE_BLOCK + 1,
      n <= MAX_BLOCK,
      conns.keys().contains(cid),
      val cs = conns.get(cid)
      all {
        cs.registered,
        cs.active,
        not(cs.pendingDelayedShutdown),
        cs.readPos == cs.replies.length(),
        if (toResend.contains(n)) {
          // Resend header accepted: LiveStreamPublisherManager.java:1107 stores
          // lastPersistedBlockNumber (NOT live tip!) into activeResendBlocks.
          val newCs = { ...cs, currentBlock: n }
          val newPs = { ...ps, streaming: n }
          all {
            toResend' = toResend.exclude(Set(n)),
            activeResend' = activeResend.put(n, lastPersisted),
            resendStartTip' = resendStartTip.put(n, highestCompletedTip),
            queueOwner' = queueOwner.put(n, cid),
            activeStream' = activeStream.put(n, cid),
            endReceived' = endReceived.exclude(Set(n)),
            conns' = conns.set(cid, newCs),
            pubs' = pubs.set(p, newPs),
            nextUnstreamed' = nextUnstreamed,
            lastPersisted' = lastPersisted,
            globalHighestAckSent' = globalHighestAckSent,
          }
        } else {
          val effNext = if (lastPersisted >= nextUnstreamed) lastPersisted + 1 else nextUnstreamed
          if (n <= lastPersisted) {
            if (lastPersisted - n <= SKIP_WINDOW) {
              // SKIP_AND_ACK
              val newCs = appendReply(appendReply(cs, Skip(n)), Ack(lastPersisted))
              all {
                conns' = conns.set(cid, newCs),
                nextUnstreamed' = effNext,
                globalHighestAckSent' = maxInt(globalHighestAckSent, lastPersisted),
                toResend' = toResend,
                activeResend' = activeResend,
                resendStartTip' = resendStartTip,
                queueOwner' = queueOwner,
                activeStream' = activeStream,
                endReceived' = endReceived,
                pubs' = pubs,
                lastPersisted' = lastPersisted,
              }
            } else {
              // END_DUPLICATE
              val newCs = { ...appendReply(cs, EndOfStream({ code: "DUPLICATE_BLOCK", block: n })),
                            currentBlock: -1, pendingDelayedShutdown: true }
              all {
                conns' = conns.set(cid, newCs),
                nextUnstreamed' = effNext,
                globalHighestAckSent' = globalHighestAckSent,
                toResend' = toResend,
                activeResend' = activeResend,
                resendStartTip' = resendStartTip,
                queueOwner' = queueOwner,
                activeStream' = activeStream,
                endReceived' = endReceived,
                pubs' = pubs,
                lastPersisted' = lastPersisted,
              }
            }
          } else if (n < effNext) {
            // SKIP (another publisher already claimed or streamed block n)
            val newCs = appendReply(cs, Skip(n))
            all {
              conns' = conns.set(cid, newCs),
              nextUnstreamed' = effNext,
              globalHighestAckSent' = globalHighestAckSent,
              toResend' = toResend,
              activeResend' = activeResend,
              resendStartTip' = resendStartTip,
              queueOwner' = queueOwner,
              activeStream' = activeStream,
              endReceived' = endReceived,
              pubs' = pubs,
              lastPersisted' = lastPersisted,
            }
          } else if (n == effNext) {
            // ACCEPT new live block
            val newCs = { ...cs, currentBlock: n }
            val newPs = { ...ps, streaming: n }
            all {
              nextUnstreamed' = n + 1,
              queueOwner' = queueOwner.put(n, cid),
              activeStream' = activeStream.put(n, cid),
              endReceived' = endReceived.exclude(Set(n)),
              conns' = conns.set(cid, newCs),
              pubs' = pubs.set(p, newPs),
              toResend' = toResend,
              activeResend' = activeResend,
              resendStartTip' = resendStartTip,
              lastPersisted' = lastPersisted,
              globalHighestAckSent' = globalHighestAckSent,
            }
          } else {
            // SEND_BEHIND
            val newCs = appendReply(cs, Behind(lastPersisted))
            all {
              conns' = conns.set(cid, newCs),
              nextUnstreamed' = effNext,
              globalHighestAckSent' = globalHighestAckSent,
              toResend' = toResend,
              activeResend' = activeResend,
              resendStartTip' = resendStartTip,
              queueOwner' = queueOwner,
              activeStream' = activeStream,
              endReceived' = endReceived,
              pubs' = pubs,
              lastPersisted' = lastPersisted,
            }
          }
        },
        stored' = stored,
        verified' = verified,
        latestSupplier' = latestSupplier,
        highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
        resendOfAckedViolated' = resendOfAckedViolated,
        prematureResendTimeoutViolated' = prematureResendTimeoutViolated,
        wrongSupplierViolated' = wrongSupplierViolated,
        lastVerified' = lastVerified,
        persistedAhead' = persistedAhead,
        forwardedPendingVerify' = forwardedPendingVerify,
        verifiedPendingPersist' = verifiedPendingPersist,
        nextConnId' = nextConnId,
        faultCount' = faultCount,
      }
    }
  }

  /// 2. Publisher finishes streaming block n (body + proof + BlockEnd(n)).
  /// Mirrors PublisherHandler.handleEndOfBlock + LiveStreamPublisherManager.endOfBlock
  /// + checkForStalledHandlers(n).
  action actSendEnd(p: str, n: int): bool = {
    val ps = pubs.get(p)
    val cid = ps.connId
    all {
      cid >= 0,
      not(ps.ended),
      ps.streaming == n,
      n >= BASE_BLOCK + 1,
      conns.keys().contains(cid),
      val cs = conns.get(cid)
      all {
        cs.registered,
        cs.active,
        not(cs.pendingDelayedShutdown),
        cs.readPos == cs.replies.length(),
        cs.currentBlock == n,
        val newEndReceived =
          if (queueOwner.keys().contains(n)) endReceived.union(Set(n)) else endReceived
        val activeResendAfter = activeResend.keys().exclude(Set(n)).mapBy(k => activeResend.get(k))
        val activeStreamAfter = activeStream.keys().exclude(Set(n)).mapBy(k => activeStream.get(k))
        val newTip = maxInt(highestCompletedTip, n)
        // Stall check (implementation policy)
        val stalled = stalledCandidates(
          n, activeStreamAfter, newEndReceived, activeResendAfter, lastPersisted, STALL_K
        )
        // Check policy violation: did we evict an active resend whose live tip only moved <= STALL_K?
        val badResendEviction = stalled.exists(sb =>
          activeResendAfter.keys().contains(sb)
            and resendStartTip.keys().contains(sb)
            and n <= resendStartTip.get(sb) + STALL_K
        )
        val queueAfterStall = queueOwner.keys().exclude(stalled).mapBy(k => queueOwner.get(k))
        val endAfterStall = newEndReceived.exclude(stalled)
        val activeStreamAfterStall = activeStreamAfter.keys().exclude(stalled).mapBy(k => activeStreamAfter.get(k))
        val activeResendAfterStall = activeResendAfter.keys().exclude(stalled).mapBy(k => activeResendAfter.get(k))
        val toResendAfterStall = stalled.fold(toResend, (acc, sb) =>
          scheduleResendPure(sb, acc, persistedAhead, lastPersisted)
        )
        // Send EndOfStream(TIMEOUT) to each stalled handler
        val connsAfterStall = conns.keys().mapBy(id => {
          val c0 = conns.get(id)
          val c1 = if (id == cid)
            { ...c0, currentBlock: -1, unackedStreamed: c0.unackedStreamed.union(Set(n)) }
          else c0
          val stalledForC = stalled.filter(sb => activeStreamAfter.get(sb) == id)
          if (stalledForC.size() > 0) {
            val sb = minOfSet(stalledForC, 0)
            { ...appendReply(c1, EndOfStream({ code: "TIMEOUT", block: sb })),
              currentBlock: -1, pendingDelayedShutdown: true }
          } else {
            c1
          }
        })
        // Return ResendBlock(lowest) to this completing handler if toResend is non-empty
        val hasResend = toResendAfterStall.size() > 0
        val resendTarget = minOfSet(toResendAfterStall, -1)
        val connsFinal =
          if (hasResend)
            connsAfterStall.set(cid, appendReply(connsAfterStall.get(cid), Resend(resendTarget)))
          else
            connsAfterStall
        val badResendOfAcked = hasResend and resendTarget <= globalHighestAckSent
        val newPs = { ...ps, streaming: -1, cursor: n + 1 }
        all {
          queueOwner' = queueAfterStall,
          endReceived' = endAfterStall,
          activeStream' = activeStreamAfterStall,
          activeResend' = activeResendAfterStall,
          toResend' = toResendAfterStall,
          conns' = connsFinal,
          pubs' = pubs.set(p, newPs),
          latestSupplier' = latestSupplier.put(n, cid),
          highestCompletedTip' = newTip,
          completionOrder' = completionOrder.append(n),
          prematureResendTimeoutViolated' = (prematureResendTimeoutViolated or badResendEviction),
          resendOfAckedViolated' = (resendOfAckedViolated or badResendOfAcked),
          stored' = stored,
          verified' = verified,
          resendStartTip' = resendStartTip,
          globalHighestAckSent' = globalHighestAckSent,
          wrongSupplierViolated' = wrongSupplierViolated,
          lastPersisted' = lastPersisted,
          nextUnstreamed' = nextUnstreamed,
          lastVerified' = lastVerified,
          persistedAhead' = persistedAhead,
          forwardedPendingVerify' = forwardedPendingVerify,
          verifiedPendingPersist' = verifiedPendingPersist,
          nextConnId' = nextConnId,
          faultCount' = faultCount,
        }
      }
    }
  }

  /// 3. BN forwarder drains the lowest completed block from queueByBlockMap to messaging.
  /// Mirrors MessagingForwarderTask.determineCurrentBlockNumber() + call() (LSPM:1588).
  action actForward(n: int): bool = all {
    queueOwner.keys().size() > 0,
    n == minOfSet(queueOwner.keys(), -1),
    endReceived.contains(n),
    queueOwner' = queueOwner.keys().exclude(Set(n)).mapBy(k => queueOwner.get(k)),
    endReceived' = endReceived.exclude(Set(n)),
    forwardedPendingVerify' = forwardedPendingVerify.union(Set(n)),
    stored' = stored,
    verified' = verified,
    latestSupplier' = latestSupplier,
    resendStartTip' = resendStartTip,
    highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
    globalHighestAckSent' = globalHighestAckSent,
    resendOfAckedViolated' = resendOfAckedViolated,
    prematureResendTimeoutViolated' = prematureResendTimeoutViolated,
    wrongSupplierViolated' = wrongSupplierViolated,
    lastPersisted' = lastPersisted,
    nextUnstreamed' = nextUnstreamed,
    lastVerified' = lastVerified,
    activeStream' = activeStream,
    toResend' = toResend,
    activeResend' = activeResend,
    persistedAhead' = persistedAhead,
    verifiedPendingPersist' = verifiedPendingPersist,
    nextConnId' = nextConnId,
    conns' = conns,
    pubs' = pubs,
    faultCount' = faultCount,
  }

  /// 4. Verification succeeds for forwarded block n (respecting OrderingRules: n <= lastVerified + 1).
  action actVerifyOk(n: int): bool = all {
    forwardedPendingVerify.contains(n),
    n <= lastVerified + 1,
    forwardedPendingVerify' = forwardedPendingVerify.exclude(Set(n)),
    verified' = verified.union(Set(n)),
    verifiedPendingPersist' = verifiedPendingPersist.union(Set(n)),
    lastVerified' = maxInt(lastVerified, n),
    stored' = stored,
    latestSupplier' = latestSupplier,
    resendStartTip' = resendStartTip,
    highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
    globalHighestAckSent' = globalHighestAckSent,
    resendOfAckedViolated' = resendOfAckedViolated,
    prematureResendTimeoutViolated' = prematureResendTimeoutViolated,
    wrongSupplierViolated' = wrongSupplierViolated,
    lastPersisted' = lastPersisted,
    nextUnstreamed' = nextUnstreamed,
    queueOwner' = queueOwner,
    activeStream' = activeStream,
    endReceived' = endReceived,
    toResend' = toResend,
    activeResend' = activeResend,
    persistedAhead' = persistedAhead,
    nextConnId' = nextConnId,
    conns' = conns,
    pubs' = pubs,
    faultCount' = faultCount,
  }

  /// 5. Verification fails for forwarded block n.
  /// Mirrors LiveStreamPublisherManager.handleVerification + resolveFailureAction + FailureActionResult.handle.
  action actVerifyFail(n: int, kind: str): bool = all {
    faultCount < MAX_FAULTS,
    FAULTS.contains(kind),
    kind.in(Set("badProof", "verifyCancelled", "verifyEndAll")),
    forwardedPendingVerify.contains(n),
    n > lastPersisted,
    n < nextUnstreamed,
    forwardedPendingVerify' = forwardedPendingVerify.exclude(Set(n)),
    faultCount' = faultCount + 1,
    if (kind == "verifyCancelled") {
      // CANCELLED: schedule resend, keep all streams open
      all {
        toResend' = scheduleResendPure(n, toResend, persistedAhead, lastPersisted),
        conns' = conns,
        nextUnstreamed' = nextUnstreamed,
        queueOwner' = queueOwner,
        activeStream' = activeStream,
        endReceived' = endReceived,
        activeResend' = activeResend,
        wrongSupplierViolated' = wrongSupplierViolated,
      }
    } else if (kind == "badProof") {
      // BAD_BLOCK_PROOF: schedule resend, end first registered handler holding n in unackedStreamed
      // with immediate=false (scheduleShutdown -> active=false, STAYS in handlers!).
      val blamedCid = firstRegisteredSupplier(conns, n)
      val actualSupplier = if (latestSupplier.keys().contains(n)) latestSupplier.get(n) else -1
      val blamedWrong = blamedCid >= 0 and actualSupplier >= 0 and blamedCid != actualSupplier
      val newConns =
        if (blamedCid >= 0) {
          val bc = conns.get(blamedCid)
          conns.set(blamedCid, {
            ...appendReply(bc, EndOfStream({ code: "BAD_BLOCK_PROOF", block: n })),
            active: false,
            unackedStreamed: bc.unackedStreamed.exclude(Set(n)),
          })
        } else {
          conns
        }
      all {
        toResend' = scheduleResendPure(n, toResend, persistedAhead, lastPersisted),
        conns' = newConns,
        nextUnstreamed' = nextUnstreamed,
        queueOwner' = queueOwner,
        activeStream' = activeStream,
        endReceived' = endReceived,
        activeResend' = activeResend,
        wrongSupplierViolated' = (wrongSupplierViolated or blamedWrong),
      }
    } else {
      // verifyEndAll (UNKNOWN_ERROR / MISSING_VERIFICATION_DATA):
      // endAllHandlersAndClearTracking(n, ERROR) -> clears ALL tracking maps! (defect D1b / M1)
      all {
        nextUnstreamed' = n,
        conns' = endAllHandlers(conns, "ERROR", n),
        toResend' = Set(),
        activeResend' = Map(),
        queueOwner' = Map(),
        activeStream' = Map(),
        endReceived' = Set(),
        wrongSupplierViolated' = wrongSupplierViolated,
      }
    },
    stored' = stored,
    verified' = verified,
    latestSupplier' = latestSupplier,
    resendStartTip' = resendStartTip,
    highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
    globalHighestAckSent' = globalHighestAckSent,
    resendOfAckedViolated' = resendOfAckedViolated,
    prematureResendTimeoutViolated' = prematureResendTimeoutViolated,
    lastPersisted' = lastPersisted,
    lastVerified' = lastVerified,
    persistedAhead' = persistedAhead,
    verifiedPendingPersist' = verifiedPendingPersist,
    nextConnId' = nextConnId,
    pubs' = pubs,
  }

  /// 6. Storage reports success for verified block n.
  /// Mirrors LiveStreamPublisherManager.handlePersisted(succeeded = true).
  action actPersistOk(n: int): bool = all {
    verifiedPendingPersist.contains(n),
    if (IN_ORDER_STORAGE) n == minOfSet(verifiedPendingPersist, -1) else true,
    val newStored = stored.union(Set(n))
    val newVerifiedPending = verifiedPendingPersist.exclude(Set(n))
    // Stall check inside handlePersisted (LSPM:592)
    val stalled = stalledCandidates(
      n, activeStream, endReceived, activeResend, lastPersisted, STALL_K
    )
    val badResendEviction = stalled.exists(sb =>
      activeResend.keys().contains(sb)
        and resendStartTip.keys().contains(sb)
        and n <= resendStartTip.get(sb) + STALL_K
    )
    val queueAfterStall = queueOwner.keys().exclude(stalled).mapBy(k => queueOwner.get(k))
    val endAfterStall = endReceived.exclude(stalled)
    val activeStreamAfterStall = activeStream.keys().exclude(stalled).mapBy(k => activeStream.get(k))
    val activeResendAfterStall = activeResend.keys().exclude(stalled).mapBy(k => activeResend.get(k))
    val connsAfterStall = conns.keys().mapBy(id => {
      val c0 = conns.get(id)
      val stalledForC = stalled.filter(sb => activeStream.get(sb) == id)
      if (stalledForC.size() > 0) {
        val sb = minOfSet(stalledForC, 0)
        { ...appendReply(c0, EndOfStream({ code: "TIMEOUT", block: sb })),
          currentBlock: -1, pendingDelayedShutdown: true }
      } else {
        c0
      }
    })
    val toResendAfterStall = stalled.fold(toResend, (acc, sb) =>
      scheduleResendPure(sb, acc, persistedAhead, lastPersisted)
    )
    val pAhead1 = if (n > lastPersisted) persistedAhead.union(Set(n)) else persistedAhead
    val toResend1 = toResendAfterStall.exclude(Set(n))
    val blockToAck =
      if (n > lastPersisted)
        correctForResendAndStreaming(n, queueAfterStall.keys(), activeResendAfterStall.keys(), toResend1)
      else
        lastPersisted
    val doAck = n > lastPersisted and blockToAck >= 0 and blockToAck > lastPersisted
    val newLastPersisted = if (doAck) blockToAck else lastPersisted
    val connsAfterAck = if (doAck) broadcastAck(connsAfterStall, blockToAck) else connsAfterStall
    val pAheadFinal = pAhead1.filter(b => b > newLastPersisted)
    val newNextUnstreamed =
      if (n > lastPersisted and n >= nextUnstreamed) n + 1 else nextUnstreamed
    all {
      stored' = newStored,
      verifiedPendingPersist' = newVerifiedPending,
      queueOwner' = queueAfterStall,
      endReceived' = endAfterStall,
      activeStream' = activeStreamAfterStall,
      activeResend' = activeResendAfterStall,
      toResend' = toResend1,
      persistedAhead' = pAheadFinal,
      lastPersisted' = newLastPersisted,
      nextUnstreamed' = newNextUnstreamed,
      conns' = connsAfterAck,
      globalHighestAckSent' = if (doAck) maxInt(globalHighestAckSent, blockToAck) else globalHighestAckSent,
      prematureResendTimeoutViolated' = (prematureResendTimeoutViolated or badResendEviction),
      verified' = verified,
      latestSupplier' = latestSupplier,
      resendStartTip' = resendStartTip,
      highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
      resendOfAckedViolated' = resendOfAckedViolated,
      wrongSupplierViolated' = wrongSupplierViolated,
      lastVerified' = lastVerified,
      forwardedPendingVerify' = forwardedPendingVerify,
      nextConnId' = nextConnId,
      pubs' = pubs,
      faultCount' = faultCount,
    }
  }

  /// 7. Storage reports failure for verified block n.
  /// Mirrors LiveStreamPublisherManager.handlePersisted(succeeded = false, PUBLISHER)
  /// -> endAllHandlersAndClearTracking(n, PERSISTENCE_FAILED) (defect D1 / M1).
  action actPersistFail(n: int): bool = all {
    faultCount < MAX_FAULTS,
    FAULTS.contains("persistFail"),
    verifiedPendingPersist.contains(n),
    if (IN_ORDER_STORAGE) n == minOfSet(verifiedPendingPersist, -1) else true,
    verifiedPendingPersist' = verifiedPendingPersist.exclude(Set(n)),
    nextUnstreamed' = n,
    conns' = endAllHandlers(conns, "PERSISTENCE_FAILED", n),
    toResend' = Set(),
    activeResend' = Map(),
    queueOwner' = Map(),
    activeStream' = Map(),
    endReceived' = Set(),
    faultCount' = faultCount + 1,
    stored' = stored,
    verified' = verified,
    latestSupplier' = latestSupplier,
    resendStartTip' = resendStartTip,
    highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
    globalHighestAckSent' = globalHighestAckSent,
    resendOfAckedViolated' = resendOfAckedViolated,
    prematureResendTimeoutViolated' = prematureResendTimeoutViolated,
    wrongSupplierViolated' = wrongSupplierViolated,
    lastPersisted' = lastPersisted,
    lastVerified' = lastVerified,
    persistedAhead' = persistedAhead,
    forwardedPendingVerify' = forwardedPendingVerify,
    nextConnId' = nextConnId,
    pubs' = pubs,
  }

  /// 8. Publisher disconnects mid-stream (triggers onComplete -> blockIsEnding if mid-block).
  action actDisconnect(p: str): bool = {
    val ps = pubs.get(p)
    val cid = ps.connId
    all {
      faultCount < MAX_FAULTS,
      FAULTS.contains("disconnect"),
      cid >= 0,
      conns.keys().contains(cid),
      val cs = conns.get(cid)
      val midBlock = cs.currentBlock
      val wasMidBlock = midBlock >= 0 and queueOwner.keys().contains(midBlock)
      val newQueue = if (wasMidBlock) queueOwner.keys().exclude(Set(midBlock)).mapBy(k => queueOwner.get(k)) else queueOwner
      val newActiveStream = if (midBlock >= 0) activeStream.keys().exclude(Set(midBlock)).mapBy(k => activeStream.get(k)) else activeStream
      val newActiveResend = if (midBlock >= 0) activeResend.keys().exclude(Set(midBlock)).mapBy(k => activeResend.get(k)) else activeResend
      val newToResend =
        if (wasMidBlock and midBlock > lastPersisted and midBlock < nextUnstreamed)
          scheduleResendPure(midBlock, toResend, persistedAhead, lastPersisted)
        else
          toResend
      all {
        queueOwner' = newQueue,
        activeStream' = newActiveStream,
        activeResend' = newActiveResend,
        toResend' = newToResend,
        conns' = conns.set(cid, { ...cs, registered: false, active: false, pendingDelayedShutdown: false, currentBlock: -1 }),
        pubs' = pubs.set(p, { ...ps, connId: -1, streaming: -1, ended: true }),
        faultCount' = faultCount + 1,
        stored' = stored,
        verified' = verified,
        latestSupplier' = latestSupplier,
        resendStartTip' = resendStartTip,
        highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
        globalHighestAckSent' = globalHighestAckSent,
        resendOfAckedViolated' = resendOfAckedViolated,
        prematureResendTimeoutViolated' = prematureResendTimeoutViolated,
        wrongSupplierViolated' = wrongSupplierViolated,
        lastPersisted' = lastPersisted,
        nextUnstreamed' = nextUnstreamed,
        lastVerified' = lastVerified,
        endReceived' = endReceived,
        persistedAhead' = persistedAhead,
        forwardedPendingVerify' = forwardedPendingVerify,
        verifiedPendingPersist' = verifiedPendingPersist,
        nextConnId' = nextConnId,
      }
    }
  }

  /// 9. Drains delayed handler shutdown tasks on scheduledExecutor (10ms shutdown timer).
  action actDrainScheduled: bool = all {
    conns.keys().exists(cid => conns.get(cid).pendingDelayedShutdown),
    conns' = conns.keys().mapBy(cid => {
      val c = conns.get(cid)
      if (c.pendingDelayedShutdown)
        { ...c, registered: false, active: false, pendingDelayedShutdown: false, currentBlock: -1 }
      else
        c
    }),
    stored' = stored,
    verified' = verified,
    latestSupplier' = latestSupplier,
    resendStartTip' = resendStartTip,
    highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
    globalHighestAckSent' = globalHighestAckSent,
    resendOfAckedViolated' = resendOfAckedViolated,
    prematureResendTimeoutViolated' = prematureResendTimeoutViolated,
    wrongSupplierViolated' = wrongSupplierViolated,
    lastPersisted' = lastPersisted,
    nextUnstreamed' = nextUnstreamed,
    lastVerified' = lastVerified,
    queueOwner' = queueOwner,
    activeStream' = activeStream,
    endReceived' = endReceived,
    toResend' = toResend,
    activeResend' = activeResend,
    persistedAhead' = persistedAhead,
    forwardedPendingVerify' = forwardedPendingVerify,
    verifiedPendingPersist' = verifiedPendingPersist,
    nextConnId' = nextConnId,
    pubs' = pubs,
    faultCount' = faultCount,
  }

  /// 10. Publisher receives the next queued reply from its response pipeline and updates cursor/acked.
  action actRecvReply(p: str): bool = {
    val ps = pubs.get(p)
    val cid = ps.connId
    all {
      cid >= 0,
      conns.keys().contains(cid),
      val cs = conns.get(cid)
      all {
        cs.readPos < cs.replies.length(),
        val r = cs.replies[cs.readPos]
        val newCs = { ...cs, readPos: cs.readPos + 1 }
        val newPs = match r {
          | Ack(a) => { ...ps, acked: maxInt(ps.acked, a) }
          | Skip(b) => { ...ps, cursor: maxInt(ps.cursor, b + 1) }
          | Resend(b) => { ...ps, cursor: b }
          | Behind(b) => { ...ps, cursor: b + 1 }
          | EndOfStream(_) => { ...ps, streaming: -1, ended: true }
        }
        all {
          conns' = conns.set(cid, newCs),
          pubs' = pubs.set(p, newPs),
          stored' = stored,
          verified' = verified,
          latestSupplier' = latestSupplier,
          resendStartTip' = resendStartTip,
          highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
          globalHighestAckSent' = globalHighestAckSent,
          resendOfAckedViolated' = resendOfAckedViolated,
          prematureResendTimeoutViolated' = prematureResendTimeoutViolated,
          wrongSupplierViolated' = wrongSupplierViolated,
          lastPersisted' = lastPersisted,
          nextUnstreamed' = nextUnstreamed,
          lastVerified' = lastVerified,
          queueOwner' = queueOwner,
          activeStream' = activeStream,
          endReceived' = endReceived,
          toResend' = toResend,
          activeResend' = activeResend,
          persistedAhead' = persistedAhead,
          forwardedPendingVerify' = forwardedPendingVerify,
          verifiedPendingPersist' = verifiedPendingPersist,
          nextConnId' = nextConnId,
          faultCount' = faultCount,
        }
      }
    }
  }

  /// 11. Ended or disconnected publisher reconnects on a fresh stream, starting from nextUnstreamed.
  action actConnect(p: str): bool = {
    val ps = pubs.get(p)
    all {
      ps.ended or ps.connId == -1,
      val newCid = nextConnId
      val freshConn = {
        pub: p,
        registered: true,
        active: true,
        pendingDelayedShutdown: false,
        currentBlock: -1,
        unackedStreamed: Set(),
        replies: [],
        readPos: 0,
      }
      val startAt = maxInt(BASE_BLOCK + 1, nextUnstreamed)
      val newPs = { ...ps, connId: newCid, cursor: startAt, streaming: -1, ended: false }
      all {
        nextConnId' = nextConnId + 1,
        conns' = conns.put(newCid, freshConn),
        pubs' = pubs.set(p, newPs),
        stored' = stored,
        verified' = verified,
        latestSupplier' = latestSupplier,
        resendStartTip' = resendStartTip,
        highestCompletedTip' = highestCompletedTip,
    completionOrder' = completionOrder,
        globalHighestAckSent' = globalHighestAckSent,
        resendOfAckedViolated' = resendOfAckedViolated,
        prematureResendTimeoutViolated' = prematureResendTimeoutViolated,
        wrongSupplierViolated' = wrongSupplierViolated,
        lastPersisted' = lastPersisted,
        nextUnstreamed' = nextUnstreamed,
        lastVerified' = lastVerified,
        queueOwner' = queueOwner,
        activeStream' = activeStream,
        endReceived' = endReceived,
        toResend' = toResend,
        activeResend' = activeResend,
        persistedAhead' = persistedAhead,
        forwardedPendingVerify' = forwardedPendingVerify,
        verifiedPendingPersist' = verifiedPendingPersist,
        faultCount' = faultCount,
      }
    }
  }

  /// Next-state relation with explicit nondeterministic picks for MBT trace export.
  action step = {
    nondet p = PUBS.oneOf()
    nondet n = (BASE_BLOCK + 1).to(MAX_BLOCK).oneOf()
    nondet kind = Set("badProof", "verifyCancelled", "verifyEndAll").oneOf()
    any {
      actSendHeader(p, n),
      actSendEnd(p, n),
      actForward(n),
      actVerifyOk(n),
      actVerifyFail(n, kind),
      actPersistOk(n),
      actPersistFail(n),
      actDisconnect(p),
      actDrainScheduled,
      actRecvReply(p),
      actConnect(p),
    }
  }

  // =========================================================================
  // Independent Protocol Contract Properties
  // (Computed strictly from stored, verified, and connection reply logs)
  // =========================================================================

  /// 1. Cumulative ACK Soundness:
  /// Every BlockAcknowledgement(A) emitted to any connection implies that every block
  /// in the managed range (BASE_BLOCK + 1 .. A) is both verified and stored.
  val AckSound = conns.keys().forall(cid =>
    conns.get(cid).replies.indices().forall(i =>
      match conns.get(cid).replies[i] {
        | Ack(a) => (BASE_BLOCK + 1).to(a).forall(b => stored.contains(b) and verified.contains(b))
        | _ => true
      }
    )
  )

  /// 2. Monotonic ACKs on every connection.
  val MonotonicAck = conns.keys().forall(cid => {
    val rs = conns.get(cid).replies
    rs.indices().forall(i =>
      rs.indices().forall(j =>
        if (i < j)
          match rs[i] {
            | Ack(a1) => match rs[j] {
              | Ack(a2) => a1 <= a2
              | _ => true
            }
            | _ => true
          }
        else true
      )
    )
  })

  /// 3. No ResendBlock for an already-acknowledged block.
  val NoResendOfAcked = not(resendOfAckedViolated)

  /// 4. Policy check: resend holder is not evicted with TIMEOUT before STALL_K later blocks complete.
  val NoPrematureResendTimeout = not(prematureResendTimeoutViolated)

  /// 5. Exactly one final EndOfStream: no reply of any kind may appear after EndOfStream on a connection.
  val NoResponseAfterEndOfStream = conns.keys().forall(cid => {
    val rs = conns.get(cid).replies
    rs.indices().forall(i =>
      match rs[i] {
        | EndOfStream(_) => i == rs.length() - 1
        | _ => true
      }
    )
  })

  /// 6. Supplier attribution: EndOfStream(BAD_BLOCK_PROOF) must target the actual supplier of the block.
  val RightSupplierOnBadProof = not(wrongSupplierViolated)

  /// Helper: has a skipped block b at reply index i been settled later on the same connection?
  pure def skipSettledAt(rs: List[Reply], i: int, b: int): bool =
    rs.indices().exists(j =>
      j > i and match rs[j] {
        | Ack(a) => a >= b
        | Resend(r) => r == b
        | _ => false
      }
    )

  /// Helper: is the system quiescent (no enabled forward, verifyOk, or persistOk step,
  /// no unread replies, and no healthy publisher can send any further header or end within 0..MAX_BLOCK)?
  val SystemQuiescent = and {
    not(forwardedPendingVerify.exists(b => b <= lastVerified + 1)),
    verifiedPendingPersist.size() == 0,
    not(queueOwner.keys().size() > 0 and endReceived.contains(minOfSet(queueOwner.keys(), -1))),
    PUBS.forall(p => {
      val ps = pubs.get(p)
      val cid = ps.connId
      or {
        cid < 0 or ps.ended,
        and {
          conns.get(cid).readPos == conns.get(cid).replies.length(),
          ps.streaming == -1,
          ps.cursor > MAX_BLOCK,
        }
      }
    })
  }

  /// 7. Unsettled Skip check: when the bounded schedule is quiescent, any healthy connected
  /// publisher that received SkipBlock(b) must have received a covering Ack(>= b) or ResendBlock(b).
  val NoUnsettledSkipWhenQuiescent =
    not(SystemQuiescent) or PUBS.forall(p => {
      val ps = pubs.get(p)
      val cid = ps.connId
      if (cid >= 0 and not(ps.ended) and conns.get(cid).registered and conns.get(cid).active) {
        val rs = conns.get(cid).replies
        rs.indices().forall(i =>
          match rs[i] {
            | Skip(b) => skipSettledAt(rs, i, b)
            | _ => true
          }
        )
      } else true
    })

  /// Combined core contract invariant.
  val AllContractInvariants = and {
    AckSound,
    MonotonicAck,
    NoResendOfAcked,
    NoPrematureResendTimeout,
    NoResponseAfterEndOfStream,
    RightSupplierOnBadProof,
    NoUnsettledSkipWhenQuiescent,
  }

  // =========================================================================
  // Reachability Witnesses (negated for `quint run --invariant=...` generation)
  // =========================================================================

  /// Every block BASE_BLOCK+1..MAX_BLOCK is verified, stored, and covered by an Ack observed
  /// by every connected publisher.
  val AllBlocksStoredAndAcked = and {
    (BASE_BLOCK + 1).to(MAX_BLOCK).forall(b => stored.contains(b) and verified.contains(b)),
    PUBS.forall(p => {
      val ps = pubs.get(p)
      val cid = ps.connId
      cid >= 0 and not(ps.ended) and ps.acked >= MAX_BLOCK
        and conns.get(cid).readPos == conns.get(cid).replies.length()
    }),
    AckSound,
  }
  val NotCleanDone = not(AllBlocksStoredAndAcked)

  /// Two publishers actually reach a SkipBlock on block BASE_BLOCK+1, both stay healthy,
  /// and all blocks through MAX_BLOCK settle with a covering ACK.
  val ReachedSkipAndSettled = and {
    AllBlocksStoredAndAcked,
    conns.keys().exists(cid =>
      conns.get(cid).replies.indices().exists(i =>
        match conns.get(cid).replies[i] {
          | Skip(b) => b == BASE_BLOCK + 1 and skipSettledAt(conns.get(cid).replies, i, b)
          | _ => false
        }
      )
    ),
  }
  val NotSkipAndSettled = not(ReachedSkipAndSettled)

  /// True when block BASE_BLOCK+2 completed (EndOfBlock) strictly before block BASE_BLOCK+1.
  val Block10FinishedBeforeBlock9 = completionOrder.indices().exists(i =>
    completionOrder[i] == BASE_BLOCK + 2
      and not(completionOrder.indices().exists(j => j < i and completionOrder[j] == BASE_BLOCK + 1))
  )

  /// Out-of-order block completion witness: block BASE_BLOCK+2 genuinely finishes streaming
  /// BEFORE block BASE_BLOCK+1 finishes (from distinct suppliers), and both settle cleanly
  /// with covering ACKs.
  val ReachedBlock10BeforeBlock9Settled = and {
    AllBlocksStoredAndAcked,
    Block10FinishedBeforeBlock9,
    conns.keys().exists(cid =>
      conns.get(cid).replies.indices().exists(i =>
        match conns.get(cid).replies[i] {
          | Skip(b) => b == BASE_BLOCK + 1
          | _ => false
        }
      )
    ),
    // Different suppliers for block 9 and block 10
    latestSupplier.keys().contains(BASE_BLOCK + 1),
    latestSupplier.keys().contains(BASE_BLOCK + 2),
    latestSupplier.get(BASE_BLOCK + 1) != latestSupplier.get(BASE_BLOCK + 2),
  }
  val NotSplitSuppliersSettled = not(ReachedBlock10BeforeBlock9Settled)

  /// Clean stall + resend recovery witness: a skip happens, stall triggers ResendBlock(9),
  /// another publisher resends block 9 cleanly, and all blocks 9..13 settle with covering ACKs.
  val ReachedSkipResendAndSettled = and {
    (BASE_BLOCK + 1).to(MAX_BLOCK).forall(b => stored.contains(b) and verified.contains(b)),
    conns.keys().exists(cid =>
      conns.get(cid).replies.indices().exists(i =>
        match conns.get(cid).replies[i] {
          | Resend(b) => b == BASE_BLOCK + 1
          | _ => false
        }
      )
    ),
    PUBS.exists(p => pubs.get(p).acked >= MAX_BLOCK),
    AckSound,
    NoPrematureResendTimeout,
  }
  val NotSkipResendSettled = not(ReachedSkipResendAndSettled)
}

// ===========================================================================
// Named Instances (explicit bounds and assumptions)
// ===========================================================================

/// 1 publisher, established at block 8, live blocks 9..10, 0 faults, in-order storage.
module est_clean_1pub {
  import PublishAckRetryModel(
    PUBS = Set("pubA"),
    BASE_BLOCK = 8,
    MAX_BLOCK = 10,
    STALL_K = 3,
    SKIP_WINDOW = 5,
    IN_ORDER_STORAGE = true,
    MAX_FAULTS = 0,
    FAULTS = Set()
  ).*
}

/// 2 publishers, established at block 8, live blocks 9..10, 0 faults, in-order storage.
/// Exercises two-publisher SkipBlock and blocks 9/10 split-supplier settlement.
module est_clean_2pub {
  import PublishAckRetryModel(
    PUBS = Set("pubA", "pubB"),
    BASE_BLOCK = 8,
    MAX_BLOCK = 10,
    STALL_K = 3,
    SKIP_WINDOW = 5,
    IN_ORDER_STORAGE = true,
    MAX_FAULTS = 0,
    FAULTS = Set()
  ).*
}

/// 2 publishers, established at block 8, live blocks 9..14, 0 faults, in-order storage.
/// Reaches stall timeout (block 13 > 9 + 3) + ResendBlock(9) and discovers D2 (M3) & D5b.
module est_stall_2pub {
  import PublishAckRetryModel(
    PUBS = Set("pubA", "pubB"),
    BASE_BLOCK = 8,
    MAX_BLOCK = 14,
    STALL_K = 3,
    SKIP_WINDOW = 5,
    IN_ORDER_STORAGE = true,
    MAX_FAULTS = 0,
    FAULTS = Set()
  ).*
}

/// 2 publishers, established at block 8, live blocks 9..10, 1 persistence failure, in-order storage.
/// Discovers D1 (M1): reset forgets block 9 and later acknowledges block 10.
module est_persist_fail_2pub {
  import PublishAckRetryModel(
    PUBS = Set("pubA", "pubB"),
    BASE_BLOCK = 8,
    MAX_BLOCK = 10,
    STALL_K = 3,
    SKIP_WINDOW = 5,
    IN_ORDER_STORAGE = true,
    MAX_FAULTS = 1,
    FAULTS = Set("persistFail")
  ).*
}

/// 2 publishers, established at block 8, live blocks 9..10, up to 2 verification/disconnect faults,
/// in-order storage. Discovers D4 (Unsettled Skip) and D5 (Response after EOS).
module est_verify_fail_2pub {
  import PublishAckRetryModel(
    PUBS = Set("pubA", "pubB"),
    BASE_BLOCK = 8,
    MAX_BLOCK = 10,
    STALL_K = 3,
    SKIP_WINDOW = 5,
    IN_ORDER_STORAGE = true,
    MAX_FAULTS = 2,
    FAULTS = Set("badProof", "verifyCancelled", "verifyEndAll", "disconnect")
  ).*
}

/// 2 publishers, established at block 8, live blocks 9..10, up to 2 verification retry faults
/// (`verifyCancelled`, `badProof`), in-order storage. Discovers D6 (Wrong supplier on BAD_BLOCK_PROOF).
module est_verify_retry_2pub {
  import PublishAckRetryModel(
    PUBS = Set("pubA", "pubB"),
    BASE_BLOCK = 8,
    MAX_BLOCK = 10,
    STALL_K = 3,
    SKIP_WINDOW = 5,
    IN_ORDER_STORAGE = true,
    MAX_FAULTS = 2,
    FAULTS = Set("badProof", "verifyCancelled")
  ).*
}

/// 2 publishers, established at block 8, live blocks 9..10, 0 faults, OUT-OF-ORDER storage callbacks.
/// Discovers D3: after block 9 is forwarded, out-of-order persistence of block 10 causes Ack(10) while 9 is unstored.
module est_ooo_storage_2pub {
  import PublishAckRetryModel(
    PUBS = Set("pubA", "pubB"),
    BASE_BLOCK = 8,
    MAX_BLOCK = 10,
    STALL_K = 3,
    SKIP_WINDOW = 5,
    IN_ORDER_STORAGE = false,
    MAX_FAULTS = 0,
    FAULTS = Set()
  ).*
}

// ===========================================================================
// Deterministic Quint Tests (`quint test --main=tests PublishAckRetryModel.qnt`)
// ===========================================================================

module tests {
  import PublishAckRetryModel(
    PUBS = Set("pubA", "pubB"),
    BASE_BLOCK = 8,
    MAX_BLOCK = 14,
    STALL_K = 3,
    SKIP_WINDOW = 5,
    IN_ORDER_STORAGE = false,
    MAX_FAULTS = 2,
    FAULTS = Set("persistFail", "badProof", "verifyCancelled", "verifyEndAll", "disconnect")
  ).*

  /// Clean two-publisher scenario: pubA wins 9, pubB gets Skip(9), pubB wins 10 and finishes 10
  /// BEFORE pubA finishes 9; then 9 & 10 forward, verify, store, and both receive covering ACKs.
  run cleanTwoPubSkipAndBlock10Before9Test =
    init
      .then(actSendHeader("pubA", 9))
      .then(actSendHeader("pubB", 9))
      .then(actRecvReply("pubB"))
      .then(actSendHeader("pubB", 10))
      .then(actSendEnd("pubB", 10))
      .then(actSendEnd("pubA", 9))
      .then(actForward(9))
      .then(actForward(10))
      .then(actVerifyOk(9))
      .then(actVerifyOk(10))
      .then(actPersistOk(9))
      .then(actPersistOk(10))
      .then(actRecvReply("pubA"))
      .then(actRecvReply("pubA"))
      .then(actRecvReply("pubB"))
      .then(actRecvReply("pubB"))
      .expect(and {
        stored == 0.to(10),
        pubs.get("pubA").acked == 10,
        pubs.get("pubB").acked == 10,
        AllContractInvariants,
      })

  /// Defect D1 (M1): persistence failure on block 9 resets tracking, then block 10 persists and
  /// triggers Ack(10) while block 9 is NOT stored -> violates AckSound.
  run defectD1PersistFailEarlyAckTest =
    init
      .then(actSendHeader("pubA", 9))
      .then(actSendEnd("pubA", 9))
      .then(actSendHeader("pubA", 10))
      .then(actSendEnd("pubA", 10))
      .then(actForward(9))
      .then(actForward(10))
      .then(actVerifyOk(9))
      .then(actVerifyOk(10))
      .then(actPersistFail(9))
      .then(actDrainScheduled)
      .then(actRecvReply("pubA"))
      .then(actConnect("pubA"))
      .then(actPersistOk(10))
      .expect(not(stored.contains(9)) and not(AckSound))

  /// Defect D2 (M3): pubA stalls on block 9, pubB completes 10..13 triggering ResendBlock(9);
  /// pubB starts resending 9 (live tip 13); pubA reconnects and completes block 14 (1 block later);
  /// BN evicts pubB with EndOfStream(TIMEOUT) -> violates NoPrematureResendTimeout.
  run defectD2PrematureResendTimeoutTest =
    init
      .then(actSendHeader("pubA", 9))
      .then(actSendHeader("pubB", 9))
      .then(actRecvReply("pubB"))
      .then(actSendHeader("pubB", 10)).then(actSendEnd("pubB", 10))
      .then(actSendHeader("pubB", 11)).then(actSendEnd("pubB", 11))
      .then(actSendHeader("pubB", 12)).then(actSendEnd("pubB", 12))
      .then(actSendHeader("pubB", 13)).then(actSendEnd("pubB", 13))
      .then(actDrainScheduled)
      .then(actRecvReply("pubA"))
      .then(actRecvReply("pubB"))
      .then(actSendHeader("pubB", 9))
      .then(actConnect("pubA"))
      .then(actSendHeader("pubA", 14)).then(actSendEnd("pubA", 14))
      .expect(not(NoPrematureResendTimeout))

  /// Defect D3: out-of-order storage completion after forwarding acknowledges block 10 while
  /// block 9 is not stored -> violates AckSound.
  run defectD3OutOfOrderStorageEarlyAckTest =
    init
      .then(actSendHeader("pubA", 9)).then(actSendEnd("pubA", 9))
      .then(actSendHeader("pubB", 9)).then(actRecvReply("pubB"))
      .then(actSendHeader("pubB", 10)).then(actSendEnd("pubB", 10))
      .then(actForward(9)).then(actForward(10))
      .then(actVerifyOk(9)).then(actVerifyOk(10))
      .then(actPersistOk(10))
      .expect(not(stored.contains(9)) and not(AckSound))

  /// Defect D4: pubB gets Skip(9), completes 10..14 (here bounded to MAX_BLOCK=14); wait - let's
  /// test unsettled skip in a focused scenario where pubB finishes remaining blocks and pubA fails 9.
  run defectD5ResponseAfterEndOfStreamTest =
    init
      .then(actSendHeader("pubA", 9)).then(actSendEnd("pubA", 9))
      .then(actSendHeader("pubB", 9)).then(actRecvReply("pubB"))
      .then(actForward(9))
      .then(actVerifyFail(9, "badProof"))
      .then(actSendHeader("pubB", 10)).then(actSendEnd("pubB", 10))
      .then(actRecvReply("pubB"))
      .then(actSendHeader("pubB", 9)).then(actSendEnd("pubB", 9))
      .then(actForward(9))
      .then(actVerifyOk(9))
      .then(actPersistOk(9))
      // pubA already received EndOfStream(BAD_BLOCK_PROOF) on conn 0, yet still gets Ack(9)!
      .expect(not(NoResponseAfterEndOfStream))

  /// Defect D6 (BN#3436): pubA supplies block 9 (verifyCancelled), then pubB resends block 9
  /// and fails with BAD_BLOCK_PROOF -> BN terminates innocent pubA instead of bad supplier pubB.
  run defectD6WrongSupplierOnBadProofTest =
    init
      .then(actSendHeader("pubA", 9)).then(actSendEnd("pubA", 9))
      .then(actSendHeader("pubB", 9)).then(actRecvReply("pubB"))
      .then(actForward(9))
      .then(actVerifyFail(9, "verifyCancelled"))
      .then(actSendHeader("pubB", 10)).then(actSendEnd("pubB", 10))
      .then(actRecvReply("pubB"))
      .then(actSendHeader("pubB", 9)).then(actSendEnd("pubB", 9))
      .then(actForward(9))
      .then(actVerifyFail(9, "badProof"))
      .expect(not(RightSupplierOnBadProof))
}

/// Small 2-block test module specifically checking D4 (Unsettled Skip) at MAX_BLOCK = 10.
module tests_unsettled_skip {
  import PublishAckRetryModel(
    PUBS = Set("pubA", "pubB"),
    BASE_BLOCK = 8,
    MAX_BLOCK = 10,
    STALL_K = 3,
    SKIP_WINDOW = 5,
    IN_ORDER_STORAGE = true,
    MAX_FAULTS = 1,
    FAULTS = Set("badProof", "verifyCancelled", "disconnect")
  ).*

  /// Defect D4: pubA wins 9, pubB gets Skip(9) and completes 10 (end of schedule).
  /// pubA then disconnects mid-block 9 -> BN schedules resend of 9, but never sends
  /// ResendBlock(9) or Ack(>=9) to healthy connected pubB!
  run defectD4UnsettledSkipTest =
    init
      .then(actSendHeader("pubA", 9))
      .then(actSendHeader("pubB", 9))
      .then(actRecvReply("pubB"))
      .then(actSendHeader("pubB", 10))
      .then(actSendEnd("pubB", 10))
      .then(actDisconnect("pubA"))
      .then(actForward(10))
      .expect(not(NoUnsettledSkipWhenQuiescent))
}
