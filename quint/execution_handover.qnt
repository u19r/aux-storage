/// Design model: concurrency-limit admission and handover (plan §6.3, §9.7 admit and
/// decide_release, §9.15 claim with missing limits, §11.2).
/// Two limits of capacity 1. A and B need L1 then L2 (the acquisition order), C needs L2.
/// Transactions are optimistic: a commit aborts when a key it read with a conflict was
/// written after its read version (kernel rule K2). A decision taken at begin is applied
/// at commit only when no key it read has changed.
/// Not modelled: stale waiting rows. Every deletion of a waiting row is transactional and
/// keeps its write conflict, so a committing release never sees one (guide §5.1).
module execution_handover_model {
  const BROKEN: str

  // ------------------------------------------------ kernel (copy verbatim)
  pure val KEYS = Set("lim1", "lim2", "q1", "q2", "recA", "recB", "recC")
  type Txn = { active: bool, readVersion: int, conflictReads: Set[str] }
  pure val IDLE: Txn = { active: false, readVersion: 0, conflictReads: Set() }
  pure def aborts(lastWrite: str -> int, txn: Txn): bool =
    txn.conflictReads.exists(k => lastWrite.get(k) > txn.readVersion)
  pure def bump(lastWrite: str -> int, version: int, written: Set[str]): str -> int =
    KEYS.mapBy(k => if (written.contains(k)) version else lastWrite.get(k))
  // ------------------------------------------------------------ end kernel

  pure val PHASES = Set("Idle", "Queued", "Ready", "Running", "Completed", "Cancelled")
  pure val EXECS = Set("A", "B", "C")
  pure val LIMITS = Set("L1", "L2")
  pure val MAX_VERSION = 16
  pure val LIM_KEY = Map("L1" -> "lim1", "L2" -> "lim2")
  pure val Q_KEY = Map("L1" -> "q1", "L2" -> "q2")
  pure val REC_KEY = Map("A" -> "recA", "B" -> "recB", "C" -> "recC")

  // §9.7: every execution acquires its limits in one global order. `unordered` breaks it for B.
  pure def needs(e: str): List[str] =
    if (e == "C") ["L2"] else if (e == "B" and BROKEN == "unordered") ["L2", "L1"] else ["L1", "L2"]

  // A decision taken at begin: admit (take, queueAt) or release (limit -> receiver, "" = none).
  type Plan = { kind: str, take: Set[str], queueAt: str, handTo: str -> str }
  pure val NO_PLAN: Plan = { kind: "", take: Set(), queueAt: "", handTo: LIMITS.mapBy(_ => "") }
  type Exec = { phase: str, held: Set[str], waitingOn: str, txn: Txn, plan: Plan }
  type Limit = { held: int, queue: List[str] }
  type State = { version: int, lastWrite: str -> int, ex: str -> Exec, lim: str -> Limit, outcomes: Set[str] }
  var s: State

  action init = s' = {
    version: 1, lastWrite: KEYS.mapBy(_ => 1),
    ex: EXECS.mapBy(_ => { phase: "Idle", held: Set(), waitingOn: "", txn: IDLE, plan: NO_PLAN }),
    lim: LIMITS.mapBy(_ => { held: 0, queue: [] }),
    outcomes: Set(),
  }

  pure def tag(st: State, t: str): State = st.with("outcomes", st.outcomes.union(Set(t)))
  pure def commitAt(st: State, written: Set[str]): State =
    st.with("version", st.version + 1).with("lastWrite", bump(st.lastWrite, st.version + 1, written))
  pure def setEx(st: State, e: str, x: Exec): State = st.with("ex", st.ex.set(e, x))
  pure def setLim(st: State, l: str, x: Limit): State = st.with("lim", st.lim.set(l, x))
  pure def missing(st: State, e: str): List[str] = needs(e).select(l => not(st.ex.get(e).held.contains(l)))
  pure def idleTxns(st: State): bool = EXECS.forall(e => not(st.ex.get(e).txn.active))

  // §9.7 admit: read each missing limiter in order with a conflict; stop at the first full one.
  pure def admitPlan(st: State, e: str): Plan =
    missing(st, e).foldl(NO_PLAN.with("kind", "admit"), (p, l) =>
      if (p.queueAt != "") p
      else if (st.lim.get(l).held < 1) p.with("take", p.take.union(Set(l)))
      else p.with("queueAt", l))
  pure def admitReads(st: State, e: str, p: Plan): Set[str] =
    p.take.union(if (p.queueAt == "") Set() else Set(p.queueAt)).map(l => LIM_KEY.get(l))
      .union(Set(REC_KEY.get(e)))
  // Room: write each limiter (held + 1). Full: append a waiting row (bumps qN, not limN).
  pure def applyAdmit(st: State, e: str, p: Plan, roomPhase: str): State = {
    val x = st.ex.get(e)
    val taken = p.take.fold(st, (acc, l) => setLim(acc, l, acc.lim.get(l).with("held", acc.lim.get(l).held + 1)))
    val queued = if (p.queueAt == "") taken
      else setLim(taken, p.queueAt, taken.lim.get(p.queueAt).with("queue", taken.lim.get(p.queueAt).queue.append(e)))
    val written = p.take.map(l => LIM_KEY.get(l)).union(Set(REC_KEY.get(e)))
      .union(if (p.queueAt == "") Set() else Set(Q_KEY.get(p.queueAt)))
    setEx(commitAt(queued, written), e, x.with("held", x.held.union(p.take))
      .with("phase", if (p.queueAt == "") roomPhase else "Queued").with("waitingOn", p.queueAt)
      .with("txn", IDLE).with("plan", NO_PLAN))
  }

  // §9.7 decide_release for one limit: hand over to the queue head when its record is Queued on it.
  pure def receiver(st: State, l: str): str = {
    val q = st.lim.get(l).queue
    if (q.length() == 0) "" else {
      val h = st.ex.get(q[0])
      if (h.phase == "Queued" and h.waitingOn == l) q[0] else ""
    }
  }
  // The head range read conflicts on the whole queue key: coarser than §11.2's
  // [queue start, taken key], so a tail append also aborts a handover (conservative).
  pure def releaseReads(st: State, l: str): Set[str] = {
    val q = st.lim.get(l).queue
    val queueRead = if (q.length() == 0 and BROKEN == "emptyQueueNoConflict") Set() else Set(Q_KEY.get(l))
    Set(LIM_KEY.get(l)).union(queueRead).union(if (q.length() == 0) Set() else Set(REC_KEY.get(q[0])))
  }
  pure def releaseWrites(l: str, dest: str): Set[str] =
    if (dest == "") Set(LIM_KEY.get(l)) else Set(Q_KEY.get(l), REC_KEY.get(dest))
  // Hand over: delete the head's row, give it the slot, held unchanged; it runs here when it
  // now holds every limit (a local permit), otherwise it is Ready and its claim admits the
  // rest. Otherwise held - 1. Staged only: the caller commits the whole transaction once.
  pure def stageRelease(st: State, l: str, dest: str): State =
    if (dest == "") setLim(st, l, st.lim.get(l).with("held", st.lim.get(l).held - 1))
    else {
      val x = st.ex.get(dest)
      val held = x.held.union(Set(l))
      val moved = setLim(st, l, st.lim.get(l).with("queue", st.lim.get(l).queue.tail()))
      tag(setEx(moved, dest, x.with("held", held).with("waitingOn", "")
        .with("phase", if (needs(dest).foldl(true, (ok, m) => ok and held.contains(m))) "Running" else "Ready")), "handover")
    }
  // Reverse acquisition order (§9.7 release_limits).
  pure def releaseOrder(e: str): List[str] = needs(e).foldl([], (acc, l) => [l].concat(acc))
  // Release every held limit, deciding each on the state staged so far; returns the keys written.
  pure def releaseAll(st: State, e: str): { st: State, written: Set[str] } =
    releaseOrder(e).foldl({ st: st, written: Set() }, (acc, l) =>
      if (acc.st.ex.get(e).held.contains(l)) {
        val dest = receiver(acc.st, l)
        { st: stageRelease(acc.st, l, dest), written: acc.written.union(releaseWrites(l, dest)) }
      } else acc)

  // §9.7 admit of a started execution (Idle), and §9.15 claim of a Ready one: both read each
  // missing limiter with a conflict; a claim may queue again at a later limit.
  action admitBegin(e: str): bool = {
    val x = s.ex.get(e)
    val p = admitPlan(s, e).with("kind", if (x.phase == "Ready") "claim" else "admit")
    all {
      Set("Idle", "Ready").contains(x.phase), not(x.txn.active),
      s' = setEx(s, e, x.with("txn", { active: true, readVersion: s.version, conflictReads: admitReads(s, e, p) })
        .with("plan", p)),
    }
  }
  action admitCommit(e: str): bool = {
    val x = s.ex.get(e)
    val freed = x.plan.queueAt != "" and s.lim.get(x.plan.queueAt).held < 1
    val after = applyAdmit(s, e, x.plan, if (x.plan.kind == "claim") "Running" else "Ready")
    all {
      x.txn.active, Set("admit", "claim").contains(x.plan.kind), s.version < MAX_VERSION,
      s' = if (aborts(s.lastWrite, x.txn))
          tag(setEx(s, e, x.with("txn", IDLE).with("plan", NO_PLAN)), if (freed) "enqueue_aborted" else "admit_aborted")
        else if (x.plan.kind == "claim" and x.plan.queueAt != "" and x.plan.queueAt != needs(e)[0])
          tag(after, "requeued_second")
        else after,
    }
  }
  // §9.7 decide_release at the end of a Running execution.
  action endBegin(e: str): bool = {
    val held = needs(e).select(l => s.ex.get(e).held.contains(l))
    all {
      s.ex.get(e).phase == "Running", not(s.ex.get(e).txn.active),
      s' = setEx(s, e, s.ex.get(e).with("txn", { active: true, readVersion: s.version,
          conflictReads: held.foldl(Set(REC_KEY.get(e)), (acc, l) => acc.union(releaseReads(s, l))) })
        .with("plan", NO_PLAN.with("kind", "end").with("handTo", LIMITS.mapBy(l => receiver(s, l))))),
    }
  }
  action endCommit(e: str): bool = {
    val x = s.ex.get(e)
    val released = releaseOrder(e).foldl({ st: s, written: Set() }, (acc, l) =>
      if (x.held.contains(l)) {
        val dest = x.plan.handTo.get(l)
        { st: stageRelease(acc.st, l, dest), written: acc.written.union(releaseWrites(l, dest)) }
      } else acc)
    all {
      x.txn.active, x.plan.kind == "end", s.version < MAX_VERSION,
      s' = if (aborts(s.lastWrite, x.txn)) tag(setEx(s, e, x.with("txn", IDLE).with("plan", NO_PLAN)), "end_aborted")
        else setEx(commitAt(released.st, released.written.union(Set(REC_KEY.get(e)))), e,
          x.with("phase", "Completed").with("held", Set()).with("txn", IDLE).with("plan", NO_PLAN)),
    }
  }
  // §6.1: cancel deletes the waiting row and releases held limits, in one transaction.
  action cancel(e: str): bool = {
    val x = s.ex.get(e)
    val unqueued = if (x.phase != "Queued") s
      else setLim(s, x.waitingOn, s.lim.get(x.waitingOn).with("queue", s.lim.get(x.waitingOn).queue.select(w => w != e)))
    val keeps = BROKEN == "cancelKeepsHeld" and x.phase == "Queued"
    val released = if (keeps) { st: unqueued, written: Set() } else releaseAll(unqueued, e)
    val written = released.written.union(Set(REC_KEY.get(e)))
      .union(if (x.phase == "Queued") Set(Q_KEY.get(x.waitingOn)) else Set())
    val done = setEx(commitAt(released.st, written), e,
      x.with("phase", "Cancelled").with("held", Set()).with("waitingOn", ""))
    all {
      Set("Queued", "Ready").contains(x.phase), not(x.txn.active), s.version < MAX_VERSION,
      s' = if (x.held.size() > 0 and not(keeps)) tag(done, "cancel_released") else done,
    }
  }
  action idle = all {
    s.version >= MAX_VERSION or EXECS.forall(e => Set("Completed", "Cancelled").contains(s.ex.get(e).phase)),
    s' = s,
  }

  action step = {
    nondet e = EXECS.oneOf()
    any { admitBegin(e), admitCommit(e), endBegin(e), endCommit(e), cancel(e), idle }
  }

  // ------------------------------------------------------------ invariants
  val phaseKnown = EXECS.forall(e => PHASES.contains(s.ex.get(e).phase))
  val capacityRespected = LIMITS.forall(l => s.lim.get(l).held <= 1)
  val heldMatchesHolders = LIMITS.forall(l => s.lim.get(l).held == EXECS.filter(e => s.ex.get(e).held.contains(l)).size())
  val noDeadlock = not(EXECS.exists(a => EXECS.exists(b => a != b and LIMITS.exists(l => LIMITS.exists(m => all {
    l != m, s.ex.get(a).held.contains(l), s.ex.get(a).waitingOn == m,
    s.ex.get(b).held.contains(m), s.ex.get(b).waitingOn == l,
  })))))
  val noStrandedWaiter = idleTxns(s) implies LIMITS.forall(l => s.lim.get(l).held == 0 implies
    not(EXECS.exists(e => s.ex.get(e).phase == "Queued" and s.ex.get(e).waitingOn == l)))
  val inv = all { phaseKnown, capacityRespected, heldMatchesHolders, noDeadlock, noStrandedWaiter }

  // ------------------------------------------------------------- witnesses
  val handoverWitness = s.outcomes.contains("handover")
  val enqueueAbortedWitness = s.outcomes.contains("enqueue_aborted")
  val requeuedAtSecondLimitWitness = s.outcomes.contains("requeued_second")
  val cancelReleasedWitness = s.outcomes.contains("cancel_released")

  // ---------------------------------------------------------------- tests
  // B runs on both limits, A queues at L1; B's end hands L1 to A.
  run handoverTest = init.then(admitBegin("B")).then(admitCommit("B")).then(admitBegin("B")).then(admitCommit("B"))
    .then(admitBegin("A")).then(admitCommit("A")).then(endBegin("B")).then(endCommit("B"))
    .expect(inv and handoverWitness and s.ex.get("A").phase == "Ready" and s.ex.get("A").held == Set("L1"))
  // A reads L1 full and B's end frees it before A's enqueue commits: the enqueue aborts.
  run enqueueAbortedTest = init.then(admitBegin("B")).then(admitCommit("B")).then(admitBegin("B")).then(admitCommit("B"))
    .then(admitBegin("A")).then(endBegin("B")).then(endCommit("B")).then(admitCommit("A"))
    .expect(inv and enqueueAbortedWitness and s.ex.get("A").phase == "Idle")
  // A gets L1 by handover, but C holds L2: A's claim queues it again at L2.
  run requeuedAtSecondLimitTest = init.then(admitBegin("B")).then(admitCommit("B")).then(admitBegin("B")).then(admitCommit("B"))
    .then(admitBegin("A")).then(admitCommit("A")).then(endBegin("B")).then(endCommit("B"))
    .then(admitBegin("C")).then(admitCommit("C")).then(admitBegin("C")).then(admitCommit("C")).then(admitBegin("A")).then(admitCommit("A"))
    .expect(inv and requeuedAtSecondLimitWitness and s.ex.get("A").waitingOn == "L2")
  run cancelReleasedTest = init.then(admitBegin("A")).then(admitCommit("A")).then(cancel("A"))
    .expect(inv and cancelReleasedWitness and s.lim.get("L1").held == 0)
}
module execution_handover { import execution_handover_model(BROKEN = "none").* }
module execution_handover_emptyQueueNoConflict { import execution_handover_model(BROKEN = "emptyQueueNoConflict").* }
module execution_handover_unordered { import execution_handover_model(BROKEN = "unordered").* }
module execution_handover_cancelKeepsHeld { import execution_handover_model(BROKEN = "cancelKeepsHeld").* }
