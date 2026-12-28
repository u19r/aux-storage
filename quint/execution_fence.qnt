/// Design model: the execution fence and lease (plan §9.12 commit_flush, resolve_unknown_flush
/// and ExecutionFence::judge, D20 execution lease, §9.8 renewal, §9.17 expire_lease, §10.14,
/// §6.1 kill). One execution, nodes A and B, a logical clock, at most three journal flushes.
/// Commits may end unknown (K6). Node loss is no action: a stalled or crashed node simply takes
/// no further step, and a zombie keeps acting after its lease was taken (K9).
module execution_fence_model {
  const BROKEN: str
  const EXHAUSTIVE: bool

  // ------------------------------------------------ kernel (copy verbatim)
  pure val KEYS = Set("record", "marker")
  type Txn = { active: bool, readVersion: int, conflictReads: Set[str] }
  pure val IDLE: Txn = { active: false, readVersion: 0, conflictReads: Set() }
  pure def aborts(lastWrite: str -> int, txn: Txn): bool =
    txn.conflictReads.exists(k => lastWrite.get(k) > txn.readVersion)
  pure def bump(lastWrite: str -> int, version: int, written: Set[str]): str -> int =
    KEYS.mapBy(k => if (written.contains(k)) version else lastWrite.get(k))
  // ------------------------------------------------------------ end kernel

  pure val PHASES = Set("Running", "Ready", "Completed")
  pure val NODES = Set("A", "B")
  pure val LEASE = 2
  pure val MAX_TIME = if (EXHAUSTIVE) 2 else 6
  pure val MAX_VERSION = if (EXHAUSTIVE) 5 else 16
  pure val MAX_FLUSHES = if (EXHAUSTIVE) 2 else 3
  pure val MAX_UNKNOWN_RESOLUTIONS = 3

  type Record = { epoch: int, phase: str, node: str }
  type Marker = { epoch: int, sequence: int, leaseDue: int }
  type Timer = { present: bool, epoch: int, due: int }
  type Fence = { epoch: int, sequence: int, version: int, leaseDue: int }
  // kind: "" (no operation), "flush" or "renew"; flush: the flush id of the operation.
  type Node = { running: bool, fence: Fence, acked: Set[int], txn: Txn, kind: str, flush: int,
    fresh: bool, unknown: bool, resolutions: int }
  type Limbo = { present: bool, node: str, kind: str, flush: int, txn: Txn, epoch: int, sequence: int, leaseDue: int }
  type Fire = { active: bool, node: str, txn: Txn, timer: Timer, sawRecord: Record, sawDue: int }
  type State = {
    version: int, lastWrite: str -> int, now: int,
    record: Record, marker: Marker, leaseTimer: Timer,
    journal: List[{ epoch: int, flush: int, recordEpoch: int }], takeovers: List[{ due: int, now: int }],
    nodes: str -> Node, nextFlush: int, limbo: Limbo, fire: Fire, outcomes: Set[str],
    abandonedEpoch: int, claimedEpoch: int,   // ghosts for abandonedResumedWitness (0 = none)
  }
  var s: State

  pure val NO_TIMER: Timer = { present: false, epoch: 0, due: 0 }
  pure def stopped(f: Fence): Node =
    { running: false, fence: f, acked: Set(), txn: IDLE, kind: "", flush: 0, fresh: false, unknown: false, resolutions: 0 }
  pure val NO_LIMBO: Limbo = { present: false, node: "", kind: "", flush: 0, txn: IDLE, epoch: 0, sequence: 0, leaseDue: 0 }
  pure val NO_FIRE: Fire = { active: false, node: "", txn: IDLE, timer: NO_TIMER,
    sawRecord: { epoch: 0, phase: "Ready", node: "" }, sawDue: 0 }

  // A runs epoch 1 (become_running): marker {1, 0}, lease and its timer at LEASE.
  action init = s' = {
    version: 1, lastWrite: KEYS.mapBy(_ => 1), now: 0,
    record: { epoch: 1, phase: "Running", node: "A" }, marker: { epoch: 1, sequence: 0, leaseDue: LEASE },
    leaseTimer: { present: true, epoch: 1, due: LEASE }, journal: [], takeovers: [],
    nodes: NODES.mapBy(n => if (n == "A") stopped({ epoch: 1, sequence: 0, version: 1, leaseDue: LEASE }).with("running", true)
      else stopped({ epoch: 0, sequence: 0, version: 0, leaseDue: 0 })),
    nextFlush: 0, limbo: NO_LIMBO, fire: NO_FIRE, outcomes: Set(), abandonedEpoch: 0, claimedEpoch: 0,
  }

  pure def tag(st: State, t: str): State = st.with("outcomes", st.outcomes.union(Set(t)))
  pure def commitAt(st: State, written: Set[str]): State =
    st.with("version", st.version + 1).with("lastWrite", bump(st.lastWrite, st.version + 1, written))
  pure def setNode(st: State, n: str, x: Node): State = st.with("nodes", st.nodes.set(n, x))

  // ExecutionFence::judge: the record must hold this fence's epoch on this node; then only
  // {epoch, sequence} of the marker is compared (lease_due is ignored).
  pure def judge(st: State, n: str): str = {
    val f = st.nodes.get(n).fence
    val recordOk = BROKEN == "judgeIgnoresRecord" or
      (st.record.epoch == f.epoch and st.record.phase == "Running" and st.record.node == n)
    if (not(recordOk)) "Lost"
    else if (st.marker.epoch == f.epoch and st.marker.sequence == f.sequence + 1) "AlreadyCommitted"
    else if (st.marker.epoch == f.epoch and st.marker.sequence == f.sequence) "Current"
    else "Lost"
  }
  // A Lost verdict ends the run in memory; the record is left to the lease (D20).
  pure def fenced(st: State, n: str): State = {
    val t = tag(st, "fenced")
    setNode(if (st.record.phase == "Completed") tag(t, "fenced_after_kill") else t, n, stopped(st.nodes.get(n).fence))
  }
  // A read-only AlreadyCommitted: ack, advance the fence, and use the read version (§9.12).
  pure def alreadyCommitted(st: State, n: str, t: str): State = {
    val x = st.nodes.get(n)
    tag(setNode(st, n, x.with("acked", if (x.kind == "flush") x.acked.union(Set(x.flush)) else x.acked)
      .with("fence", { epoch: x.fence.epoch, sequence: x.fence.sequence + 1, version: st.version, leaseDue: st.marker.leaseDue })
      .with("kind", "").with("unknown", false).with("fresh", false).with("resolutions", 0).with("txn", IDLE)), t)
  }

  // The marker, lease and timer a flush writes: Renew always extends; a journal flush extends
  // when less than half the lease remains (§6.1 extend_lease).
  pure def newDue(st: State, kind: str, f: Fence): int =
    if (kind == "renew" or 2 * (f.leaseDue - st.now) < LEASE) st.now + LEASE else f.leaseDue
  pure def applyFlush(st: State, kind: str, flush: int, epoch: int, sequence: int, due: int): State = {
    val written = commitAt(st, Set("marker")).with("marker", { epoch: epoch, sequence: sequence + 1, leaseDue: due })
    val timed = if (due == st.marker.leaseDue) written else written.with("leaseTimer", { present: true, epoch: epoch, due: due })
    if (kind == "flush") timed.with("journal", st.journal.append({ epoch: epoch, flush: flush, recordEpoch: st.record.epoch }))
    else timed
  }

  // §9.12 commit_flush: the first try is pinned at the fence version and only adds conflicts on
  // the record and the marker; a later try is fresh, reads both and judges first.
  action beginOp(n: str, kind: str): bool = {
    val x = s.nodes.get(n)
    val id = if (x.kind == kind) x.flush else if (kind == "flush") s.nextFlush + 1 else 0
    val op = s.with("nextFlush", if (kind == "flush" and x.kind == "") id else s.nextFlush)
    val started = x.with("kind", kind).with("flush", id)
    val pinnedReads = Set("record")
      .union(if (BROKEN == "noMarkerConflict") Set() else Set("marker"))
    val verdict = if (x.fresh and BROKEN != "freshRetrySkipsFence") judge(s, n) else "Current"
    all {
      x.running, not(x.txn.active), not(x.unknown), x.kind == kind or x.kind == "",
      kind == "renew" or x.kind == "flush" or s.nextFlush < MAX_FLUSHES,
      s' = if (verdict == "Lost") fenced(op, n)
        else if (verdict == "AlreadyCommitted") alreadyCommitted(setNode(op, n, started), n, "fresh_already_committed")
        else setNode(op, n, started.with("txn", { active: true,
          readVersion: if (x.fresh) s.version else x.fence.version,
          conflictReads: if (x.fresh) KEYS else pinnedReads })),
    }
  }
  action flushBegin(n: str): bool = beginOp(n, "flush")
  action renewBegin(n: str): bool = beginOp(n, "renew")   // §9.8 FlushKind::Renew

  action commitOpWith(n: str, outcome: str): bool = {
    val x = s.nodes.get(n)
    val due = newDue(s, x.kind, x.fence)
    val applied = applyFlush(s, x.kind, x.flush, x.fence.epoch, x.fence.sequence, due)
    all {
      x.txn.active, s.version < MAX_VERSION, outcome != "limbo" or not(s.limbo.present),
      s' = if (aborts(s.lastWrite, x.txn))
          tag(setNode(s, n, x.with("txn", IDLE).with("fresh", true)),
            if (s.record.epoch != x.fence.epoch) "zombie_fenced" else "flush_aborted")
        else if (outcome == "ok") {
          val done = setNode(applied, n, x.with("txn", IDLE).with("kind", "").with("fresh", false).with("resolutions", 0)
            .with("acked", if (x.kind == "flush") x.acked.union(Set(x.flush)) else x.acked)
            .with("fence", { epoch: x.fence.epoch, sequence: x.fence.sequence + 1, version: applied.version, leaseDue: due }))
          val renewed = if (x.kind == "renew") tag(done, "renewed") else done
          if (x.kind == "flush" and x.fence.epoch == s.claimedEpoch and s.abandonedEpoch > 0
            and s.abandonedEpoch < x.fence.epoch) tag(renewed, "abandoned_resumed")
          else renewed
        }
        else if (outcome == "landed") setNode(applied, n, x.with("txn", IDLE).with("unknown", true))
        else setNode(s, n, x.with("txn", IDLE).with("unknown", true)).with("limbo", { present: true, node: n,
          kind: x.kind, flush: x.flush, txn: x.txn, epoch: x.fence.epoch, sequence: x.fence.sequence, leaseDue: due }),
    }
  }
  action commitOp(n: str): bool = { nondet outcome = Set("ok", "landed", "limbo").oneOf()  commitOpWith(n, outcome) }
  // K6: an unknown commit lands later (if its reads are still current) or never.
  action land = all {
    s.limbo.present, s.version < MAX_VERSION,
    s' = if (aborts(s.lastWrite, s.limbo.txn)) tag(s.with("limbo", NO_LIMBO), "late_landing_aborted")
      else applyFlush(s, s.limbo.kind, s.limbo.flush, s.limbo.epoch, s.limbo.sequence, s.limbo.leaseDue).with("limbo", NO_LIMBO),
  }
  action drop = all { s.limbo.present, s' = s.with("limbo", NO_LIMBO) }
  // The run ends in memory; the record stays Running until its lease expires (D20).
  pure def abandoned(st: State, n: str): State = {
    val f = st.nodes.get(n).fence
    val owned = st.record.epoch == f.epoch and st.record.phase == "Running" and st.record.node == n
    tag(setNode(st, n, stopped(f)), "abandoned").with("abandonedEpoch", if (owned) f.epoch else st.abandonedEpoch)
  }
  // §9.12 resolve_unknown_flush: a fresh read of record and marker, then judge.
  action resolveUnknown(n: str): bool = {
    val x = s.nodes.get(n)
    val verdict = judge(s, n)
    all {
      x.running, x.unknown,
      s' = if (verdict == "Lost") fenced(s, n)
        else if (verdict == "AlreadyCommitted") alreadyCommitted(s, n, "unknown_already_committed")
        else if (x.resolutions + 1 >= MAX_UNKNOWN_RESOLUTIONS) abandoned(s, n)
        else tag(setNode(s, n, x.with("unknown", false).with("fresh", true).with("resolutions", x.resolutions + 1)), "unknown_retried"),
    }
  }
  // §9.8 fail_attempt on a storage error: the run ends in memory; the record stays Running.
  action abandon(n: str): bool = all {
    s.nodes.get(n).running, not(s.nodes.get(n).txn.active),
    s' = abandoned(s, n),
  }

  // become_running on node m at epoch + 1 (claim, or a lease takeover with a permit).
  pure def becomeRunning(st: State, m: str, timer: bool): State = {
    val e = st.record.epoch + 1
    val written = commitAt(st, KEYS)
    setNode(written.with("record", { epoch: e, phase: "Running", node: m })
      .with("marker", { epoch: e, sequence: 0, leaseDue: st.now + LEASE })
      .with("leaseTimer", if (timer) { present: true, epoch: e, due: st.now + LEASE } else NO_TIMER), m,
      stopped({ epoch: e, sequence: 0, version: written.version, leaseDue: st.now + LEASE })
        .with("running", true).with("acked", st.nodes.get(m).acked))
  }
  // §9.17 expire_lease, fired by node m's shard runner through the ordinary timer path.
  action fireBegin(m: str): bool = all {
    s.leaseTimer.present, s.leaseTimer.due <= s.now, not(s.fire.active),
    s' = s.with("fire", { active: true, node: m, timer: s.leaseTimer, sawRecord: s.record, sawDue: s.marker.leaseDue,
      txn: { active: true, readVersion: s.version,
        conflictReads: if (BROKEN == "fireSnapshotMarker") Set("record") else KEYS } }),
  }
  action fireCommitAs(toRunning: bool): bool = {
    val f = s.fire
    val expired = f.sawRecord.epoch == f.timer.epoch and f.sawRecord.phase == "Running" and f.sawDue <= s.now
    val log = s.with("takeovers", s.takeovers.append({ due: s.marker.leaseDue, now: s.now })).with("fire", NO_FIRE)
    all {
      f.active, s.version < MAX_VERSION,
      s' = if (aborts(s.lastWrite, f.txn))
          tag(s.with("fire", NO_FIRE), if (s.marker.leaseDue != f.sawDue) "renew_aborts_fire" else "fire_aborted")
        else if (not(expired))
          commitAt(s, Set()).with("fire", NO_FIRE).with("leaseTimer", if (s.leaseTimer == f.timer) NO_TIMER else s.leaseTimer)
        else if (toRunning and not(s.nodes.get(f.node).running)) tag(becomeRunning(log, f.node, true), "taken_over")
        else {
          val e = s.record.epoch + 1
          tag(commitAt(log, KEYS).with("record", { epoch: e, phase: "Ready", node: "" })
            .with("marker", { epoch: e, sequence: 0, leaseDue: 0 }).with("leaseTimer", NO_TIMER), "taken_over")
        },
    }
  }
  action fireCommit = { nondet toRunning = Set(true, false).oneOf()  fireCommitAs(toRunning) }
  // §9.15 claim of a Ready execution.
  action claim(m: str): bool = all {
    s.record.phase == "Ready", not(s.nodes.get(m).running), s.version < MAX_VERSION,
    s' = tag(becomeRunning(s, m, BROKEN != "claimWithoutTimer"), "claimed").with("claimedEpoch", s.record.epoch + 1),
  }
  // §6.1 kill: epoch + 1, Completed, marker {epoch, 0}, timer deleted.
  action kill = all {
    s.record.phase != "Completed", s.version < MAX_VERSION,
    s' = {
      val e = s.record.epoch + 1
      val killed = if (BROKEN == "judgeIgnoresRecord") commitAt(s, Set("record"))
        else commitAt(s, KEYS).with("marker", { epoch: e, sequence: 0, leaseDue: 0 })
      tag(killed.with("record", { epoch: e, phase: "Completed", node: "" }).with("leaseTimer", NO_TIMER), "killed")
    },
  }
  action tick = all { s.now < MAX_TIME, s' = s.with("now", s.now + 1) }
  action idle = all { s.version >= MAX_VERSION or s.now >= MAX_TIME or s.record.phase == "Completed", s' = s }

  action step = {
    nondet n = NODES.oneOf()
    any { tick, flushBegin(n), renewBegin(n), commitOp(n), land, drop, resolveUnknown(n), abandon(n),
      fireBegin(n), fireCommit, claim(n), kill, idle }
  }

  // ------------------------------------------------------------ invariants
  val phaseKnown = PHASES.contains(s.record.phase)
  val exactlyOnce = s.journal.indices().forall(i => s.journal.indices().forall(j =>
    i == j or s.journal[i].flush != s.journal[j].flush))
  val noLostAck = NODES.forall(n => s.nodes.get(n).acked.forall(id => s.journal.indices().exists(i => s.journal[i].flush == id)))
  val noZombieWrite = s.journal.indices().forall(i => s.journal[i].epoch == s.journal[i].recordEpoch)
  val singleOwner = NODES.filter(n => s.nodes.get(n).running and s.nodes.get(n).fence.epoch == s.record.epoch).size() <= 1
  val noLiveTakeover = s.takeovers.indices().forall(i => s.takeovers[i].due <= s.takeovers[i].now)
  val leaseTimerMatches = s.record.phase == "Running" implies
    (s.leaseTimer.present and s.leaseTimer.epoch == s.record.epoch and s.leaseTimer.due == s.marker.leaseDue)
  val inv = all { phaseKnown, exactlyOnce, noLostAck, noZombieWrite, singleOwner, noLiveTakeover, leaseTimerMatches }

  // ------------------------------------------------------------- witnesses
  val unknownAlreadyCommittedWitness = s.outcomes.contains("unknown_already_committed")
  val unknownRetriedWitness = s.outcomes.contains("unknown_retried")
  val lateLandingAbortedWitness = s.outcomes.contains("late_landing_aborted")
  val fencedAfterKillWitness = s.outcomes.contains("fenced_after_kill")
  val renewAbortsFireWitness = s.outcomes.contains("renew_aborts_fire")
  val abandonedResumedWitness = s.outcomes.contains("abandoned_resumed")
  val zombieFencedWitness = s.outcomes.contains("zombie_fenced")

  // ---------------------------------------------------------------- tests
  run unknownAlreadyCommittedTest = init.then(flushBegin("A")).then(commitOpWith("A", "landed")).then(resolveUnknown("A"))
    .expect(inv and unknownAlreadyCommittedWitness and s.nodes.get("A").acked == Set(1) and s.journal.length() == 1)
  run unknownRetriedTest = init.then(flushBegin("A")).then(commitOpWith("A", "limbo")).then(resolveUnknown("A"))
    .then(flushBegin("A")).then(commitOpWith("A", "ok")).then(land)
    .expect(inv and unknownRetriedWitness and lateLandingAbortedWitness and s.journal.length() == 1)
  run fencedAfterKillTest = init.then(flushBegin("A")).then(commitOpWith("A", "landed")).then(kill).then(resolveUnknown("A"))
    .expect(inv and fencedAfterKillWitness and not(s.nodes.get("A").running))
  run renewAbortsFireTest = init.then(tick).then(tick).then(fireBegin("B")).then(renewBegin("A"))
    .then(commitOpWith("A", "ok")).then(fireCommitAs(true))
    .expect(inv and renewAbortsFireWitness and s.record.node == "A")
  run abandonedResumedTest = init.then(abandon("A")).then(tick).then(tick).then(fireBegin("B")).then(fireCommitAs(false))
    .then(claim("B")).then(flushBegin("B")).then(commitOpWith("B", "ok"))
    .expect(inv and abandonedResumedWitness and s.journal.length() == 1)
  run zombieFencedTest = init.then(tick).then(tick).then(fireBegin("B")).then(fireCommitAs(true))
    .then(flushBegin("A")).then(commitOpWith("A", "ok"))
    .expect(inv and zombieFencedWitness and s.journal.length() == 0)
}
module execution_fence { import execution_fence_model(EXHAUSTIVE = false, BROKEN = "none").* }
module execution_fence_judgeIgnoresRecord { import execution_fence_model(EXHAUSTIVE = false, BROKEN = "judgeIgnoresRecord").* }
module execution_fence_noMarkerConflict { import execution_fence_model(EXHAUSTIVE = false, BROKEN = "noMarkerConflict").* }
module execution_fence_freshRetrySkipsFence { import execution_fence_model(EXHAUSTIVE = false, BROKEN = "freshRetrySkipsFence").* }
module execution_fence_fireSnapshotMarker { import execution_fence_model(EXHAUSTIVE = false, BROKEN = "fireSnapshotMarker").* }
module execution_fence_claimWithoutTimer { import execution_fence_model(EXHAUSTIVE = false, BROKEN = "claimWithoutTimer").* }
// The finite check covers expiry, takeover, a resumed flush and competing late commits.
// Sampling and store replays keep the longer traces from the design guide.
module execution_fence_exhaustive { import execution_fence_model(EXHAUSTIVE = true, BROKEN = "none").* }
