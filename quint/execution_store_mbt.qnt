/// Native whole-operation replay of the canonical ownership model.
module execution_store_mbt {
  import execution_fence_model.* from "execution_fence"
  import execution_fence_model(EXHAUSTIVE = false, BROKEN = "none").*
  type Replay = Reset | Start | Commands | Renew | Abandon | Tick | FireLease | ClaimReady | Kill | UnknownLanded | UnknownDropped | RenewRace | LateLanding
  type View = { running: bool, started: bool, now: int, sequence: int, due: int, entries: int, epoch: int, ready: bool }
  var replay: Replay
  var started: bool
  var mbtState: View
  var mbtAnswer: str
  pure def readView(s: State, started: bool): View = { running: started and s.record.phase == "Running" and NODES.exists(n => s.nodes.get(n).running), started: started,
    now: s.now, sequence: if (started) s.marker.sequence else 0,
    due: if (started) s.marker.leaseDue else 0, entries: if (started) s.journal.length() + 1 else 0, epoch: if (started) s.record.epoch else 0, ready: started and s.record.phase == "Ready" }
  action mbtInit = all { init, replay' = Reset, mbtAnswer' = "NoCall", started' = false, mbtState' = { running: false, started: false, now: 0, sequence: 0, due: 0, entries: 0, epoch: 0, ready: false } }
  action commit(kind: str, unknown: int): bool = {
    val node = if (s.record.node == "B") "B" else "A"
    val fence = s.nodes.get(node).fence
    val due = newDue(s, kind, fence)
    val applied = applyFlush(s, kind, s.nextFlush + 1, fence.epoch, fence.sequence, due)
    all { started, s.record.phase != "Completed", s.nodes.get(node).running, s.now < fence.leaseDue, unknown != 3 or due > fence.leaseDue,
      replay' = if (unknown == 4) LateLanding else if (unknown == 3) RenewRace else if (unknown == 1) UnknownLanded else if (unknown == 2) UnknownDropped else if (kind == "flush") Commands else Renew,
      started' = started,
      mbtAnswer' = "Running",
      mbtState' = readView(applied, true),
      s' = setNode(applied.with("nextFlush", s.nextFlush + 1), node,
        s.nodes.get(node).with("fence", fence.with("sequence", fence.sequence + 1).with("leaseDue", due))),
    }
  }
  action mbtStep = any {
    all { not(started), replay' = Start, mbtAnswer' = "RunHere", started' = true, s' = s, mbtState' = readView(s, true) },
    commit("flush", 0), commit("flush", 1), commit("flush", 2), commit("flush", 4), commit("renew", 0), commit("renew", 3),
    all { started, s.record.phase != "Completed", replay' = Kill, mbtAnswer' = "Done", started' = started, kill,
      mbtState' = { running: false, started: true, now: s.now, sequence: 0, due: 0,
        entries: s.journal.length() + 1, epoch: s.record.epoch + 1, ready: false } },
    all { started, NODES.forall(n => not(s.nodes.get(n).running)), s.record.phase == "Running", s.leaseTimer.present, s.leaseTimer.due <= s.now,
      replay' = FireLease, mbtAnswer' = "NoTakeover", started' = started,
      s' = commitAt(s, KEYS).with("record", { epoch: s.record.epoch + 1, phase: "Ready", node: "" })
        .with("marker", { epoch: s.record.epoch + 1, sequence: 0, leaseDue: 0 }).with("leaseTimer", NO_TIMER),
      mbtState' = { running: false, started: true, now: s.now, sequence: 0, due: 0, entries: s.journal.length() + 1, epoch: s.record.epoch + 1, ready: true } },
    all { started, s.record.phase == "Ready", replay' = ClaimReady, mbtAnswer' = "Claimed", started' = started,
      s' = becomeRunning(s, "B", true), mbtState' = readView(becomeRunning(s, "B", true), true) },
    all { started, s.record.phase != "Completed", NODES.exists(n => s.nodes.get(n).running), replay' = Abandon, mbtAnswer' = "NoCall", started' = started, s' = abandoned(s, if (s.record.node == "B") "B" else "A"), mbtState' = readView(abandoned(s, if (s.record.node == "B") "B" else "A"), true) },
    all { started, replay' = Tick, mbtAnswer' = "NoCall", started' = started, tick, mbtState' = readView(s.with("now", s.now + 1), true) },
  }
}
