/// Whole-operation replay of the canonical two-limit handover decisions.
module execution_handover_mbt {
  import execution_handover_model.* from "execution_handover"
  import execution_handover_model(BROKEN = "none").*
  type Replay = Prepare | Reset | Admit({index: int}) | Claim({index: int}) | End({index: int}) | Cancel({index: int})
  type View = { phases: List[str], held: List[int], heads: List[int] }
  var replay: Replay
  var pending: Replay
  var mbtState: View
  var mbtAnswer: str
  pure val IDS = ["A", "B", "C"]
  pure def index(e: str): int = if (e == "A") 0 else if (e == "B") 1 else 2
  pure def project(st: State): View = {
    phases: IDS.foldl([], (acc, e) => acc.append(if (st.ex.get(e).phase == "Cancelled") "Completed" else st.ex.get(e).phase)),
    held: IDS.foldl([], (acc, e) => acc.append(st.ex.get(e).held.size())),
    heads: ["L1", "L2"].foldl([], (acc, l) => acc.append(if (st.lim.get(l).queue.length() == 0) -1 else index(st.lim.get(l).queue[0]))),
  }
  // Quint emits intermediate then-states in replay traces. Prepare leaves the
  // observed store unchanged; only observe executes the completed operation.
  action observe = all {
    s' = s, replay' = pending, pending' = pending, mbtState' = project(s),
    mbtAnswer' = match pending {
      | Admit(_) => "Accepted"
      | Claim(c) => if (s.ex.get(IDS[c.index]).phase == "Running") "Claimed" else "Queued"
      | Cancel(_) => "Done"
      | End(_) => "Completed"
      | _ => "NoCall"
    },
  }
  action mbtInit = all { init, replay' = Reset, mbtAnswer' = "NoCall", pending' = Reset, mbtState' = { phases: ["Idle", "Idle", "Idle"], held: [0, 0, 0], heads: [-1, -1] } }
  action mbtStep = {
    nondet e = EXECS.oneOf()
    any {
      if (Set("Idle", "Ready").contains(s.ex.get(e).phase) and s.version < MAX_VERSION) all { admitBegin(e), replay' = Prepare, mbtAnswer' = "NoCall", pending' = pending, mbtState' = mbtState }
        .then(all { admitCommit(e), replay' = Prepare, mbtAnswer' = "NoCall", pending' = if (s.ex.get(e).plan.kind == "claim") Claim({index: index(e)}) else Admit({index: index(e)}), mbtState' = mbtState })
        .then(observe) else all { false, s' = s, replay' = replay, mbtAnswer' = mbtAnswer, pending' = pending, mbtState' = mbtState },
      if (s.ex.get(e).phase == "Running" and s.version < MAX_VERSION) all { endBegin(e), replay' = Prepare, mbtAnswer' = "NoCall", pending' = pending, mbtState' = mbtState }
        .then(all { endCommit(e), replay' = Prepare, mbtAnswer' = "NoCall", pending' = End({index: index(e)}), mbtState' = mbtState })
        .then(observe) else all { false, s' = s, replay' = replay, mbtAnswer' = mbtAnswer, pending' = pending, mbtState' = mbtState },
      if (Set("Queued", "Ready").contains(s.ex.get(e).phase) and s.version < MAX_VERSION) all { cancel(e), replay' = Prepare, mbtAnswer' = "NoCall", pending' = Cancel({index: index(e)}), mbtState' = mbtState }.then(observe) else all { false, s' = s, replay' = replay, mbtAnswer' = mbtAnswer, pending' = pending, mbtState' = mbtState },
      all { s.version >= MAX_VERSION or EXECS.forall(i => Set("Completed", "Cancelled").contains(s.ex.get(i).phase)), mbtInit },
    }
  }
}
