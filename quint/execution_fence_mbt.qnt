/// Replays the real ownership and lease decisions on states reached by the
/// design model, including abandonment and landed or dropped unknown commits.
/// This is decision replay; native commit and retry behavior is tested separately.
module execution_fence_mbt {
  import execution_fence_model.* from "execution_fence"
  import execution_fence_model(EXHAUSTIVE = false, BROKEN = "none").*

  type Answer = { kind: str, commandsDue: int, renewDue: int, resolveKind: str, sequence: int }
  type ReplayStep = Reset | Move | Inspect({ observed: State, node: str })
  var replay: ReplayStep
  var mbtAnswer: Answer
  pure val initialAnswer: Answer = { kind: "Current", commandsDue: LEASE, renewDue: LEASE, resolveKind: "Current", sequence: 1 }

  action mbtInit = all { init, replay' = Reset, mbtAnswer' = initialAnswer }
  action Advance = all { step, replay' = Move, mbtAnswer' = mbtAnswer }
  action Check = {
    nondet observed = Set(s).oneOf()
    nondet node = NODES.oneOf()
    val fence = observed.nodes.get(node).fence
    all {
      s' = s,
      replay' = Inspect({ observed: observed, node: node }),
      mbtAnswer' = {
        kind: judge(observed, node),
        resolveKind: if (fence.leaseDue > observed.now) judge(observed, node) else "Skipped",
        renewDue: if (fence.leaseDue > observed.now) newDue(observed, "renew", fence) else -1,
        commandsDue: newDue(observed, "flush", fence),
        sequence: fence.sequence + 1,
      },
    }
  }
  action mbtStep = any { Advance, Check }
}
