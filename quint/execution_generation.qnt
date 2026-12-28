/// Supplemental design model for D1/D3/D4/D5/D6/D15, plan §§9.5,
/// 9.12–9.13 and 9.17. One address, two invocation lifetimes and the same
/// epoch in both. Native decisions below are atomic fresh protected reads;
/// pinned transaction conflict behavior is covered by execution_fence.
/// Old work is captured before purge. Child ids are represented as the
/// (parent address, generation, command index) tuple; only generation varies.
module execution_generation_model {
  const BROKEN: str
  var generation: int
  var epoch: int
  var present: bool
  var savedGeneration: int
  var savedEpoch: int
  var pending: Set[str]
  var changedBy: Set[str]
  var outcomes: Set[str]
  var accepted: Set[str]
  var rejected: Set[str]
  var childGenerations: Set[int]

  pure val WORK = Set("owner", "receipt", "caller", "subscriber", "promise", "sleep", "kill")
  action init = all {
    generation' = 1, epoch' = 1, present' = true,
    savedGeneration' = 1, savedEpoch' = 1, pending' = WORK,
    changedBy' = Set(), outcomes' = Set(), accepted' = Set(), rejected' = Set(), childGenerations' = Set(),
  }
  action purge = all {
    present, generation == 1,
    present' = false, generation' = generation, epoch' = epoch,
    savedGeneration' = savedGeneration, savedEpoch' = savedEpoch,
    pending' = pending, changedBy' = changedBy, accepted' = accepted, rejected' = rejected,
    outcomes' = outcomes.union(Set("purged")), childGenerations' = childGenerations,
  }
  action restart = all {
    not(present), generation == 1,
    present' = true, generation' = 2, epoch' = 1,
    savedGeneration' = savedGeneration, savedEpoch' = savedEpoch,
    pending' = pending, changedBy' = changedBy, accepted' = accepted, rejected' = rejected,
    outcomes' = outcomes.union(Set("reused")), childGenerations' = childGenerations,
  }
  action deliver(kind: str): bool = {
    val matches = generation == savedGeneration or BROKEN == kind
    val isAccepted = present and matches and
      (if (Set("owner", "receipt").contains(kind)) epoch == savedEpoch else true)
    all {
      present, pending.contains(kind),
      pending' = pending.exclude(Set(kind)),
      changedBy' = if (isAccepted and generation != savedGeneration) changedBy.union(Set(kind)) else changedBy,
      outcomes' = outcomes,
      accepted' = if (isAccepted) accepted.union(Set(kind)) else accepted,
      rejected' = if (isAccepted) rejected else rejected.union(Set(kind)),
      generation' = generation, epoch' = epoch, present' = present,
      savedGeneration' = savedGeneration, savedEpoch' = savedEpoch,
      childGenerations' = childGenerations,
    }
  }
  action createChild = {
    val idGeneration = if (BROKEN == "child") 0 else generation
    all {
      present, not(outcomes.contains((if (generation == 1) "child_1" else "child_2"))),
      childGenerations' = childGenerations.union(Set(idGeneration)),
      outcomes' = outcomes.union(Set((if (generation == 1) "child_1" else "child_2"))),
      pending' = pending, changedBy' = changedBy, accepted' = accepted, rejected' = rejected,
      generation' = generation, epoch' = epoch, present' = present,
      savedGeneration' = savedGeneration, savedEpoch' = savedEpoch,
    }
  }
  action idle = all {
    generation' = generation, epoch' = epoch, present' = present,
    savedGeneration' = savedGeneration, savedEpoch' = savedEpoch,
    pending' = pending, changedBy' = changedBy, accepted' = accepted, rejected' = rejected, outcomes' = outcomes,
    childGenerations' = childGenerations,
  }
  action step = any { purge, restart, createChild, idle,
    nondet kind = WORK.oneOf()
    deliver(kind),
  }
  val replacementUnchanged = changedBy == Set()
  val childrenDistinct = outcomes.contains("child_1") and outcomes.contains("child_2") implies childGenerations.size() == 2
  val inv = replacementUnchanged and childrenDistinct
  val ownerRejected = generation == 2 and rejected.contains("owner")
  val receiptRejected = generation == 2 and rejected.contains("receipt")
  val callerRejected = generation == 2 and rejected.contains("caller")
  val subscriberRejected = generation == 2 and rejected.contains("subscriber")
  val promiseRejected = generation == 2 and rejected.contains("promise")
  val sleepRejected = generation == 2 and rejected.contains("sleep")
  val killRejected = generation == 2 and rejected.contains("kill")
  val childrenCreated = outcomes.contains("child_1") and outcomes.contains("child_2")
  val matchingAccepted = generation == 1 and accepted.contains("owner") and accepted.contains("caller")
  run reusedEpochRejectsOwner = init.then(purge).then(restart).then(deliver("owner")).expect(inv and ownerRejected)
  run childrenAcrossLifetimes = init.then(createChild).then(purge).then(restart).then(createChild).expect(inv and childrenCreated)
}
module execution_generation { import execution_generation_model(BROKEN = "none").* }
module execution_generation_owner { import execution_generation_model(BROKEN = "owner").* }
module execution_generation_receipt { import execution_generation_model(BROKEN = "receipt").* }
module execution_generation_caller { import execution_generation_model(BROKEN = "caller").* }
module execution_generation_subscriber { import execution_generation_model(BROKEN = "subscriber").* }
module execution_generation_promise { import execution_generation_model(BROKEN = "promise").* }
module execution_generation_sleep { import execution_generation_model(BROKEN = "sleep").* }
module execution_generation_kill { import execution_generation_model(BROKEN = "kill").* }
module execution_generation_child { import execution_generation_model(BROKEN = "child").* }
