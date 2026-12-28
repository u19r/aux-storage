/// Two runners cache the same due timer. A pinned read may still see a row
/// deleted by the other runner: its protected read must abort at commit.
/// After abort the hint is checked again against the current stored timer.
/// Plan §9.17: timer deletion and its effect belong to one transaction.
module execution_timer_fire_model {
  const BROKEN: str
  type Fire = { active: bool, version: int, timer: int, generation: int }
  pure val IDLE: Fire = { active: false, version: 0, timer: 0, generation: 0 }
  type State = {
    version: int, timerWrite: int, timer: int, generation: int,
    fires: int -> Fire, applied: List[int], aborted: bool, rejected: bool,
    replaced: bool, deleted: bool,
  }
  var s: State
  action init = s' = {
    version: 1, timerWrite: 1, timer: 1, generation: 1,
    fires: Set(0, 1).mapBy(_ => IDLE), applied: [], aborted: false,
    rejected: false, replaced: false, deleted: false,
  }
  // Both hints carry timer value and execution generation 1. Begin represents
  // the old pinned snapshot; protected reads remain necessary even for absence.
  action begin(n: int): bool = all {
    not(s.fires.get(n).active),
    s' = s.with("fires", s.fires.set(n, { active: true, version: 1, timer: 1, generation: 1 })),
  }
  action commit(n: int): bool = {
    val f = s.fires.get(n)
    val stopped = s.with("fires", s.fires.set(n, IDLE))
    all {
      f.active,
      s' = if (BROKEN != "unprotected" and s.timerWrite > f.version)
        stopped.with("aborted", true)
      else stopped.with("version", s.version + 1).with("timerWrite", s.version + 1)
        .with("timer", 0).with("deleted", true).with("applied", s.applied.append(f.generation)),
    }
  }
  // Retry a known abort at a fresh version, preserving the cached hint.
  action retry = all {
    s.aborted,
    s' = if (s.timer != 1 or s.generation != 1)
      s.with("rejected", true)
    else s.with("version", s.version + 1).with("timerWrite", s.version + 1)
      .with("timer", 0).with("deleted", true).with("applied", s.applied.append(1)),
  }
  // Clear and reuse the execution id, replacing the timer at the same key.
  action replace = all {
    not(s.replaced),
    s' = s.with("version", s.version + 1).with("timerWrite", s.version + 1)
      .with("timer", 2).with("generation", 2).with("replaced", true),
  }
  action idle = s' = s
  action step = { nondet n = Set(0, 1).oneOf() any { begin(n), commit(n), retry, replace, idle } }
  val appliedOnce = s.applied.length() <= 1
  val replacementSurvives = s.replaced implies s.timer == 2
  val inv = appliedOnce and replacementSurvives
  val competingFire = s.aborted and s.deleted
  val replacementRejected = s.replaced and s.rejected
  val deletedHintRejected = s.deleted and s.rejected
  run competingFireTest = init.then(begin(0)).then(begin(1)).then(commit(0)).then(commit(1))
    .then(retry).expect(inv and competingFire and deletedHintRejected)
  run replacementTest = init.then(begin(0)).then(replace).then(commit(0)).then(retry)
    .expect(inv and replacementRejected)
}
module execution_timer_fire { import execution_timer_fire_model(BROKEN = "none").* }
module execution_timer_fire_unprotected { import execution_timer_fire_model(BROKEN = "unprotected").* }
