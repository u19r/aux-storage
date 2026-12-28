/// D9/D10: cache lifetime is two ticks, attempt budget plus commit grace one.
/// Deletion at tick one clears at tick four. A grant is timed from lookup
/// start, not its delayed reply. Native conflict checks reject a pinned claim
/// if deletion changed its observed namespace. Finite time abstracts deadlines;
/// fair reaping and clock agreement are premises, not proved here.
module execution_namespace_delete_model {
  const BROKEN: str
  type State = { now: int, deleted: bool, cleared: bool, started: int,
    finished: bool, data: bool, lateWrite: bool, expiredAccepted: bool,
    claimRead: bool, claimSawLive: bool, claimChanged: bool,
    claimedAfterDelete: bool, cachedCommit: bool, claimRejected: bool }
  var s: State
  action init = s' = { now: 0, deleted: false, cleared: false, started: -1,
    finished: false, data: false, lateWrite: false, expiredAccepted: false,
    claimRead: false, claimSawLive: false, claimChanged: false,
    claimedAfterDelete: false, cachedCommit: false, claimRejected: false }
  action tick = all { s.now < 5, s' = s.with("now", s.now + 1) }
  action delete = all { s.now == 1, not(s.deleted),
    s' = s.with("deleted", true).with("claimChanged", s.claimRead) }
  // Cached route needs no namespace read while its original observation is current.
  action start = all { s.started == -1,
    s.now < 2 or BROKEN == "expired",
    s' = s.with("started", s.now).with("expiredAccepted", s.now >= 2) }
  action finish = all { s.started >= 0, not(s.finished), s.now <= s.started + 1,
    s' = s.with("finished", true).with("data", true)
      .with("lateWrite", s.cleared).with("cachedCommit", s.deleted) }
  action reap = all { s.deleted, not(s.cleared),
    s.now >= (if (BROKEN == "early") 1 else 4),
    s' = s.with("cleared", true).with("data", false) }
  action readClaim = all { not(s.claimRead),
    s' = s.with("claimRead", true).with("claimSawLive", not(s.deleted)) }
  action commitClaim = all { s.claimRead,
    val accepted = if (BROKEN == "claim") true
      else s.claimSawLive and not(s.claimChanged)
    s' = s.with("claimedAfterDelete", s.claimedAfterDelete or (accepted and s.deleted))
      .with("claimRejected", s.claimRejected or (not(accepted) and s.deleted)) }
  action step = any { tick, delete, start, finish, reap, readClaim, commitClaim }
  val noWriteAfterClear = not(s.lateWrite)
  val boundedGrant = not(s.expiredAccepted)
  val liveClaimOnly = not(s.claimedAfterDelete)
  val inv = noWriteAfterClear and boundedGrant and liveClaimOnly
  val cachedBeforeClear = s.cachedCommit and not(s.cleared)
  val expiredRoute = s.now >= 2 and s.started == -1
  val clearedNamespace = s.cleared and not(s.data)
  val pinnedClaimRejected = s.claimRejected and s.claimSawLive and s.claimChanged
  val deletedClaimRejected = s.claimRejected and not(s.claimSawLive)
}
module execution_namespace_delete { import execution_namespace_delete_model(BROKEN = "none").* }
module execution_namespace_delete_early { import execution_namespace_delete_model(BROKEN = "early").* }
module execution_namespace_delete_expired { import execution_namespace_delete_model(BROKEN = "expired").* }
module execution_namespace_delete_claim { import execution_namespace_delete_model(BROKEN = "claim").* }
