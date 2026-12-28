/// Design model: suspend against notify (plan §9.12 decide_suspend, §9.13 notify, §11.2).
/// One execution awaiting one notification X, one notifier, an owner on node A.
/// Transactions are optimistic: a commit aborts when a key it read with a
/// conflict was written (with a write-conflict range) after its read version.
/// Conflict-protected reads return the current value (kernel rule K2).
/// The claim reads the inbound range with a conflict (plan §10.2).
module execution_suspend_notify_model {
  const BROKEN: str

  // ------------------------------------------------ kernel (copy verbatim)
  pure val KEYS = Set("record", "marker", "inbound", "delivery")
  type Txn = { active: bool, readVersion: int, conflictReads: Set[str] }
  pure val IDLE: Txn = { active: false, readVersion: 0, conflictReads: Set() }
  pure def aborts(lastWrite: str -> int, txn: Txn): bool =
    txn.conflictReads.exists(k => lastWrite.get(k) > txn.readVersion)
  pure def bump(lastWrite: str -> int, version: int, written: Set[str]): str -> int =
    KEYS.mapBy(k => if (written.contains(k)) version else lastWrite.get(k))
  // ------------------------------------------------------------ end kernel

  pure val PHASES = Set("Running", "Suspended", "Ready", "Completed")
  pure val MAX_VERSION = 12

  type State = {
    version: int, lastWrite: str -> int, fenceVersion: int,
    phase: str, inbound: bool, journalX: int, auxSent: bool,
    sdkSeen: bool, sdkAwaits: bool,
    owner: Txn, ownerSaw: bool, ownerFresh: bool,
    notifier: Txn, notifierSaw: str, notified: bool, wakePending: bool,
    claimer: Txn, claimSaw: bool,
    outcomes: Set[str],
  }
  var s: State

  // The execution starts Running on the owner, or Ready (claimed later by a shard runner).
  action initIn(phase: str): bool = s' = {
    version: 1, lastWrite: KEYS.mapBy(_ => 1), fenceVersion: 1,
    phase: phase, inbound: false, journalX: 0, auxSent: false,
    sdkSeen: false, sdkAwaits: false,
    owner: IDLE, ownerSaw: false, ownerFresh: false,
    notifier: IDLE, notifierSaw: "", notified: false, wakePending: false,
    claimer: IDLE, claimSaw: false,
    outcomes: Set(),
  }
  action init = { nondet phase = Set("Running", "Ready").oneOf()  initIn(phase) }

  pure def tag(st: State, t: str): State = st.with("outcomes", st.outcomes.union(Set(t)))
  pure def commitAt(st: State, written: Set[str]): State =
    st.with("version", st.version + 1).with("lastWrite", bump(st.lastWrite, st.version + 1, written))

  // The SDK has not seen X and asks to suspend awaiting X.
  action sdkSuspend = all {
    s.phase == "Running", not(s.sdkSeen), not(s.sdkAwaits),
    s' = s.with("sdkAwaits", true),
  }
  // Suspend flush begins: pinned at the fence version on the first try, fresh after an abort.
  action ownerBegin = {
    val inboundProtected = BROKEN != "suspendSnapshotInbound"
    val inJournal = if (BROKEN == "unsentOnly") s.journalX > 0 and not(s.auxSent) else s.journalX > 0
    all {
      s.phase == "Running", s.sdkAwaits, not(s.owner.active),
      s' = s.with("owner", { active: true,
          readVersion: if (s.ownerFresh) s.version else s.fenceVersion,
          conflictReads: Set("record", "marker").union(if (inboundProtected) Set("inbound") else Set()) })
        .with("ownerSaw", s.inbound or inJournal),
    }
  }
  action ownerCommit = all {
    s.owner.active, s.version < MAX_VERSION,
    s' = if (aborts(s.lastWrite, s.owner))
        tag(s, "suspend_aborted").with("owner", IDLE).with("ownerFresh", true)
      else if (s.ownerSaw) {
        // Absorb the inbound row and re-invoke: the new attempt's start frames carry X.
        val absorbed = commitAt(s, Set("record", "marker", "inbound"))
        tag(absorbed, "reinvoked").with("journalX", s.journalX + (if (s.inbound) 1 else 0))
          .with("inbound", false).with("auxSent", true).with("sdkSeen", true).with("sdkAwaits", false)
          .with("owner", IDLE).with("ownerFresh", false).with("fenceVersion", absorbed.version)
      } else
        commitAt(s, Set("record", "marker", "delivery")).with("phase", "Suspended")
          .with("owner", IDLE).with("ownerFresh", false),
  }
  // The owner absorbs X after a wake (TouchWake by the notifier), or in the first flush
  // after start frames that carried it (§10.4), while the SDK still runs.
  action ownerAbsorb = all {
    s.phase == "Running", s.inbound, s.wakePending or s.sdkSeen, not(s.owner.active), s.version < MAX_VERSION,
    s' = {
      val absorbed = commitAt(s, Set("record", "marker", "inbound"))
      absorbed.with("journalX", s.journalX + 1).with("inbound", false).with("auxSent", true)
        .with("fenceVersion", absorbed.version).with("wakePending", false)
    },
  }
  // Journal progress and lease renewal keep the delivery decision valid.
  action ownerProgress = all {
    s.phase == "Running", not(s.owner.active), not(s.inbound), s.version < MAX_VERSION,
    s' = { val written = commitAt(s, Set("record", "marker"))
      written.with("fenceVersion", written.version) },
  }
  // Frames sent after a commit reach the SDK only while its request is open.
  action deliver = all {
    s.phase == "Running", s.auxSent, not(s.sdkSeen), not(s.sdkAwaits),
    s' = s.with("sdkSeen", true),
  }
  action notifierBegin = all {
    not(s.notified), not(s.notifier.active),
    s' = s.with("notifier", { active: true, readVersion: s.version,
        conflictReads: if (BROKEN == "notifySnapshotRecord") Set() else Set("delivery") })
      .with("notifierSaw", s.phase),
  }
  action notifierCommit = {
    val inboundWrite = if (BROKEN == "inboundCovered") Set() else Set("inbound")
    val resumes = s.notifierSaw == "Suspended"
    all {
      s.notifier.active, s.version < MAX_VERSION,
      s' = if (aborts(s.lastWrite, s.notifier)) tag(s, "notify_aborted").with("notifier", IDLE)
        else if (s.notifierSaw == "Completed") s.with("notifier", IDLE).with("notified", true)
        else {
          val written = commitAt(s, inboundWrite.union(if (resumes) Set("record", "delivery") else Set()))
          val moved = if (resumes) tag(written, "resumed").with("phase", "Ready") else written
          // §10.6: a Running target also gets TouchWake on its execution slot.
          moved.with("inbound", true).with("notifier", IDLE).with("notified", true)
            .with("wakePending", s.notifierSaw == "Running")
        },
    }
  }
  // A claim reads the record and the inbound range (plan §10.2) at the loop version,
  // which may be older than the current version.
  action claimBeginAged(age: int): bool = {
    val readVersion = if (s.version - age < 1) 1 else s.version - age
    all {
      s.phase == "Ready", not(s.claimer.active),
      s' = s.with("claimer", { active: true, readVersion: readVersion,
          conflictReads: Set("record").union(if (BROKEN == "claimSnapshotInbound") Set() else Set("inbound")) })
        .with("claimSaw", s.inbound),
    }
  }
  action claimBegin = { nondet age = Set(0, 1, 2).oneOf()  claimBeginAged(age) }
  // The new attempt's start frames carry the journal and the inbound rows the claim read.
  action claimCommit = all {
    s.claimer.active, s.version < MAX_VERSION,
    s' = if (aborts(s.lastWrite, s.claimer)) tag(s, "claim_aborted").with("claimer", IDLE)
      else commitAt(s, Set("record", "marker", "delivery")).with("phase", "Running")
        .with("sdkSeen", s.claimSaw or s.journalX > 0).with("sdkAwaits", false)
        .with("auxSent", false).with("fenceVersion", s.version + 1).with("claimer", IDLE),
  }
  action sdkEnd = all {
    s.phase == "Running", s.sdkSeen, not(s.owner.active), s.version < MAX_VERSION,
    s' = tag(commitAt(s, Set("record", "marker", "delivery")), "completed").with("phase", "Completed"),
  }
  action idle = all { s.phase == "Completed" or s.version >= MAX_VERSION, s' = s }

  action step = any {
    sdkSuspend, ownerBegin, ownerCommit, ownerAbsorb, ownerProgress, deliver,
    notifierBegin, notifierCommit, claimBegin, claimCommit, sdkEnd, idle,
  }

  // ------------------------------------------------------------ invariants
  val phaseKnown = PHASES.contains(s.phase)
  /// No lost wake: a suspended execution never has its awaited notification stored.
  val noLostWake = s.phase == "Suspended" implies (not(s.inbound) and s.journalX == 0)
  /// Exactly once: X is absorbed into the journal at most once.
  val absorbedOnce = s.journalX <= 1
  /// No silent notification: a stored notification of a running execution has a
  /// way to reach the SDK without the inactivity timeout (a wake, the start
  /// frames, or a suspend flush already in progress).
  val noSilentInbound = (s.phase == "Running" and s.inbound) implies
    (s.wakePending or s.sdkSeen or s.owner.active)
  val inv = all { phaseKnown, noLostWake, absorbedOnce, noSilentInbound }

  // ------------------------------------------------------------- witnesses
  val resumedWitness = s.outcomes.contains("resumed")
  val suspendAbortedWitness = s.outcomes.contains("suspend_aborted")
  val reinvokedWitness = s.outcomes.contains("reinvoked")
  val claimAbortedWitness = s.outcomes.contains("claim_aborted")
  val completedWitness = s.outcomes.contains("completed") and s.journalX == 1

  // ---------------------------------------------------------------- tests
  run suspendThenNotifyResumesTest = initIn("Running").then(sdkSuspend).then(ownerBegin).then(ownerCommit)
    .then(notifierBegin).then(notifierCommit).then(claimBeginAged(0)).then(claimCommit).then(ownerAbsorb).then(sdkEnd)
    .expect(inv and resumedWitness and completedWitness)
  run progressDuringReplyTest = initIn("Running").then(notifierBegin).then(ownerProgress)
    .then(notifierCommit).then(ownerAbsorb).expect(inv and s.journalX == 1)
  run notifyDuringSuspendAbortsSuspendTest = initIn("Running").then(sdkSuspend).then(ownerBegin)
    .then(notifierBegin).then(notifierCommit).then(ownerCommit)
    .expect(inv and suspendAbortedWitness and s.phase == "Running")
  run absorbedBeforeSuspendReinvokesTest = initIn("Running").then(notifierBegin).then(notifierCommit).then(ownerAbsorb)
    .then(sdkSuspend).then(ownerBegin).then(ownerCommit)
    .expect(inv and reinvokedWitness and s.phase == "Running")
  run notifyDuringClaimAbortsClaimTest = initIn("Ready").then(claimBeginAged(0)).then(notifierBegin)
    .then(notifierCommit).then(claimCommit)
    .expect(inv and claimAbortedWitness and s.phase == "Ready")
}
module execution_suspend_notify { import execution_suspend_notify_model(BROKEN = "none").* }
module execution_suspend_notify_inboundCovered { import execution_suspend_notify_model(BROKEN = "inboundCovered").* }
module execution_suspend_notify_suspendSnapshotInbound { import execution_suspend_notify_model(BROKEN = "suspendSnapshotInbound").* }
module execution_suspend_notify_unsentOnly { import execution_suspend_notify_model(BROKEN = "unsentOnly").* }
module execution_suspend_notify_notifySnapshotRecord { import execution_suspend_notify_model(BROKEN = "notifySnapshotRecord").* }
module execution_suspend_notify_claimSnapshotInbound { import execution_suspend_notify_model(BROKEN = "claimSnapshotInbound").* }
