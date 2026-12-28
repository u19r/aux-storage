module execution_suspend_notify_mbt {
  import execution_suspend_notify_model.* from "execution_suspend_notify"
  import execution_suspend_notify_model(BROKEN = "none").*
  type Replay = Reset | Prepare | Progress | Suspend | Notify | Absorb | Claim | End
  type View = { phase: str, inbound: bool, entries: int }
  var replay: Replay
  var mbtState: View
  var mbtAnswer: str
  action mbtInit = all { initIn("Running"), replay' = Reset, mbtAnswer' = "Running",
    mbtState' = { phase: "Running", inbound: false, entries: 0 } }

  // Begin and conflict retries do not change durable rows. Map the final
  // commit to the public operation that runs the whole transaction.
  action prepare = all { replay' = Prepare, mbtAnswer' = "NoCall", mbtState' = mbtState }
  action mbtStep = if (s.owner.active) {
    all { ownerCommit,
      if (aborts(s.lastWrite, s.owner)) prepare
      else all { replay' = Suspend,
        mbtAnswer' = if (s.ownerSaw) "Running" else "Suspended",
        mbtState' = { phase: if(s.ownerSaw) "Running" else "Suspended",
          inbound: false, entries: s.journalX + (if(s.inbound) 1 else 0) } } }
  } else if (s.phase == "Running" and s.sdkAwaits) all { ownerBegin, prepare }
    else if (s.notifier.active) any {
      all { s.notifier.readVersion == s.version, ownerProgress,
        replay' = Progress, mbtAnswer' = "Running", mbtState' = mbtState },
      all { notifierCommit, replay' = Notify, mbtAnswer' = "NoTakeover",
      mbtState' = { phase: if(s.phase == "Suspended") "Ready" else s.phase, inbound: true, entries: s.journalX } } }
    else if (s.claimer.active) all { claimCommit, replay' = Claim, mbtAnswer' = "Claimed",
      mbtState' = { phase: "Running", inbound: s.inbound, entries: s.journalX } }
    else any {
      all { sdkSuspend, prepare },
      all { notifierBegin, prepare },
      all { ownerAbsorb, replay' = Absorb, mbtAnswer' = "Running",
        mbtState' = { phase: "Running", inbound: false, entries: s.journalX + 1 } },
      all { claimBeginAged(0), prepare },
      all { sdkEnd, replay' = End, mbtAnswer' = "Completed",
        mbtState' = { phase: "Completed", inbound: false, entries: s.journalX + (if (s.inbound) 1 else 0) } },
      all { s.phase == "Completed", prepare, s' = s },
      all { s.sdkSeen, not(s.inbound), prepare, s' = s },
    }
}
