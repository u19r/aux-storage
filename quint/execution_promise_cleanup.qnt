/// D11 / plan §10.11: two bounded promise pages and an expired workflow.
/// Each step is one atomic committed timer operation. A single-slot scan orders
/// retention before fanout at equal deadlines. Fanout pages share deadline zero;
/// moving blocked retention to one second later makes those pages visible.
/// Fair invocation of scans and finite pages are premises, not proved liveness.
module execution_promise_cleanup_model {
  const BROKEN: str
  type State = { pages: int, delivered: int, removed: bool, cleanupDue: int, scans: int, deferred: bool }
  var s: State
  action init = s' = { pages: 2, delivered: 0, removed: false, cleanupDue: 0, scans: 0, deferred: false }
  action scan = all {
    s.scans < 4,
    s' = if (s.removed) s.with("scans", s.scans + 1)
      else if (s.pages == 0 or s.cleanupDue == 0)
        if (s.pages == 0 or BROKEN == "immediate")
          s.with("removed", true).with("scans", s.scans + 1)
        else s.with("cleanupDue", if (BROKEN == "blocked") 0 else 1)
          .with("deferred", true).with("scans", s.scans + 1)
      else s.with("pages", s.pages - 1).with("delivered", s.delivered + 1).with("scans", s.scans + 1),
  }
  action step = any { scan, all { s.scans == 4, s' = s } }
  val preservesPendingPages = s.removed implies s.delivered == 2
  // Bounded progress under repeated scans: one defer, two pages, one clear.
  val completesAfterFourScans = s.scans == 4 implies s.removed
  val inv = preservesPendingPages and completesAfterFourScans
  val deferredCleanup = s.deferred and s.pages == 2
  val completedPages = s.delivered == 2 and not(s.removed)
  val cleanedWorkflow = s.removed and s.delivered == 2
  run cleanupWaitsForPagesTest = init.then(scan).then(scan).then(scan).then(scan)
    .expect(inv and cleanedWorkflow)
}
module execution_promise_cleanup { import execution_promise_cleanup_model(BROKEN = "none").* }
module execution_promise_cleanup_immediate { import execution_promise_cleanup_model(BROKEN = "immediate").* }
module execution_promise_cleanup_blocked { import execution_promise_cleanup_model(BROKEN = "blocked").* }
