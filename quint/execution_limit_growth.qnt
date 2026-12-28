/// D8: capacity growth must arrange admission without waiting for an owner
/// to release. Each timer transaction scans at most two FIFO entries, counting
/// stale entries toward the page bound just as HANDOVER_SCAN does in Rust.
/// limiter::admit schedules the timer; Handover::admit_waiters replaces it while
/// a full page was consumed and capacity remains.
module execution_limit_growth_model {
  const BROKEN: bool
  type State = { capacity: int, held: int, queue: List[bool], timer: bool,
    grown: bool, pages: int, consumed: int, admitted: int }
  var s: State
  action init = {
    nondet queue = Set([false, true, true, true], [false, true]).oneOf()
    s' = { capacity: 1, held: 1, queue: queue,
    timer: false, grown: false, pages: 0, consumed: 0, admitted: 0 }
  }
  action grow = all {
    not(s.grown),
    s' = s.with("capacity", 3).with("grown", true).with("timer", not(BROKEN)),
  }
  // One page; stale heads consume scan budget but no permit.
  action admit = all {
    s.timer,
    val first = if (s.queue.length() > 0 and s.held < s.capacity) 1 else 0
    val firstHeld = s.held + (if (first == 1 and s.queue[0]) 1 else 0)
    val second = if (s.queue.length() > 1 and firstHeld < s.capacity) 1 else 0
    val held = firstHeld + (if (second == 1 and s.queue[1]) 1 else 0)
    val consumed = first + second
    s' = s.with("held", held).with("queue", s.queue.slice(consumed, s.queue.length()))
      .with("timer", consumed == 2 and held < s.capacity)
      .with("pages", s.pages + 1).with("consumed", consumed)
      .with("admitted", s.admitted + held - s.held),
  }
  action idle = s' = s
  action step = any { grow, admit, idle }
  val admissionScheduled = (s.grown and s.held < s.capacity and s.queue.length() > 0) implies s.timer
  val boundedPage = s.consumed <= 2
  val permitAccounting = s.held == 1 + s.admitted and s.held <= s.capacity
  val inv = admissionScheduled and boundedPage and permitAccounting
  val growthScheduled = s.grown and s.timer and s.pages == 0
  val continuedAfterStale = s.pages == 1 and s.timer and s.held == 2
  val filledCapacity = s.pages == 2 and s.held == s.capacity and not(s.timer)
  val drainedQueue = s.grown and s.queue.length() == 0 and not(s.timer)
  run admissionTest = init.then(grow).then(admit).expect(inv)
}
module execution_limit_growth { import execution_limit_growth_model(BROKEN = false).* }
module execution_limit_growth_unscheduled { import execution_limit_growth_model(BROKEN = true).* }
