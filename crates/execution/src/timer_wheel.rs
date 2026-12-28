use execution_provider::{constants::TIMER_SCAN_LIMIT, execution_store::DueTimer};

/// Bounded timer observations; persisted rows remain authoritative when fired.
#[derive(Default)]
pub(crate) struct TimerWheel {
    timers: Vec<DueTimer>,
    omitted_due_ms: Option<u64>,
}

impl TimerWheel {
    pub(crate) fn merge(&mut self, timers: Vec<DueTimer>) {
        for timer in timers {
            if let Some(previous) = self.timers.iter_mut().find(|previous| {
                previous.address == timer.address
                    && previous.due_ms == timer.due_ms
                    && previous.kind == timer.kind
                    && previous.index == timer.index
                    && previous.generation == timer.generation
            }) {
                *previous = timer;
                continue;
            }
            let position = self
                .timers
                .partition_point(|row| row.due_ms <= timer.due_ms);
            self.timers.insert(position, timer);
            if self.timers.len() > TIMER_SCAN_LIMIT as usize {
                let Some(omitted) = self.timers.pop() else {
                    continue;
                };
                self.omitted_due_ms = Some(
                    self.omitted_due_ms
                        .map_or(omitted.due_ms, |due| due.min(omitted.due_ms)),
                );
            }
        }
    }

    pub(crate) fn next_due_ms(&self) -> Option<u64> {
        self.timers.first().map(|timer| timer.due_ms)
    }

    /// Transfer the earliest dropped deadline to the runner's safety scan
    /// schedule.
    pub(crate) fn take_omitted_due_ms(&mut self) -> Option<u64> {
        self.omitted_due_ms.take()
    }

    pub(crate) fn take_due(&mut self, now_ms: u64, limit: usize) -> Vec<DueTimer> {
        let count = self
            .timers
            .partition_point(|timer| timer.due_ms <= now_ms)
            .min(limit);
        self.timers.drain(..count).collect()
    }
}
