//! The decisions of one attempt, without I/O.
//!
//! A handler must observe the same sequence of results live and on replay, so
//! this delivers one notification at a time, in journal order, and only while
//! the handler is blocked.
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    task::{Poll, Waker},
};

use bytes::Bytes;
use execution_provider::{
    constants::FIRST_CALLBACK_SIGNAL,
    execution_id::ExecutionId,
    wire::{
        AttemptInput, CallCommand, Frame, HandlerCommand, HandlerControl, NotificationId,
        NotificationValue, ProtocolFault, ProtocolVersion, RecordedRead, WireMessage,
    },
};

use crate::HandlerError;

const CANCEL: NotificationId = NotificationId::Signal(1);

pub(crate) struct Replay {
    version: ProtocolVersion,
    /// Journaled commands that the handler has not repeated yet.
    recorded: VecDeque<Frame>,
    /// Notifications that the handler has not observed yet.
    arrivals: VecDeque<(NotificationId, NotificationValue)>,
    /// Observed notifications that no future has taken yet.
    settled: HashMap<NotificationId, VecDeque<NotificationValue>>,
    waiting: HashMap<NotificationId, Vec<(u64, Waker)>>,
    cancelled: HashSet<u64>,
    cancel_unobserved: bool,
    /// Calls without a result, by the completion that carries the child's id.
    calls: BTreeMap<u32, Option<ExecutionId>>,
    /// Calls to cancel when the child's id arrives.
    cancel_on_id: HashSet<u32>,
    /// Steps that wait until replay ends before they execute.
    deferred: Vec<Waker>,
    executing: usize,
    wakes: Vec<Waker>,
    outbox: Vec<WireMessage>,
    aborted: Option<HandlerError>,
    state: BTreeMap<Bytes, Bytes>,
    partial_state: bool,
    next_completion: u32,
    next_signal: u32,
    next_ticket: u64,
    next_random: u64,
}

pub(crate) enum StateRead<T> {
    Ready(T),
    Wait(NotificationId),
}

/// Whether the handler can run again.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Delivery {
    Resume,
    Blocked,
}

impl Replay {
    /// Takes the entries after the input.
    pub(crate) fn try_new(
        input: &mut AttemptInput,
        entries: impl IntoIterator<Item = Frame>,
    ) -> Result<Self, ProtocolFault> {
        let mut replay = Self {
            version: input.version,
            recorded: VecDeque::new(),
            arrivals: VecDeque::new(),
            settled: HashMap::new(),
            waiting: HashMap::new(),
            cancelled: HashSet::new(),
            cancel_unobserved: false,
            calls: BTreeMap::new(),
            cancel_on_id: HashSet::new(),
            deferred: Vec::new(),
            executing: 0,
            wakes: Vec::new(),
            outbox: Vec::new(),
            aborted: None,
            state: std::mem::take(&mut input.state).into_iter().collect(),
            partial_state: input.partial_state,
            next_completion: 1,
            next_signal: FIRST_CALLBACK_SIGNAL,
            next_ticket: 0,
            next_random: 0,
        };
        replay.receive(entries)?;
        Ok(replay)
    }

    pub(crate) fn receive(
        &mut self,
        frames: impl IntoIterator<Item = Frame>,
    ) -> Result<(), ProtocolFault> {
        for frame in frames {
            if frame.header().kind().is_command() {
                self.recorded.push_back(frame);
            } else if let Some(arrival) = frame.notification(self.version)? {
                self.arrivals.push_back(arrival);
            }
        }
        Ok(())
    }

    pub(crate) fn take_outbox(&mut self) -> Vec<WireMessage> {
        std::mem::take(&mut self.outbox)
    }

    pub(crate) fn take_wakes(&mut self) -> Vec<Waker> {
        std::mem::take(&mut self.wakes)
    }

    pub(crate) fn take_abort(&mut self) -> Option<HandlerError> {
        self.aborted.take()
    }

    /// Ends the attempt. The handler never observes the reason, so it cannot
    /// continue with a journal that does not match.
    pub(crate) fn abort(&mut self, error: HandlerError) {
        self.aborted.get_or_insert(error);
    }

    pub(crate) fn issue(&mut self, command: HandlerCommand) {
        if self.aborted.is_some() {
            return;
        }
        let message = match WireMessage::try_from(command) {
            Ok(message) => message,
            Err(fault) => return self.abort(fault.into()),
        };
        let Some(recorded) = self.recorded.pop_front() else {
            self.outbox.push(message);
            return;
        };
        match message.repeats(&recorded, self.version) {
            Ok(true) => {}
            Ok(false) => self.abort(HandlerError::mismatch(format!(
                "the handler issued {:?} where its journal has a different {:?}",
                message.kind(),
                recorded.header().kind(),
            ))),
            Err(fault) => self.abort(fault.into()),
        }
    }

    pub(crate) fn next_completion(&mut self) -> u32 {
        let id = self.next_completion;
        self.next_completion += 1;
        id
    }

    pub(crate) fn next_signal(&mut self) -> u32 {
        let id = self.next_signal;
        self.next_signal += 1;
        id
    }

    pub(crate) fn next_ticket(&mut self) -> u64 {
        self.next_ticket += 1;
        self.next_ticket
    }

    pub(crate) fn next_random(&mut self) -> u64 {
        self.next_random += 1;
        self.next_random
    }

    /// Returns the completions of the child's id and result.
    pub(crate) fn call(&mut self, build: impl FnOnce(u32, u32) -> CallCommand) -> (u32, u32) {
        let id = self.next_completion();
        let result = self.next_completion();
        self.calls.insert(id, None);
        self.issue(HandlerCommand::Call(build(id, result)));
        (id, result)
    }

    pub(crate) fn read_state(&mut self, key: Bytes) -> StateRead<Option<Bytes>> {
        match self.recorded_read() {
            Some(RecordedRead::Value {
                key: recorded,
                value,
            }) if recorded == key => {
                self.recorded.pop_front();
                return StateRead::Ready(value);
            }
            Some(RecordedRead::Load { key: recorded, .. }) if recorded == key => {}
            None | Some(_) => {
                let value = self.state.get(&key).cloned();
                if value.is_some() || !self.partial_state {
                    self.issue(HandlerCommand::ReadState {
                        key,
                        value: value.clone(),
                    });
                    return StateRead::Ready(value);
                }
            }
        }
        let completion_id = self.next_completion();
        self.issue(HandlerCommand::LoadState { key, completion_id });
        StateRead::Wait(NotificationId::Completion(completion_id))
    }

    pub(crate) fn read_state_keys(&mut self) -> StateRead<Vec<Bytes>> {
        match self.recorded_read() {
            Some(RecordedRead::Keys(keys)) => {
                self.recorded.pop_front();
                return StateRead::Ready(keys);
            }
            Some(RecordedRead::LoadKeys { .. }) => {}
            None | Some(_) if !self.partial_state => {
                let keys = self.state.keys().cloned().collect::<Vec<_>>();
                self.issue(HandlerCommand::ReadStateKeys(keys.clone()));
                return StateRead::Ready(keys);
            }
            None | Some(_) => {}
        }
        let completion_id = self.next_completion();
        self.issue(HandlerCommand::LoadStateKeys { completion_id });
        StateRead::Wait(NotificationId::Completion(completion_id))
    }

    fn recorded_read(&mut self) -> Option<RecordedRead> {
        let read = self.recorded.front()?.recorded_read(self.version);
        read.unwrap_or_else(|fault| {
            self.abort(fault.into());
            None
        })
    }

    pub(crate) fn set_state(&mut self, key: Bytes, value: Bytes) {
        self.state.insert(key.clone(), value.clone());
        self.issue(HandlerCommand::SetState { key, value });
    }

    pub(crate) fn clear_state(&mut self, key: Bytes) {
        self.state.remove(&key);
        self.issue(HandlerCommand::ClearState(key));
    }

    pub(crate) fn clear_all_state(&mut self) {
        self.state.clear();
        self.partial_state = false;
        self.issue(HandlerCommand::ClearAllState);
    }

    pub(crate) fn begin_run(&mut self, name: String) -> u32 {
        let completion_id = self.next_completion();
        self.issue(HandlerCommand::Run {
            completion_id,
            name,
        });
        completion_id
    }

    /// A step executes only after replay, when no recorded result or
    /// cancellation can make it unnecessary.
    pub(crate) fn begin_step(&mut self, waker: &Waker) -> Poll<()> {
        if self.aborted.is_none() && self.recorded.is_empty() && self.arrivals.is_empty() {
            self.executing += 1;
            Poll::Ready(())
        } else {
            self.deferred.push(waker.clone());
            Poll::Pending
        }
    }

    pub(crate) fn end_step(&mut self) {
        self.executing -= 1;
    }

    pub(crate) fn propose(
        &mut self,
        completion_id: u32,
        result: Result<Bytes, execution_provider::wire::Failure>,
    ) {
        if self.aborted.is_none() {
            self.outbox
                .push(HandlerControl::RunResult(completion_id, result).into());
        }
    }

    pub(crate) fn poll_wait(
        &mut self,
        id: &NotificationId,
        ticket: u64,
        waker: &Waker,
    ) -> Poll<Result<NotificationValue, HandlerError>> {
        if self.aborted.is_some() {
            return Poll::Pending;
        }
        if self.cancelled.remove(&ticket) || std::mem::take(&mut self.cancel_unobserved) {
            self.stop_waiting(id, ticket);
            return Poll::Ready(Err(HandlerError::cancelled()));
        }
        if let Some(value) = self.settled.get_mut(id).and_then(VecDeque::pop_front) {
            self.stop_waiting(id, ticket);
            return Poll::Ready(Ok(value));
        }
        let waiters = self.waiting.entry(id.clone()).or_default();
        match waiters.iter_mut().find(|(waiter, _)| *waiter == ticket) {
            Some((_, registered)) => registered.clone_from(waker),
            None => waiters.push((ticket, waker.clone())),
        }
        Poll::Pending
    }

    pub(crate) fn stop_waiting(&mut self, id: &NotificationId, ticket: u64) {
        self.cancelled.remove(&ticket);
        if let Some(waiters) = self.waiting.get_mut(id) {
            waiters.retain(|(waiter, _)| *waiter != ticket);
            if waiters.is_empty() {
                self.waiting.remove(id);
            }
        }
    }

    /// Call this only when the handler is blocked.
    pub(crate) fn deliver(&mut self) -> Delivery {
        while let Some((id, value)) = self.arrivals.pop_front() {
            if id == CANCEL {
                self.cancel_calls();
                if self.waiting.is_empty() {
                    self.cancel_unobserved = true;
                    continue;
                }
                for (ticket, waker) in self.waiting.drain().flat_map(|(_, waiters)| waiters) {
                    self.cancelled.insert(ticket);
                    self.wakes.push(waker);
                }
                return Delivery::Resume;
            }
            self.track_call(&id, &value);
            let waiters = self.waiting.remove(&id);
            self.settled.entry(id).or_default().push_back(value);
            if let Some(waiters) = waiters {
                self.wakes
                    .extend(waiters.into_iter().map(|(_, waker)| waker));
                return Delivery::Resume;
            }
        }
        if !self.recorded.is_empty() {
            if !self.waiting.is_empty() {
                self.abort(HandlerError::mismatch(
                    "the handler waits where its journal has another command",
                ));
            }
        } else if !self.deferred.is_empty() {
            self.wakes.append(&mut self.deferred);
            return Delivery::Resume;
        }
        Delivery::Blocked
    }

    fn track_call(&mut self, id: &NotificationId, value: &NotificationValue) {
        let NotificationId::Completion(completion) = id else {
            return;
        };
        if let NotificationValue::Execution(child) = value {
            if self.cancel_on_id.remove(completion) {
                self.issue(HandlerCommand::Cancel(*child));
            } else if let Some(call) = self.calls.get_mut(completion) {
                *call = Some(*child);
            }
        } else if let Some(id) = completion.checked_sub(1) {
            self.calls.remove(&id);
        }
    }

    fn cancel_calls(&mut self) {
        for (id, child) in std::mem::take(&mut self.calls) {
            match child {
                Some(child) => self.issue(HandlerCommand::Cancel(child)),
                None => {
                    self.cancel_on_id.insert(id);
                }
            }
        }
    }

    /// What the handler waits for, unless a step still executes.
    pub(crate) fn idle_on(&self) -> Option<Vec<NotificationId>> {
        if self.executing > 0 || self.waiting.is_empty() {
            return None;
        }
        let mut ids = self.waiting.keys().cloned().collect::<Vec<_>>();
        ids.sort_by_cached_key(|id| match id {
            NotificationId::Completion(id) => (0, *id, String::new()),
            NotificationId::Signal(id) => (1, *id, String::new()),
            NotificationId::Named(name) => (2, 0, name.clone()),
        });
        Some(ids)
    }

    /// Records the handler's result as the last command.
    pub(crate) fn finish(&mut self, result: Result<Bytes, execution_provider::wire::Failure>) {
        self.issue(HandlerCommand::Output(result));
        if !self.recorded.is_empty() {
            self.abort(HandlerError::mismatch(
                "the handler returned where its journal has another command",
            ));
        }
        if self.aborted.is_none() {
            self.outbox.push(HandlerControl::End.into());
        }
    }
}
