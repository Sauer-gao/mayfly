//! What the service knows of the function in its machine: how far it has started, the one event it is given, and what
//! it has written.

use std::collections::VecDeque;
use std::sync::atomic::AtomicU32;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use mayfly_wire::v1::{Failure, InvokeStart, Recalled};
use tokio::sync::{Notify, mpsc, oneshot, watch};

/// The most of what a function writes that is kept for its caller.
const MOST_LOG: usize = 64 * 1024;

/// How far the function has started.
#[derive(Clone, Debug, PartialEq)]
pub enum Phase {
    Starting,
    /// It waits: for its first event, or in the snapshot protocol's `/restore/next`.
    Settled {
        restores: bool,
        took: Duration,
    },
    Failed(Failure),
}

/// What the function made of its event.
#[derive(Debug)]
pub enum Outcome {
    Answered { payload: Bytes, content_type: String },
    Failed(Failure),
}

pub struct Event {
    pub start: InvokeStart,
    pub payload: Bytes,
}

#[derive(Default)]
struct Slot {
    /// The machine was given its event. It takes no second one.
    used: bool,
    waiting: Option<Event>,
    /// The id of the event the function has, and who waits for its outcome.
    working: Option<(String, oneshot::Sender<Outcome>)>,
}

pub struct Inside {
    /// Whether the function's code is in place and its program may start.
    pub begun: watch::Sender<bool>,
    pub phase: watch::Sender<Phase>,
    /// Whether this machine is a fork: until then `/restore/next` holds the function.
    pub restored: watch::Sender<bool>,
    began: Mutex<Instant>,
    slot: Mutex<Slot>,
    came: Notify,
    log: Mutex<VecDeque<u8>>,
    /// The one event of this machine and what came of it, for whoever looks at the machine afterwards.
    pub had: Mutex<Option<(Recalled, Bytes)>>,
    /// The number of the function's process, 0 before it starts and after it ends.
    pub process: AtomicU32,
    /// Asks the function's parent for everything the function had written by now.
    pub drain: mpsc::Sender<oneshot::Sender<()>>,
    /// Asks the function's parent for a rehearsal of its start.
    rehearse: mpsc::Sender<oneshot::Sender<()>>,
}

pub fn hold<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A failure in the shape Lambda gives its own.
pub fn failure(kind: &str, message: impl Into<String>) -> Failure {
    let body = serde_json::json!({ "errorType": kind, "errorMessage": message.into() });
    Failure { kind: kind.to_owned(), body: body.to_string().into_bytes() }
}

impl Inside {
    pub fn new(
        drain: mpsc::Sender<oneshot::Sender<()>>,
        rehearse: mpsc::Sender<oneshot::Sender<()>>,
    ) -> Self {
        Self {
            begun: watch::Sender::new(false),
            phase: watch::Sender::new(Phase::Starting),
            restored: watch::Sender::new(false),
            began: Mutex::new(Instant::now()),
            slot: Mutex::default(),
            came: Notify::new(),
            log: Mutex::default(),
            had: Mutex::default(),
            process: AtomicU32::new(0),
            drain,
            rehearse,
        }
    }

    /// Has the function's program started once and ended again, before it starts in earnest.
    pub async fn rehearsed(&self) {
        let (tell, told) = oneshot::channel();
        if self.rehearse.send(tell).await.is_ok() {
            let _ = told.await;
        }
    }

    /// The function's process starts now.
    pub fn begins(&self) {
        *hold(&self.began) = Instant::now();
    }

    /// The function asked for work for the first time.
    pub fn settle(&self, restores: bool) {
        let took = hold(&self.began).elapsed();
        self.phase.send_if_modified(|phase| {
            let first = *phase == Phase::Starting;
            if first {
                *phase = Phase::Settled { restores, took };
            }
            first
        });
    }

    /// The function cannot go on. Whoever waits for it, for its start or for its answer, is told. The first failure stays:
    /// a runtime that says why it cannot start exits right after, and that it exited is not the reason.
    pub fn fail(&self, failure: Failure) {
        if let Some((_, tell)) = hold(&self.slot).working.take() {
            let _ = tell.send(Outcome::Failed(failure.clone()));
        }
        self.phase.send_if_modified(|phase| {
            let first = !matches!(phase, Phase::Failed(_));
            if first {
                *phase = Phase::Failed(failure);
            }
            first
        });
    }

    /// Gives the function its event. `None` when the machine has had one.
    pub fn give(&self, event: Event) -> Option<oneshot::Receiver<Outcome>> {
        let mut slot = hold(&self.slot);
        if std::mem::replace(&mut slot.used, true) {
            return None;
        }
        let (tell, told) = oneshot::channel();
        slot.working = Some((event.start.request_id.clone(), tell));
        slot.waiting = Some(event);
        drop(slot);
        self.came.notify_one();
        Some(told)
    }

    /// The function's event, once there is one. A function that asks again after its event waits here until its
    /// machine is gone.
    pub async fn next(&self) -> Event {
        loop {
            let came = self.came.notified();
            if let Some(event) = hold(&self.slot).waiting.take() {
                return event;
            }
            came.await;
        }
    }

    /// The function answered the event of this id. False when that is not the event it has.
    pub fn answer(&self, id: &str, outcome: Outcome) -> bool {
        let mut slot = hold(&self.slot);
        match slot.working.take() {
            Some((working, tell)) if working == id => tell.send(outcome).is_ok(),
            other => {
                slot.working = other;
                false
            }
        }
    }

    pub fn wrote(&self, bytes: &[u8]) {
        let mut log = hold(&self.log);
        log.extend(bytes);
        let over = log.len().saturating_sub(MOST_LOG);
        log.drain(..over);
    }

    /// What the function wrote since this was last asked.
    pub async fn written(&self) -> Vec<u8> {
        let (tell, told) = oneshot::channel();
        if self.drain.try_send(tell).is_ok() {
            // The parent answers within microseconds. If it is gone, what came before is all there is.
            let _ = tokio::time::timeout(Duration::from_millis(100), told).await;
        }
        hold(&self.log).drain(..).collect()
    }
}
