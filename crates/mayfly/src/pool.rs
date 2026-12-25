//! Who answers a request: a fork that already waits, or one made for it. Either way the fork has that one request and
//! is gone after it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use mayfly_wire::v1::InvokeStart;
use tokio::sync::{Semaphore, oneshot};
use virtax::MachineId;

use crate::functions::{Answer, Fork, Function, Functions, Made, Problem, Spec};

/// How many forks are made at once ahead of requests. A request that finds none waiting does not queue behind these.
const AHEAD: usize = 4;

struct Known {
    function: Arc<Function>,
    waiting: VecDeque<Fork>,
    /// Forks to be made ahead, and how many of them are being made by now.
    coming: usize,
    begun: usize,
    /// Requests that found none waiting, and take the next that comes: it began before one of their own would.
    hoping: VecDeque<oneshot::Sender<Fork>>,
}

impl Known {
    fn new(function: Arc<Function>) -> Self {
        let (waiting, hoping) = Default::default();
        Self { function, waiting, coming: 0, begun: 0, hoping }
    }

    /// A fork that was made ahead goes to a request that hopes for one, or waits.
    fn came(&mut self, mut fork: Fork) {
        while let Some(request) = self.hoping.pop_front() {
            match request.send(fork) {
                Ok(()) => return,
                Err(back) => fork = back,
            }
        }
        self.waiting.push_back(fork);
    }
}

/// A function that is being made, or could not be.
#[derive(Clone)]
pub struct Making {
    pub spec: Arc<Spec>,
    pub failed: Option<String>,
}

pub struct Pool {
    pub functions: Functions,
    known: Mutex<HashMap<String, Known>>,
    making: Mutex<HashMap<String, Making>>,
    /// Held from the reading of the functions until they are known. Two readings at once could end in the wrong order,
    /// and the older would undo what the newer said: a function made meanwhile would be gone for a second.
    reading: tokio::sync::Mutex<()>,
    ahead: Semaphore,
    /// One permit for each request that has a machine.
    most: Arc<Semaphore>,
    /// The daemon ends: no fork is made ahead any more.
    closing: AtomicBool,
}

impl Reply {
    pub fn waited(&self) -> Duration {
        self.waits.iter().sum()
    }

    /// The machine a request ran in and its times, as headers of the answer.
    pub fn says(&self) -> [(&'static str, String); 5] {
        let [disk, start, init] = self.waits.map(|span| span.as_micros().to_string());
        [
            ("x-mayfly-machine", self.machine.to_string()),
            ("x-mayfly-disk-us", disk),
            ("x-mayfly-start-us", start),
            ("x-mayfly-init-us", init),
            ("x-mayfly-function-us", self.answer.end.micros.to_string()),
        ]
    }
}

/// What a request came to, and what it took.
pub struct Reply {
    pub function: Arc<Function>,
    /// The machine it ran in, which is gone by now or about to be.
    pub machine: MachineId,
    pub answer: Answer,
    /// How long the request waited for its machine: for the disk, for the start, and for the function's program when
    /// that starts in the fork. Nothing when a fork was waiting for it, and all under the start when one was coming.
    pub waits: [Duration; 3],
}

pub enum Refused {
    NoSuchFunction,
    /// It is still being made, or its last making failed.
    NotReady(Making),
    TooMany,
    Problem(Problem),
}

impl From<Problem> for Refused {
    fn from(problem: Problem) -> Self {
        Self::Problem(problem)
    }
}

fn hold<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Pool {
    pub fn new(functions: Functions, most: usize) -> Arc<Self> {
        Arc::new(Self {
            functions,
            known: Mutex::default(),
            making: Mutex::default(),
            reading: tokio::sync::Mutex::default(),
            ahead: Semaphore::new(AHEAD),
            most: Arc::new(Semaphore::new(most)),
            closing: AtomicBool::new(false),
        })
    }

    /// Reads the functions from the cluster, now and then every second: a point may have been removed there.
    pub async fn follow(self: Arc<Self>) {
        loop {
            if let Err(problem) = self.refresh().await {
                eprintln!("mayfly: the functions could not be read: {problem}");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    pub async fn refresh(self: &Arc<Self>) -> Result<(), Problem> {
        let _reading = self.reading.lock().await;
        let functions = self.functions.list().await?;
        let mut old = Vec::new();
        {
            let mut known = hold(&self.known);
            let names: HashSet<_> = functions.iter().map(|f| f.name.clone()).collect();
            known.retain(|name, it| {
                let stays = names.contains(name);
                if !stays {
                    old.extend(it.waiting.drain(..));
                }
                stays
            });
            for function in functions {
                match known.get_mut(&function.name) {
                    Some(it) => {
                        if it.function.version > function.version {
                            continue;
                        }
                        if it.function.version != function.version {
                            old.extend(it.waiting.drain(..));
                            // What comes is of the old version. These requests make their own.
                            it.hoping.clear();
                        }
                        while it.waiting.len() > function.standby {
                            old.extend(it.waiting.pop_back());
                        }
                        it.function = Arc::new(function);
                    }
                    None => {
                        let name = function.name.clone();
                        let function = Arc::new(function);
                        known.insert(name, Known::new(function));
                    }
                }
            }
        }
        for fork in old {
            self.discard(fork);
        }
        self.fill();
        Ok(())
    }

    /// Makes forks until every function has as many waiting as it asks for.
    fn fill(self: &Arc<Self>) {
        if self.closing.load(Ordering::Relaxed) {
            return;
        }
        for it in hold(&self.known).values_mut() {
            while it.waiting.len() + it.coming < it.function.standby {
                it.coming += 1;
                let (pool, function) = (self.clone(), it.function.clone());
                tokio::spawn(async move { pool.fork_ahead(function).await });
            }
        }
    }

    async fn fork_ahead(self: Arc<Self>, function: Arc<Function>) {
        let _turn = self.ahead.acquire().await;
        if let Some(it) = hold(&self.known).get_mut(&function.name) {
            it.begun += 1;
        }
        let made = self.functions.fork(&function).await;
        let failed = made.is_err();
        let late = {
            let mut known = hold(&self.known);
            let it = known.get_mut(&function.name).map(|it| {
                it.coming = it.coming.saturating_sub(1);
                it.begun = it.begun.saturating_sub(1);
                it
            });
            match (it, made) {
                (Some(it), Ok(fork)) if it.function.version == function.version => {
                    it.came(fork);
                    None
                }
                (_, Ok(fork)) => Some(fork),
                (it, Err(problem)) => {
                    eprintln!("mayfly: {} was not forked: {problem}", function.name);
                    // The request that hoped for this one makes its own.
                    it.and_then(|it| it.hoping.pop_front());
                    None
                }
            }
        };
        if let Some(fork) = late {
            self.discard(fork);
        }
        // The next look at the functions tries again a failed one. One that came for an old version is due now.
        if !failed {
            self.fill();
        }
    }

    fn discard(self: &Arc<Self>, fork: Fork) {
        let pool = self.clone();
        tokio::spawn(async move { pool.end(fork).await });
    }

    async fn end(&self, fork: Fork) {
        if let Err(problem) = self.functions.discard(&fork.machine).await {
            eprintln!("mayfly: {} was not removed: {problem}", fork.machine);
        }
    }

    pub fn all(&self) -> Vec<Arc<Function>> {
        let mut all: Vec<_> = hold(&self.known).values().map(|it| it.function.clone()).collect();
        all.sort_by(|a, b| a.name.cmp(&b.name));
        all
    }

    pub fn get(&self, name: &str) -> Option<Arc<Function>> {
        Some(hold(&self.known).get(name)?.function.clone())
    }

    /// A function by its name, and what is being made of it. A function is known before its making is over, so this looks
    /// for the making first: the other way around it could miss both.
    pub fn look(&self, name: &str) -> (Option<Arc<Function>>, Option<Making>) {
        let making = self.making(name);
        (self.get(name), making)
    }

    pub fn making(&self, name: &str) -> Option<Making> {
        hold(&self.making).get(name).cloned()
    }

    /// How many forks of a function wait now.
    pub fn waiting(&self, name: &str) -> usize {
        hold(&self.known).get(name).map_or(0, |it| it.waiting.len())
    }

    /// Makes a version of a function in the background. False when one is being made already.
    pub fn make(self: &Arc<Self>, spec: Spec) -> bool {
        let spec = Arc::new(spec);
        {
            let mut making = hold(&self.making);
            if making.get(&spec.name).is_some_and(|making| making.failed.is_none()) {
                return false;
            }
            making.insert(spec.name.clone(), Making { spec: spec.clone(), failed: None });
        }
        let pool = self.clone();
        tokio::spawn(async move {
            let made = pool.functions.make(&spec).await;
            let known = pool.refresh().await;
            let mut making = hold(&pool.making);
            match made.and_then(|made| known.map(|()| made)) {
                Ok((function, made)) => {
                    making.remove(&spec.name);
                    let Made { image_ms, boot_ms, code_ms, init_ms, capture_ms } = made;
                    println!(
                        "mayfly: {} version {} is ready: image {image_ms} ms, boot {boot_ms} ms, \
                         code {code_ms} ms, init {init_ms} ms, capture {capture_ms} ms",
                        function.name, function.version
                    );
                }
                Err(problem) => {
                    eprintln!("mayfly: {} was not made: {problem}", spec.name);
                    if let Some(making) = making.get_mut(&spec.name) {
                        making.failed = Some(problem.to_string());
                    }
                }
            }
        });
        true
    }

    /// Removes a function, or what is left of one that could not be made. Not while it is being made: it would be there
    /// again a moment later.
    pub async fn remove(self: &Arc<Self>, name: &str) -> Result<(), Refused> {
        let (known, making) = self.look(name);
        match making {
            Some(making) if making.failed.is_none() => return Err(Refused::NotReady(making)),
            None if known.is_none() => return Err(Refused::NoSuchFunction),
            _ => {}
        }
        hold(&self.making).remove(name);
        if known.is_some() {
            self.functions.remove(name).await?;
            self.refresh().await?;
        }
        Ok(())
    }

    /// Answers a request. A caller that goes away takes nothing with it: the request has a task of its own, which sees
    /// its machine through to the end.
    pub async fn invoke(
        self: &Arc<Self>,
        name: String,
        start: InvokeStart,
        payload: Bytes,
    ) -> Result<Reply, Refused> {
        let pool = self.clone();
        match tokio::spawn(async move { pool.answer(&name, start, &payload).await }).await {
            Ok(answer) => answer,
            Err(error) => Err(Refused::Problem(Problem::Other(format!("the request: {error}")))),
        }
    }

    async fn answer(
        self: Arc<Self>,
        name: &str,
        start: InvokeStart,
        payload: &[u8],
    ) -> Result<Reply, Refused> {
        let Ok(turn) = self.most.clone().try_acquire_owned() else {
            return Err(Refused::TooMany);
        };
        let asked = Instant::now();
        let making = self.making(name);
        let (function, fork, hope) = {
            let mut known = hold(&self.known);
            let Some(it) = known.get_mut(name) else {
                return Err(making.map_or(Refused::NoSuchFunction, Refused::NotReady));
            };
            let fork = it.waiting.pop_front();
            let hope = (fork.is_none() && it.hoping.len() < it.begun).then(|| {
                let (request, hope) = oneshot::channel();
                it.hoping.push_back(request);
                hope
            });
            (it.function.clone(), fork, hope)
        };
        let came = match hope {
            Some(hope) => hope.await.ok(),
            None => None,
        };
        let (fork, waits) = match (fork, came) {
            (Some(fork), _) => (fork, [Duration::ZERO; 3]),
            (None, Some(fork)) => (fork, [Duration::ZERO, asked.elapsed(), Duration::ZERO]),
            (None, None) => {
                let fork = self.functions.fork(&function).await?;
                let waits = [fork.disk, fork.start, fork.init];
                (fork, waits)
            }
        };
        self.fill();
        let start = InvokeStart { timeout_ms: function.timeout_ms, ..start };
        let answer = self.functions.invoke(&fork, start, payload).await;
        let (pool, machine) = (self.clone(), fork.machine.clone());
        tokio::spawn(async move {
            pool.end(fork).await;
            // Its memory is free only now.
            drop(turn);
        });
        Ok(Reply { function, machine, answer: answer?, waits })
    }

    /// Removes every fork before the daemon ends: those that wait, those still being made, and those whose request
    /// has just been answered.
    pub async fn close(&self, most: usize) {
        self.closing.store(true, Ordering::Relaxed);
        let _all = self.ahead.acquire_many(AHEAD as u32).await;
        let waiting: Vec<_> =
            hold(&self.known).values_mut().flat_map(|it| std::mem::take(&mut it.waiting)).collect();
        for fork in waiting {
            self.end(fork).await;
        }
        let _all = self.most.acquire_many(most as u32).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fork(id: &str) -> Fork {
        let [disk, start, init] = [Duration::ZERO; 3];
        Fork { machine: id.into(), disk, start, init }
    }

    #[test]
    fn a_fork_goes_to_the_request_that_hopes_longest() {
        let mut it = Known::new(Arc::new(Function::sample()));
        let (first, mut gets_first) = oneshot::channel();
        let (gone, gets_none) = oneshot::channel();
        let (second, mut gets_second) = oneshot::channel();
        it.hoping.extend([first, gone, second]);
        drop(gets_none);
        for id in ["mch_1", "mch_2", "mch_3"] {
            it.came(fork(id));
        }
        assert_eq!(gets_first.try_recv().unwrap().machine, "mch_1".into());
        assert_eq!(gets_second.try_recv().unwrap().machine, "mch_2".into());
        assert_eq!(it.waiting.len(), 1);
        assert_eq!(it.waiting[0].machine, "mch_3".into());
    }
}
