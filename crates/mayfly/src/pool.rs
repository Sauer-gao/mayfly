//! Who answers a request: a fork that already waits, or one made for it. Either way the fork has that one request and
//! is gone after it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use mayfly_wire::v1::InvokeStart;
use tokio::sync::Semaphore;

use crate::functions::{Answer, Fork, Function, Functions, Made, Problem, Spec};

/// How many forks are made at once ahead of requests. A request that finds none waiting does not queue behind these.
const AHEAD: usize = 4;

struct Known {
    function: Arc<Function>,
    waiting: VecDeque<Fork>,
    coming: usize,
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
    ahead: Semaphore,
    /// One permit for each request that has a machine.
    most: Arc<Semaphore>,
}

/// What a request came to, and what it took.
pub struct Reply {
    pub function: Arc<Function>,
    pub answer: Answer,
    /// How long the request waited for its machine: nothing when one waited for it.
    pub waited: Duration,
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
            ahead: Semaphore::new(AHEAD),
            most: Arc::new(Semaphore::new(most)),
        })
    }

    /// Reads the functions from the cluster, now and then every second: another daemon or `mayfly deploy` may have
    /// changed them.
    pub async fn follow(self: Arc<Self>) {
        loop {
            if let Err(problem) = self.refresh().await {
                eprintln!("mayfly: the functions could not be read: {problem}");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    pub async fn refresh(self: &Arc<Self>) -> Result<(), Problem> {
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
                        }
                        while it.waiting.len() > function.standby {
                            old.extend(it.waiting.pop_back());
                        }
                        it.function = Arc::new(function);
                    }
                    None => {
                        let name = function.name.clone();
                        let function = Arc::new(function);
                        known.insert(name, Known { function, waiting: VecDeque::new(), coming: 0 });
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
        let made = self.functions.fork(&function).await;
        let failed = made.is_err();
        let late = {
            let mut known = hold(&self.known);
            let it = known.get_mut(&function.name);
            match (it, made) {
                (Some(it), Ok(fork)) => {
                    it.coming -= 1;
                    if it.function.version == function.version {
                        it.waiting.push_back(fork);
                        None
                    } else {
                        Some(fork)
                    }
                }
                (it, Err(problem)) => {
                    eprintln!("mayfly: {} was not forked: {problem}", function.name);
                    if let Some(it) = it {
                        it.coming -= 1;
                    }
                    None
                }
                (None, Ok(fork)) => Some(fork),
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

    pub async fn remove(self: &Arc<Self>, name: &str) -> Result<bool, Problem> {
        let failed = hold(&self.making).remove(name).is_some();
        let known = self.get(name).is_some();
        if known {
            self.functions.remove(name).await?;
            self.refresh().await?;
        }
        Ok(known || failed)
    }

    pub async fn invoke(
        self: &Arc<Self>,
        name: &str,
        start: InvokeStart,
        payload: &[u8],
    ) -> Result<Reply, Refused> {
        let (function, fork) = {
            let mut known = hold(&self.known);
            let Some(it) = known.get_mut(name) else {
                drop(known);
                return Err(match self.making(name) {
                    Some(making) => Refused::NotReady(making),
                    None => Refused::NoSuchFunction,
                });
            };
            (it.function.clone(), it.waiting.pop_front())
        };
        let Ok(turn) = self.most.clone().try_acquire_owned() else {
            if let Some(fork) = fork {
                self.give_back(&function, fork);
            }
            return Err(Refused::TooMany);
        };
        let (fork, waited) = match fork {
            Some(fork) => (fork, Duration::ZERO),
            None => {
                let fork = self.functions.fork(&function).await?;
                let took = fork.took;
                (fork, took)
            }
        };
        self.fill();
        let start = InvokeStart { timeout_ms: function.timeout_ms, ..start };
        let answer = self.functions.invoke(&fork, start, payload).await;
        let pool = self.clone();
        tokio::spawn(async move {
            pool.end(fork).await;
            // Its memory is free only now.
            drop(turn);
        });
        Ok(Reply { function, answer: answer?, waited })
    }

    fn give_back(self: &Arc<Self>, function: &Function, fork: Fork) {
        if let Some(it) = hold(&self.known).get_mut(&function.name)
            && it.function.version == function.version
        {
            it.waiting.push_front(fork);
            return;
        }
        self.discard(fork);
    }

    /// Removes every fork that waits, before the daemon ends.
    pub async fn close(&self) {
        let waiting: Vec<_> = {
            let mut known = hold(&self.known);
            known.drain().flat_map(|(_, it)| it.waiting).collect()
        };
        for fork in waiting {
            self.end(fork).await;
        }
    }
}
