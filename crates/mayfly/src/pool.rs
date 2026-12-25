//! Who answers a request: a fork that already waits, or one made for it. Either way the fork has that one request and
//! is gone after it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use mayfly_wire::v1::{Failure, InvokeStart};
use tokio::sync::{Semaphore, oneshot};
use virtax::MachineId;

use crate::functions::{Answer, Fork, Function, Functions, Made, Problem, Spec};

/// How far back the requests for a function are counted.
const LOOKS_BACK: Duration = Duration::from_secs(10);

/// How long a fork may keep its turn. One that takes longer waits for something, not for a processor, and a function that
/// is slow to start should not hold up the others.
const TURN: Duration = Duration::from_secs(5);

/// How much a function is asked for, which says how many forks should wait for its next requests.
#[derive(Default)]
struct Demand {
    asked: VecDeque<Instant>,
    /// What it takes to make a fork, the newest ones counting most.
    lead: Duration,
}

impl Demand {
    fn made(&mut self, took: Duration) {
        self.lead = if self.lead.is_zero() { took } else { (self.lead * 3 + took) / 4 };
    }

    /// While a fork is made, so many requests come on average, and in a bad moment the root of that more, or twice it.
    /// That many forks waiting is enough for most requests to find one.
    fn wants(&mut self, least: usize, most: usize, now: Instant) -> usize {
        while self.asked.front().is_some_and(|at| now - *at > LOOKS_BACK) {
            self.asked.pop_front();
        }
        let Some(first) = self.asked.front() else { return least };
        let span = (now - *first).clamp(Duration::from_secs(1), LOOKS_BACK);
        let come = self.asked.len() as f64 * self.lead.as_secs_f64() / span.as_secs_f64();
        ((come + 1.5 * come.sqrt()).ceil() as usize).clamp(least, most.max(least))
    }
}

/// A fork, and the version of the function it is of.
type Ready = (Arc<Function>, Fork);

struct Known {
    function: Arc<Function>,
    waiting: VecDeque<Fork>,
    /// Forks of this version that are being made or wait for their turn to be.
    coming: usize,
    /// Requests that found no fork waiting, the oldest first. Each has ordered one, and takes the first that comes.
    hoping: VecDeque<oneshot::Sender<Result<Ready, Problem>>>,
    demand: Demand,
}

impl Known {
    fn new(function: Arc<Function>) -> Self {
        let (waiting, hoping, demand) = Default::default();
        Self { function, waiting, coming: 0, hoping, demand }
    }

    /// How many forks should be waiting now.
    fn wants(&mut self) -> usize {
        let Function { kept, .. } = &*self.function;
        self.demand.wants(kept.standby, kept.standby_most, Instant::now())
    }

    /// A fork was made: it goes to the request that has hoped longest, or waits.
    fn came(&mut self, mut fork: Fork) {
        self.coming = self.coming.saturating_sub(1);
        self.demand.made(fork.took());
        while let Some(request) = self.hoping.pop_front() {
            match request.send(Ok((self.function.clone(), fork))) {
                Ok(()) => return,
                Err(Ok((_, back))) => fork = back,
                Err(Err(_)) => unreachable!("a fork was sent"),
            }
        }
        self.waiting.push_back(fork);
    }

    /// A fork could not be made. When too few others come for the requests that hope, one of them has to be told.
    fn failed(&mut self, problem: Problem) {
        self.coming = self.coming.saturating_sub(1);
        if self.hoping.len() > self.coming
            && let Some(request) = self.hoping.pop_front()
        {
            let _ = request.send(Err(problem));
        }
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
    /// One permit for each fork that is being made. More at once would only make each other late: starting one is work
    /// for a processor, and the first requests are answered sooner when the last ones wait.
    starting: Semaphore,
    /// Read by whatever makes a fork, until that is where the end of the daemon finds it.
    forking: tokio::sync::RwLock<()>,
    /// The functions of which a failed request is being kept: one at a time of each.
    keeping: Mutex<HashSet<String>>,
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
    pub fn says(&self) -> [(&'static str, String); 6] {
        let [queue, disk, start, init] = self.waits.map(|span| span.as_micros().to_string());
        [
            ("x-mayfly-machine", self.machine.to_string()),
            ("x-mayfly-queue-us", queue),
            ("x-mayfly-disk-us", disk),
            ("x-mayfly-start-us", start),
            ("x-mayfly-init-us", init),
            ("x-mayfly-function-us", self.answer.end.micros.to_string()),
        ]
    }
}

/// Splits what a request waited for its fork: for the fork's turn to be made, for its disk, for its start, and for the
/// function's program when that starts in the fork. All of it is under the start when the fork was on its way before.
fn waits(waited: Duration, fork: &Fork) -> [Duration; 4] {
    match waited.checked_sub(fork.took()) {
        Some(queue) => [queue, fork.disk, fork.start, fork.init],
        None => [Duration::ZERO, Duration::ZERO, waited, Duration::ZERO],
    }
}

/// What a request came to, and what it took.
pub struct Reply {
    pub function: Arc<Function>,
    /// The machine it ran in, which is gone by now or about to be.
    pub machine: MachineId,
    pub answer: Answer,
    /// How long the request waited for its machine, as [`waits`] splits it. Nothing when a fork was waiting for it.
    pub waits: [Duration; 4],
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
    pub fn new(functions: Functions, most: usize, starting: usize) -> Arc<Self> {
        Arc::new(Self {
            functions,
            known: Mutex::default(),
            making: Mutex::default(),
            reading: tokio::sync::Mutex::default(),
            starting: Semaphore::new(starting),
            forking: tokio::sync::RwLock::default(),
            keeping: Mutex::default(),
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
                        if it.function.point != function.point {
                            // What comes is of the old version too, and nobody takes it. The requests that hope get
                            // forks of the new one.
                            old.extend(it.waiting.drain(..));
                            it.coming = 0;
                        }
                        it.function = Arc::new(function);
                        let wants = it.wants();
                        while it.waiting.len() > wants {
                            old.extend(it.waiting.pop_front());
                        }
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

    /// Orders forks until every function has as many as it should.
    fn fill(self: &Arc<Self>) {
        for it in hold(&self.known).values_mut() {
            self.order(it);
        }
    }

    /// Orders forks of a function: one for each request that hopes, and as many as should wait.
    fn order(self: &Arc<Self>, it: &mut Known) {
        let ahead = if self.closing.load(Ordering::Relaxed) { 0 } else { it.wants() };
        while it.waiting.len() + it.coming < ahead + it.hoping.len() {
            it.coming += 1;
            tokio::spawn(self.clone().fork(it.function.clone()));
        }
    }

    async fn fork(self: Arc<Self>, function: Arc<Function>) {
        /// The function, if this is still the version that is called.
        fn current<'a>(
            known: &'a mut HashMap<String, Known>,
            function: &Function,
        ) -> Option<&'a mut Known> {
            known.get_mut(&function.name).filter(|it| it.function.point == function.point)
        }
        let _forking = self.forking.read().await;
        let turn = self.starting.acquire().await;
        let closing = self.closing.load(Ordering::Relaxed);
        if current(&mut hold(&self.known), &function)
            .is_none_or(|it| closing && it.hoping.is_empty())
        {
            return;
        }
        let mut fork = std::pin::pin!(self.functions.fork(&function));
        let made = match tokio::time::timeout(TURN, &mut fork).await {
            Ok(made) => made,
            Err(_) => {
                drop(turn);
                fork.await
            }
        };
        if made.is_err() {
            // An update removes the point of the version before. The requests that hope get forks of the new one then,
            // once it is known here.
            if let Err(problem) = self.refresh().await {
                eprintln!("mayfly: the functions could not be read: {problem}");
            }
        }
        let late = match (current(&mut hold(&self.known), &function), made) {
            (Some(it), Ok(fork)) => {
                it.came(fork);
                None
            }
            (it, Err(problem)) => {
                eprintln!("mayfly: {} was not forked: {problem}", function.name);
                if let Some(it) = it {
                    it.failed(problem);
                }
                None
            }
            (None, Ok(fork)) => Some(fork),
        };
        if let Some(fork) = late {
            self.discard(fork);
        }
    }

    fn discard(self: &Arc<Self>, fork: Fork) {
        let pool = self.clone();
        tokio::spawn(async move { pool.end(fork).await });
    }

    /// Keeps a request that failed, so that it can be run again. Its caller has its answer by now.
    async fn keep(&self, fork: &Fork, function: &Function, request: &str, failure: &Failure) {
        if function.keeps == 0 || !hold(&self.keeping).insert(function.name.clone()) {
            return;
        }
        match self.functions.keep(fork, function, request, failure).await {
            Ok(Some(failed)) => println!(
                "mayfly: {}: a request failed, {}: {}. Again: mayfly replay {request}",
                failed.function, failed.kind, failed.message
            ),
            Ok(None) => {}
            Err(problem) => eprintln!("mayfly: request {request} was not kept: {problem}"),
        }
        hold(&self.keeping).remove(&function.name);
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
        let ready = {
            let mut known = hold(&self.known);
            let Some(it) = known.get_mut(name) else {
                return Err(making.map_or(Refused::NoSuchFunction, Refused::NotReady));
            };
            it.demand.asked.push_back(asked);
            let ready = match it.waiting.pop_front() {
                Some(fork) => Ok((it.function.clone(), fork)),
                None => {
                    let (request, hope) = oneshot::channel();
                    it.hoping.push_back(request);
                    Err(hope)
                }
            };
            self.order(it);
            ready
        };
        let ((function, fork), waits) = match ready {
            Ok(ready) => (ready, [Duration::ZERO; 4]),
            Err(hope) => {
                // Nobody is left to tell when the function is removed.
                let ready = hope.await.map_err(|_| Refused::NoSuchFunction)??;
                let waits = waits(asked.elapsed(), &ready.1);
                (ready, waits)
            }
        };
        let start = InvokeStart { timeout_ms: function.timeout_ms, ..start };
        let request = start.request_id.clone();
        let answer = self.functions.invoke(&fork, start, payload).await;
        let (pool, machine) = (self.clone(), fork.machine.clone());
        let failure = answer.as_ref().ok().and_then(|answer| answer.end.failure.clone());
        let failure = failure.map(|failure| (failure, function.clone()));
        tokio::spawn(async move {
            if let Some((failure, function)) = failure {
                pool.keep(&fork, &function, &request, &failure).await;
            }
            pool.end(fork).await;
            // Its memory is free only now.
            drop(turn);
        });
        Ok(Reply { function, machine, answer: answer?, waits })
    }

    /// Removes every fork before the daemon ends. First the requests that were accepted get their machines and have them
    /// removed, then nothing is being made any more, and then only those are left that wait.
    pub async fn close(&self, most: usize) {
        self.closing.store(true, Ordering::Relaxed);
        let _requests = self.most.acquire_many(most as u32).await;
        let _forks = self.forking.write().await;
        let waiting: Vec<_> =
            hold(&self.known).values_mut().flat_map(|it| std::mem::take(&mut it.waiting)).collect();
        for fork in waiting {
            self.end(fork).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn fork(id: &str) -> Fork {
        Fork { machine: id.into(), disk: 100 * MS, start: 200 * MS, init: 700 * MS }
    }

    #[test]
    fn a_fork_goes_to_the_request_that_hopes_longest() {
        let mut it = Known::new(Arc::new(Function::sample()));
        let (first, mut gets_first) = oneshot::channel();
        let (gone, gets_none) = oneshot::channel();
        let (second, mut gets_second) = oneshot::channel();
        it.hoping.extend([first, gone, second]);
        it.coming = 3;
        drop(gets_none);
        for id in ["mch_1", "mch_2", "mch_3"] {
            it.came(fork(id));
        }
        assert_eq!(gets_first.try_recv().unwrap().unwrap().1.machine, "mch_1".into());
        assert_eq!(gets_second.try_recv().unwrap().unwrap().1.machine, "mch_2".into());
        assert_eq!((it.waiting.len(), it.coming), (1, 0));
        assert_eq!(it.waiting[0].machine, "mch_3".into());
    }

    #[test]
    fn a_request_is_told_of_a_failure_when_no_other_fork_comes_for_it() {
        let mut it = Known::new(Arc::new(Function::sample()));
        let (request, mut gets) = oneshot::channel();
        it.hoping.push_back(request);
        it.coming = 2;
        it.failed(Problem::Other("one".into()));
        assert!(gets.try_recv().is_err() && it.hoping.len() == 1);
        it.failed(Problem::Other("two".into()));
        assert_eq!(gets.try_recv().unwrap().unwrap_err().to_string(), "two");
    }

    #[test]
    fn what_a_request_waited_for() {
        let fork = fork("mch_1");
        assert_eq!(waits(1500 * MS, &fork), [500 * MS, 100 * MS, 200 * MS, 700 * MS]);
        assert_eq!(
            waits(400 * MS, &fork),
            [Duration::ZERO, Duration::ZERO, 400 * MS, Duration::ZERO]
        );
    }

    #[test]
    fn as_many_wait_as_come_while_one_is_made() {
        let (begin, second) = (Instant::now(), Duration::from_secs(1));
        let mut demand = Demand::default();
        demand.made(2 * second);
        assert_eq!(demand.wants(1, 9, begin), 1);
        // Two a second for ten seconds, and two seconds for a fork: four come meanwhile, and three more to be safe.
        demand.asked.extend((0..20).map(|n| begin + n * second / 2));
        assert_eq!(demand.wants(1, 9, begin + 10 * second), 7);
        assert_eq!(demand.wants(1, 5, begin + 10 * second), 5);
        assert_eq!(demand.wants(2, 0, begin + 10 * second), 2);
        // And when nobody asks any more, only those that always wait.
        assert_eq!(demand.wants(1, 9, begin + 30 * second), 1);
        assert_eq!(demand.wants(0, 9, begin + 30 * second), 0);
    }
}
