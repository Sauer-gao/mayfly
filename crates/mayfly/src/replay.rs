//! A request that failed, run again.
//!
//! Every request of a function starts from the same point, in a machine that nobody used before. So there is nothing to
//! record of a request but its event: the point is all of its past. When one fails, the daemon takes a point of its
//! machine before that is gone. These commands find it in the cluster, and need no daemon.
//!
//! A run starts from the function's own point and gets the same event with the same id. Its machine's clock is put back to
//! when the request came. What can still differ is what comes from outside of the machine: the random numbers of its kernel,
//! what answers it over the network, and how its threads take turns.

use std::error::Error;
use std::fmt::Write;
use std::sync::Arc;

use clap::Subcommand;
use mayfly_wire::v1::{InvokeEnd, InvokeStart};
use time::OffsetDateTime;
use time::macros::format_description;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use virtax::{Client, MachineId};

use crate::functions::{Answer, Failed, Function, Functions, Problem, message};

/// How many runs have a machine at once.
const AT_ONCE: usize = 4;

/// How much of an event or an answer is shown.
const SHOWN: usize = 200;

type Done = Result<bool, Box<dyn Error>>;

#[derive(Subcommand)]
pub enum Does {
    /// List the requests that failed and are kept.
    Failures {
        /// Only those of this function.
        function: Option<String>,
    },
    /// Run a failed request again, each time in a new machine from the point it started from, and compare.
    ///
    /// It succeeds when every run fails as the request did. With --newest it succeeds when no run fails.
    Replay {
        /// The request's id, or how it begins.
        request: String,
        #[arg(long, default_value_t = 5)]
        times: usize,
        /// Run it in the newest version of the function instead: is it mended?
        #[arg(long)]
        newest: bool,
        /// Leave the machines' clocks alone. They are put back to when the request came otherwise.
        #[arg(long)]
        now: bool,
    },
    /// Print the event of a failed request.
    Event { request: String },
    /// Start a machine that is as a failed request left its own, and leave it to be looked at.
    Open { request: String },
    /// Remove every machine that was opened.
    Close,
    /// Remove a failed request.
    Forget { request: String },
}

impl Does {
    pub async fn done(self) -> Done {
        let functions = Functions::new(Client::from_env().await?);
        match self {
            Self::Failures { function } => list(&functions, function.as_deref()).await,
            Self::Replay { request, times, newest, now } => {
                let failed = find(&functions, &request).await?;
                replay(functions, failed, times, newest, now).await
            }
            Self::Event { request } => {
                let (_, event) = functions.recall(&find(&functions, &request).await?).await?;
                std::io::Write::write_all(&mut std::io::stdout(), &event)?;
                Ok(true)
            }
            Self::Open { request } => open(&functions, &find(&functions, &request).await?).await,
            Self::Close => {
                println!("{} machines removed", functions.close().await?);
                Ok(true)
            }
            Self::Forget { request } => {
                functions.forget(&find(&functions, &request).await?).await?;
                Ok(true)
            }
        }
    }
}

async fn find(functions: &Functions, request: &str) -> Result<Failed, Box<dyn Error>> {
    let mut found = functions.failures(None).await?;
    found.retain(|failed| !request.is_empty() && failed.request.starts_with(request));
    match found.len() {
        1 => Ok(found.remove(0)),
        0 => Err(format!("no failed request {request} is kept").into()),
        many => Err(format!("{many} failed requests begin with {request:?}").into()),
    }
}

fn at(when: OffsetDateTime) -> String {
    let format = format_description!("[year]-[month]-[day] [hour]:[minute]:[second]Z");
    when.format(&format).unwrap_or_default()
}

async fn list(functions: &Functions, function: Option<&str>) -> Done {
    let all = functions.failures(function).await?;
    if all.is_empty() {
        println!("no failed request is kept");
    }
    for failed in all {
        let when = failed.made.map(|made| at(made.into())).unwrap_or_default();
        let Failed { request, function, version, kind, message, .. } = &failed;
        println!("{request}  {when}  {function} {version}  {kind}  {message}");
    }
    Ok(true)
}

/// A text or its beginning, on one line.
fn short(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    let mut short: String =
        text.chars().take(SHOWN).map(|c| if c == '\n' { ' ' } else { c }).collect();
    if text.chars().nth(SHOWN).is_some() {
        let _ = write!(short, "… ({} bytes)", bytes.len());
    }
    short
}

/// What came of a run, in a line.
fn came(answer: &Answer) -> String {
    match &answer.end.failure {
        Some(failure) => format!("{}  {}", failure.kind, short(message(failure).as_bytes())),
        None => format!("answered  {}", short(&answer.payload)),
    }
}

/// Whether a run failed as the request did, down to the last byte of what its caller got.
fn same(run: &InvokeEnd, was: &InvokeEnd) -> bool {
    run.failure.is_some() && run.failure == was.failure
}

/// What the runs say of the failure. The last is whether it also failed with the clock of now, when that was tried.
fn verdict(same: usize, times: usize, now: Option<bool>) -> &'static str {
    match (same, now) {
        (0, _) => {
            "It did not come again. The point, the event and the clock were the request's, so it came from outside \
             of them: a random number, an answer from the network, or how threads took turns."
        }
        (some, _) if some < times => {
            "It comes and goes with the same point, event and clock, so it is chance: a random number, an answer \
             from the network, or how threads take turns."
        }
        (_, Some(false)) => {
            "It comes every time with the clock put back, and not with the clock of now: it is the time it fails on."
        }
        (_, Some(true)) => {
            "It comes every time, whatever the clock says: look at the code and the event."
        }
        (_, None) => "It comes every time.",
    }
}

struct Again {
    functions: Functions,
    function: Function,
    start: InvokeStart,
    event: Vec<u8>,
    turns: Semaphore,
}

impl Again {
    async fn run(&self, clock_micros: u64) -> Result<(MachineId, Answer), Problem> {
        let _turn = self.turns.acquire().await;
        let fork = self.functions.fork_at(&self.function, clock_micros).await?;
        let start = InvokeStart {
            clock_micros,
            timeout_ms: self.function.timeout_ms,
            ..self.start.clone()
        };
        let answer = self.functions.invoke(&fork, start, &self.event).await;
        self.functions.discard(&fork.machine).await?;
        Ok((fork.machine, answer?))
    }
}

async fn replay(
    functions: Functions,
    failed: Failed,
    times: usize,
    newest: bool,
    now: bool,
) -> Done {
    let function = functions.function_of(&failed, newest).await?;
    let (recalled, event) = functions.recall(&failed).await?;
    let (start, was) = (recalled.start.unwrap_or_default(), recalled.end.unwrap_or_default());
    let when = OffsetDateTime::from_unix_timestamp_nanos(i128::from(recalled.came_micros) * 1000)?;
    println!(
        "request  {} of {} version {}, {}",
        failed.request,
        failed.function,
        failed.version,
        at(when)
    );
    println!("event    {}", short(&event));
    println!("failed   {}  {}", failed.kind, failed.message);
    let clock = if now { 0 } else { recalled.came_micros };
    println!(
        "\n{times} times from the point of version {}, the clock {}:",
        function.version,
        if now { "left alone" } else { "put back to then" },
    );
    let turns = Semaphore::new(AT_ONCE);
    let again = Arc::new(Again { functions, function, start, event, turns });
    let mut runs = JoinSet::new();
    for _ in 0..times {
        let again = again.clone();
        runs.spawn(async move { again.run(clock).await });
    }
    let (mut alike, mut failures, mut n) = (0, 0, 0);
    while let Some(run) = runs.join_next().await {
        let (machine, answer) = run??;
        n += 1;
        alike += usize::from(same(&answer.end, &was));
        failures += usize::from(answer.end.failure.is_some());
        let says = if same(&answer.end, &was) { "the same" } else { "OTHERWISE" };
        println!("{n:>3}  {machine}  {says}  {}", came(&answer));
    }
    if newest {
        println!("\n{failures} of {times} runs failed in version {}.", again.function.version);
        return Ok(failures == 0);
    }
    println!("\nthe same {alike} of {times}, to the last byte");
    let mut with_now = None;
    if !now && times > 0 && alike == times {
        let (machine, answer) = again.run(0).await?;
        let says = if same(&answer.end, &was) { "the same" } else { "OTHERWISE" };
        println!("the clock of now:\n     {machine}  {says}  {}", came(&answer));
        with_now = Some(same(&answer.end, &was));
    }
    println!("\n{}", verdict(alike, times, with_now));
    Ok(alike == times)
}

async fn open(functions: &Functions, failed: &Failed) -> Done {
    let (machine, process) = functions.open(failed).await?;
    let there = match process {
        0 => "The function's process had ended. Its files are there.".to_owned(),
        _ => {
            format!("The function is there with its files and its memory. It is process {process}.")
        }
    };
    println!(
        "{machine} is as request {} left its machine.\n{there}\n\n  \
         vx machine exec {machine} -- sh\n\n\
         It stays until: mayfly close",
        failed.request
    );
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mayfly_wire::v1::Failure;

    fn end(body: Option<&str>, log: &str) -> InvokeEnd {
        let failure = body.map(|body| Failure { kind: "Unhandled".into(), body: body.into() });
        InvokeEnd { failure, log: log.into(), ..InvokeEnd::default() }
    }

    #[test]
    fn a_run_is_the_same_by_what_its_caller_got() {
        let was = end(Some("{1}"), "at 10:00");
        assert!(same(&end(Some("{1}"), "at 10:01"), &was));
        assert!(!same(&end(Some("{2}"), "at 10:00"), &was));
        assert!(!same(&end(None, ""), &was));
        assert!(!same(&end(None, ""), &end(None, "")));
    }

    #[test]
    fn what_runs_say() {
        assert!(verdict(0, 5, None).contains("did not come again"));
        assert!(verdict(3, 5, None).contains("chance"));
        assert!(verdict(5, 5, Some(false)).contains("the time"));
        assert!(verdict(5, 5, Some(true)).contains("look at the code and the event"));
    }

    #[test]
    fn long_texts_are_cut() {
        assert_eq!(short(b"a\nb"), "a b");
        let long = "é".repeat(300);
        assert!(short(long.as_bytes()).ends_with("é… (600 bytes)"));
    }
}
