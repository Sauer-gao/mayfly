//! The guest service: the Runtime API for the function on one side, mayflyd on the other.

use std::error::Error;
use std::io;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixListener as StdUnixListener};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use mayfly_wire::init::guest_server::{Guest, GuestServer};
use mayfly_wire::init::{ConfigureAnswer, ConfigureRequest, HookAnswer, HookRequest, Moment};
use mayfly_wire::v1::function_server::{Function, FunctionServer};
use mayfly_wire::v1::{
    BeginAnswer, BeginRequest, Failure, InvokeAnswer, InvokeEnd, InvokeRequest, InvokeStart,
    ReadyAnswer, ReadyRequest, RecallAnswer, RecallRequest, Recalled, invoke_answer,
    invoke_request, recall_answer,
};
use mayfly_wire::{CHUNK, MOST_PAYLOAD};
use rustix::time::{ClockId, Timespec, clock_settime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::Stream;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status, Streaming};

use crate::inside::{Event, Inside, Outcome, Phase, failure, hold};
use crate::{api, code, run};

/// Where the function finds the Runtime API. On Lambda it is 127.0.0.1:9001 too.
pub const API: &str = "127.0.0.1:9001";

type Problem = Box<dyn Error + Send + Sync>;

#[tokio::main(flavor = "current_thread")]
pub async fn serve(socket: &Path) -> Result<(), Problem> {
    match std::fs::remove_file(socket) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }
    let (drain, asks) = mpsc::channel(1);
    let (rehearse, rehearsals) = mpsc::channel(1);
    let inside = Arc::new(Inside::new(drain, rehearse));
    let function = TcpListener::bind(API).await?;
    let parent = StdUnixListener::bind_addr(&SocketAddr::from_abstract_name(run::HEARS)?)?;
    parent.set_nonblocking(true)?;
    let mayflyd = UnixListener::bind(socket)?;
    let answers = Answers(inside.clone());
    let calls = tonic::transport::Server::builder()
        .add_service(GuestServer::new(answers.clone()))
        .add_service(FunctionServer::new(answers))
        .serve_with_incoming(UnixListenerStream::new(mayflyd));
    tokio::select! {
        ended = calls => ended?,
        ended = axum::serve(function, api::router(inside.clone())) => ended?,
        ended = hear(UnixListener::from_std(parent)?, inside, asks, rehearsals) => ended?,
    }
    Ok(())
}

/// Hears from the function's parent what the function writes and how it ends. Virtax starts a machine's command
/// again when it is told to, so there can be one parent after another.
async fn hear(
    listener: UnixListener,
    inside: Arc<Inside>,
    mut asks: mpsc::Receiver<oneshot::Sender<()>>,
    mut rehearsals: mpsc::Receiver<oneshot::Sender<()>>,
) -> io::Result<()> {
    loop {
        let (parent, _) = listener.accept().await?;
        if let Err(error) = follow(parent, &inside, &mut asks, &mut rehearsals).await {
            inside.fail(failure("Runtime.ExitError", format!("Error: Runtime exited: {error}")));
        }
    }
}

async fn follow(
    parent: UnixStream,
    inside: &Inside,
    asks: &mut mpsc::Receiver<oneshot::Sender<()>>,
    rehearsals: &mut mpsc::Receiver<oneshot::Sender<()>>,
) -> io::Result<()> {
    let (mut says, mut hears) = parent.into_split();
    let mut begun = inside.begun.subscribe();
    loop {
        tokio::select! {
            _ = begun.wait_for(|begun| *begun) => break,
            Some(done) = rehearsals.recv() => {
                hears.write_all(&[run::REHEARSE]).await?;
                frame(&mut says).await?;
                let _ = done.send(());
            }
        }
    }
    inside.begins();
    hears.write_all(&[run::START]).await?;
    // Frames are read by a task of their own: a frame half read must not be dropped when a question comes.
    let (tell, mut frames) = mpsc::channel(16);
    tokio::spawn(async move {
        while let Ok(frame) = frame(&mut says).await {
            if tell.send(frame).await.is_err() {
                return;
            }
        }
    });
    let mut asking: Option<oneshot::Sender<()>> = None;
    let mut ended = false;
    loop {
        tokio::select! {
            frame = frames.recv() => match frame {
                Some((run::WROTE, bytes)) => inside.wrote(&bytes),
                Some((run::STARTED, number)) => {
                    let number = number.try_into().map_or(0, u32::from_be_bytes);
                    inside.process.store(number, Relaxed);
                }
                Some((run::DRAINED, _)) => {
                    if let Some(ask) = asking.take() {
                        let _ = ask.send(());
                    }
                }
                Some((run::ENDED, how)) => {
                    inside.process.store(0, Relaxed);
                    let how = String::from_utf8_lossy(&how).into_owned();
                    inside.fail(failure(
                        "Runtime.ExitError",
                        format!("Error: Runtime exited with error: {how}"),
                    ));
                    // The connection stays: the parent ends with it, and the machine with the parent.
                    ended = true;
                }
                Some((kind, _)) => return Err(io::Error::other(format!("a frame of kind {kind}"))),
                None if ended => return Ok(()),
                None => return Err(io::ErrorKind::UnexpectedEof.into()),
            },
            Some(ask) = asks.recv(), if asking.is_none() => if ended {
                // The parent handed on everything before it said that the function ended.
                let _ = ask.send(());
            } else {
                hears.write_all(b"?").await?;
                asking = Some(ask);
            }
        }
    }
}

async fn frame(from: &mut (impl AsyncReadExt + Unpin)) -> io::Result<(u8, Vec<u8>)> {
    let kind = from.read_u8().await?;
    let length = from.read_u32().await?;
    let mut bytes = vec![0; length as usize];
    from.read_exact(&mut bytes).await?;
    Ok((kind, bytes))
}

#[derive(Clone)]
struct Answers(Arc<Inside>);

#[tonic::async_trait]
impl Guest for Answers {
    async fn configure(
        &self,
        _: Request<ConfigureRequest>,
    ) -> Result<Response<ConfigureAnswer>, Status> {
        Ok(Response::new(ConfigureAnswer { configured: true }))
    }

    async fn hook(&self, request: Request<HookRequest>) -> Result<Response<HookAnswer>, Status> {
        if request.into_inner().moment() == Moment::HookAfterStartFromPoint {
            self.0.restored.send_replace(true);
        }
        Ok(Response::new(HookAnswer { done: true }))
    }
}

#[tonic::async_trait]
impl Function for Answers {
    type InvokeStream = Pin<Box<dyn Stream<Item = Result<InvokeAnswer, Status>> + Send>>;
    type RecallStream = Pin<Box<dyn Stream<Item = Result<RecallAnswer, Status>> + Send>>;

    async fn begin(
        &self,
        request: Request<Streaming<BeginRequest>>,
    ) -> Result<Response<BeginAnswer>, Status> {
        let mut said = request.into_inner();
        let (mut zip, mut hold, mut rehearse, mut clock) = (Vec::new(), false, false, 0);
        while let Some(part) = said.message().await? {
            zip.extend_from_slice(&part.zip);
            hold |= part.hold;
            rehearse |= part.rehearse;
            clock = clock.max(part.clock_micros);
        }
        set_clock(clock)?;
        let mut files = 0;
        if !zip.is_empty() {
            let root = std::env::var_os("LAMBDA_TASK_ROOT").unwrap_or_else(|| "/var/task".into());
            files = code::unpack(zip, root.as_ref()).map_err(|error| {
                Status::invalid_argument(format!("the code's zip file: {error}"))
            })?;
        }
        if !hold {
            self.0.begun.send_replace(true);
        } else if rehearse {
            self.0.rehearsed().await;
        }
        Ok(Response::new(BeginAnswer { files }))
    }

    async fn ready(&self, _: Request<ReadyRequest>) -> Result<Response<ReadyAnswer>, Status> {
        let mut phase = self.0.phase.subscribe();
        let settled = phase.wait_for(|phase| *phase != Phase::Starting).await;
        let phase = settled.map_err(|_| Status::internal("the service ends"))?.clone();
        let log = self.0.written().await;
        Ok(Response::new(match phase {
            Phase::Settled { restores, took } => {
                ReadyAnswer { init_micros: took.as_micros() as u64, failure: None, restores, log }
            }
            Phase::Failed(failure) => {
                ReadyAnswer { failure: Some(failure), log, ..ReadyAnswer::default() }
            }
            Phase::Starting => return Err(Status::internal("the function is still starting")),
        }))
    }

    async fn invoke(
        &self,
        request: Request<Streaming<InvokeRequest>>,
    ) -> Result<Response<Self::InvokeStream>, Status> {
        let (start, payload) = receive(request.into_inner()).await?;
        set_clock(start.clock_micros)?;
        let began = Instant::now();
        let recalled = Recalled {
            start: Some(InvokeStart { clock_micros: 0, ..start.clone() }),
            came_micros: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |at| at.as_micros() as u64),
            end: None,
            process: 0,
        };
        hold(&self.0.had).get_or_insert((recalled, payload.clone()));
        let timeout = Duration::from_millis(start.timeout_ms);
        let id = start.request_id.clone();
        // A function that failed while it started, or while it was restored, has nobody to take an event.
        let ended = self.0.phase.borrow().clone();
        // The hook says so too, but a hook that virtax gave up on must not hold a function for ever.
        self.0.restored.send_replace(true);
        let outcome = if let Phase::Failed(failure) = ended {
            Outcome::Failed(failure)
        } else {
            let Some(told) = self.0.give(Event { start, payload }) else {
                return Err(Status::failed_precondition("this machine has had its one event"));
            };
            match tokio::time::timeout(timeout, told).await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) => return Err(Status::internal("the function's answer is lost")),
                Err(_) => Outcome::Failed(failure(
                    "Sandbox.Timedout",
                    format!(
                        "RequestId: {id} Error: Task timed out after {:.2} seconds",
                        timeout.as_secs_f64()
                    ),
                )),
            }
        };
        let micros = began.elapsed().as_micros() as u64;
        let mut end = InvokeEnd {
            micros,
            memory_used: memory_used().unwrap_or_default(),
            log: self.0.written().await,
            ..InvokeEnd::default()
        };
        let payload = match outcome {
            Outcome::Answered { payload, content_type } => {
                end.content_type = content_type;
                payload
            }
            Outcome::Failed(failure) => {
                end.failure = Some(named(failure, &id));
                Bytes::new()
            }
        };
        if let Some((had, _)) = &mut *hold(&self.0.had) {
            had.end = Some(end.clone());
        }
        let answers = (0..payload.len())
            .step_by(CHUNK)
            .map(|at| payload.slice(at..payload.len().min(at + CHUNK)))
            .map(|part| invoke_answer::Is::Payload(part.into()))
            .chain([invoke_answer::Is::End(end)])
            .map(|is| Ok(InvokeAnswer { is: Some(is) }))
            .collect::<Vec<_>>();
        Ok(Response::new(Box::pin(tokio_stream::iter(answers))))
    }

    async fn recall(
        &self,
        _: Request<RecallRequest>,
    ) -> Result<Response<Self::RecallStream>, Status> {
        let Some((mut recalled, payload)) = hold(&self.0.had).clone() else {
            return Err(Status::failed_precondition("this machine has had no event"));
        };
        recalled.process = self.0.process.load(Relaxed);
        let answers = std::iter::once(recall_answer::Is::Recalled(recalled))
            .chain(payload.chunks(CHUNK).map(|part| recall_answer::Is::Payload(part.to_vec())))
            .map(|is| Ok(RecallAnswer { is: Some(is) }))
            .collect::<Vec<_>>();
        Ok(Response::new(Box::pin(tokio_stream::iter(answers))))
    }
}

/// Sets this machine's clock, unless it is 0. Only the wall clock: timeouts are counted by another.
fn set_clock(micros: u64) -> Result<(), Status> {
    if micros == 0 {
        return Ok(());
    }
    let at = Timespec {
        tv_sec: (micros / 1_000_000) as i64,
        tv_nsec: (micros % 1_000_000 * 1000) as i64,
    };
    clock_settime(ClockId::Realtime, at)
        .map_err(|error| Status::internal(format!("the machine's clock was not set: {error}")))
}

/// Lambda names the request in the failures that are its own.
fn named(mut failure: Failure, id: &str) -> Failure {
    if failure.kind == "Runtime.ExitError"
        && let Ok(mut body) = serde_json::from_slice::<serde_json::Value>(&failure.body)
        && let Some(message) = body["errorMessage"].as_str()
    {
        body["errorMessage"] = format!("RequestId: {id} {message}").into();
        failure.body = body.to_string().into_bytes();
    }
    failure
}

async fn receive(mut said: Streaming<InvokeRequest>) -> Result<(InvokeStart, Bytes), Status> {
    let Some(InvokeRequest { is: Some(invoke_request::Is::Start(start)) }) = said.message().await?
    else {
        return Err(Status::invalid_argument("an invocation begins with its start"));
    };
    let mut payload = BytesMut::new();
    while let Some(more) = said.message().await? {
        let Some(invoke_request::Is::Payload(part)) = more.is else {
            return Err(Status::invalid_argument("an invocation starts once"));
        };
        payload.extend_from_slice(&part);
        if payload.len() > MOST_PAYLOAD {
            return Err(Status::invalid_argument("the payload is over 6 MB"));
        }
    }
    Ok((start, payload.freeze()))
}

fn memory_used() -> Option<u64> {
    let table = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kib = |name: &str| -> Option<u64> {
        let line = table.lines().find(|line| line.starts_with(name))?;
        line.split_whitespace().nth(1)?.parse().ok()
    };
    Some((kib("MemTotal:")? - kib("MemAvailable:")?) * 1024)
}
