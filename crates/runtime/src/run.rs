//! The machine's command: the parent of the function's own program.
//!
//! It is one `poll` loop over the function's output, the service's socket and the function's process, with no runtime
//! under it. The service asks it for everything written so far before it answers for the function. What the function
//! wrote is in the pipes by then, so the loop answers once it has seen both empty, and no line is lost or late.

use std::collections::HashSet;
use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsFd, OwnedFd};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixStream};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Child, Command, ExitCode, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, poll};
use rustix::process::{Pid, PidfdFlags, Signal, kill_process_group, pidfd_open};

/// The abstract socket on which the service hears from here. It is no file, so no image can lack its directory and
/// no user can lack the right to it.
pub const HEARS: &[u8] = b"mayfly-run";

/// What a frame from here to the service carries. A frame is this byte, a length in four bytes, and the bytes.
pub const WROTE: u8 = 1;
pub const DRAINED: u8 = 2;
pub const ENDED: u8 = 3;
pub const REHEARSED: u8 = 4;
pub const STARTED: u8 = 5;

/// What the service says before the function's program runs: start it once to no purpose, or in earnest.
pub const REHEARSE: u8 = b'r';
pub const START: u8 = b'!';

/// The service starts beside this program, not before it.
const PATIENCE: Duration = Duration::from_secs(20);

/// The longest a rehearsal takes. One cut short still has read what it read.
const REHEARSAL: Duration = Duration::from_secs(15);

pub fn run(args: &[OsString]) -> ExitCode {
    let args = match args.first() {
        Some(first) if first == "--" => &args[1..],
        _ => args,
    };
    let Some((program, args)) = args.split_first() else {
        eprintln!("usage: mayfly-runtime run -- PROGRAM ARGS…");
        return ExitCode::from(2);
    };
    match watch(program, args) {
        Ok(status) => ExitCode::from(status.code().map_or(1, |code| code as u8)),
        Err(error) => {
            eprintln!("mayfly-runtime: {error}");
            ExitCode::FAILURE
        }
    }
}

fn reach() -> io::Result<UnixStream> {
    let address = SocketAddr::from_abstract_name(HEARS)?;
    let until = Instant::now() + PATIENCE;
    loop {
        match UnixStream::connect_addr(&address) {
            Err(_) if Instant::now() < until => std::thread::sleep(Duration::from_millis(5)),
            reached => return reached,
        }
    }
}

fn say(service: &mut UnixStream, kind: u8, bytes: &[u8]) -> io::Result<()> {
    let mut frame = Vec::with_capacity(5 + bytes.len());
    frame.push(kind);
    frame.extend((bytes.len() as u32).to_be_bytes());
    frame.extend(bytes);
    service.write_all(&frame)
}

/// Starts the program and ends it as soon as it asks for work, or cannot start, or takes too long. What that leaves behind
/// is what the kernel read for it, which it does not have to read again. The process is gone and so is what it left among
/// the temporary files.
fn rehearse(program: &OsString, args: &[OsString]) -> io::Result<()> {
    let temporary = std::env::temp_dir();
    let there = |dir| -> io::Result<HashSet<_>> {
        std::fs::read_dir(dir)?.map(|entry| Ok(entry?.path())).collect()
    };
    let before = there(&temporary)?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let mut command = Command::new(program);
    command.args(args).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    command.env("AWS_LAMBDA_RUNTIME_API", listener.local_addr()?.to_string());
    let mut child = command.process_group(0).spawn()?;
    let until = Instant::now() + REHEARSAL;
    while Instant::now() < until && child.try_wait()?.is_none() {
        match listener.accept() {
            Ok((caller, _)) => {
                if asks_for_work(caller).unwrap_or(true) {
                    break;
                }
            }
            Err(_) => std::thread::sleep(Duration::from_millis(2)),
        }
    }
    let _ = kill_process_group(Pid::from_child(&child), Signal::KILL);
    child.wait()?;
    for new in there(&temporary)?.difference(&before) {
        let _ = std::fs::remove_dir_all(new).or_else(|_| std::fs::remove_file(new));
    }
    Ok(())
}

/// Whether a request to the Runtime API is one that waits, or says that the start failed. Any other is answered.
fn asks_for_work(mut caller: TcpStream) -> io::Result<bool> {
    caller.set_nonblocking(false)?;
    caller.set_read_timeout(Some(Duration::from_secs(1)))?;
    let mut request = [0; 1024];
    let read = caller.read(&mut request)?;
    let line = request[..read].split(|byte| *byte == b'\r').next().unwrap_or_default();
    let line = String::from_utf8_lossy(line);
    if ["/invocation/next", "/restore/next", "/error"].iter().any(|path| line.contains(path)) {
        return Ok(true);
    }
    caller
        .write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")?;
    Ok(false)
}

fn start(program: &OsString, args: &[OsString]) -> io::Result<Child> {
    let mut command = Command::new(program);
    command.args(args).stdout(Stdio::piped()).stderr(Stdio::piped());
    command.env("AWS_LAMBDA_RUNTIME_API", crate::service::API);
    command.spawn()
}

fn watch(program: &OsString, args: &[OsString]) -> io::Result<ExitStatus> {
    let mut service = reach()?;
    // The service says when: the function's code may still be on its way.
    let mut says = [0; 1];
    loop {
        service.read_exact(&mut says)?;
        if says != [REHEARSE] {
            break;
        }
        // A program that cannot be rehearsed says why when it is started.
        if let Err(error) = rehearse(program, args) {
            eprintln!("mayfly-runtime: the rehearsal: {error}");
        }
        say(&mut service, REHEARSED, &[])?;
    }
    let mut child = match start(program, args) {
        Ok(child) => child,
        Err(error) => {
            let why = format!("{} cannot be started: {error}", program.to_string_lossy());
            say(&mut service, ENDED, why.as_bytes())?;
            return Err(io::Error::other(why));
        }
    };
    say(&mut service, STARTED, &child.id().to_be_bytes())?;
    let process = Pid::from_child(&child);
    let ended = pidfd_open(process, PidfdFlags::empty())?;
    let mut out = child.stdout.take();
    let mut err = child.stderr.take();
    let mut asked = false;
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let ready = {
            let mut fds =
                vec![PollFd::new(&service, PollFlags::IN), PollFd::new(&ended, PollFlags::IN)];
            let which = [out.as_ref().map(AsFd::as_fd), err.as_ref().map(AsFd::as_fd)];
            fds.extend(
                which.iter().flatten().map(|fd| PollFd::from_borrowed_fd(*fd, PollFlags::IN)),
            );
            // Someone waits: look and do not sleep.
            let now = rustix::event::Timespec { tv_sec: 0, tv_nsec: 0 };
            poll(&mut fds, asked.then_some(&now))?;
            fds.iter().map(|fd| !fd.revents().is_empty()).collect::<Vec<_>>()
        };
        let (mut at, mut read) = (2, false);
        if out.is_some() {
            read |= ready[at] && pass(&mut out, &mut io::stdout(), &mut service, &mut buffer)?;
            at += 1;
        }
        if err.is_some() {
            read |= ready[at] && pass(&mut err, &mut io::stderr(), &mut service, &mut buffer)?;
        }
        if read {
            continue;
        }
        if ready[1] {
            let status = child.wait()?;
            say(&mut service, ENDED, describe(status).as_bytes())?;
            // Virtax stops a machine when its command ends. Whoever waits for the function has still to be told how
            // it ended, so this stays until the machine is stopped.
            let _ = io::copy(&mut service, &mut io::sink());
            return Ok(status);
        }
        if asked {
            say(&mut service, DRAINED, &[])?;
            asked = false;
        }
        if ready[0] {
            let mut one = [0; 1];
            if service.read(&mut one)? == 0 {
                return Err(io::Error::other("the mayfly service is gone"));
            }
            asked = true;
        }
    }
}

/// Hands on what one of the function's pipes holds. True when it held something. A pipe at its end is closed.
fn pass<R: Read + Into<OwnedFd>>(
    pipe: &mut Option<R>,
    here: &mut dyn Write,
    service: &mut UnixStream,
    buffer: &mut [u8],
) -> io::Result<bool> {
    let Some(open) = pipe else { return Ok(false) };
    let read = open.read(buffer)?;
    if read == 0 {
        *pipe = None;
        return Ok(false);
    }
    // The machine's own log, which `vx machine logs` shows. A full one is no reason to stop the function.
    let _ = here.write_all(&buffer[..read]).and_then(|()| here.flush());
    say(service, WROTE, &buffer[..read])?;
    Ok(true)
}

fn describe(status: ExitStatus) -> String {
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("exit status {code}"),
        (None, Some(signal)) => format!("signal {signal}"),
        (None, None) => "ended".to_owned(),
    }
}
