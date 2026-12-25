//! `mayfly-runtime` has two parts, and a function's machine runs both.
//!
//! - `mayfly-runtime SOCKET` is the guest service. Virtax's init starts it and names the socket. It serves the Lambda
//!   Runtime API on 127.0.0.1:9001 to the function, and `mayfly.v1.Function` on the socket to mayflyd.
//! - `mayfly-runtime run -- PROGRAM ARGS…` is the machine's command. It waits for the service, starts the function's
//!   own program, and hands what it writes, and how it ends, to the service.
//!
//! The function talks only to 127.0.0.1. That connection is state of the machine's own kernel, so it is part of a
//! point and is still open in every machine forked from it. A function waiting for its next event when the point was
//! taken is waiting in each fork too, and nothing has to tell it that it was copied.

mod api;
mod code;
mod inside;
mod run;
mod service;

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let done = match args.first().and_then(|first| first.to_str()) {
        Some("run") => return run::run(&args[1..]),
        Some("--version") => {
            println!("mayfly-runtime {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        _ => match args.last() {
            Some(socket) => service::serve(socket.as_ref()),
            None => {
                Err("usage: mayfly-runtime SOCKET | mayfly-runtime run -- PROGRAM ARGS…".into())
            }
        },
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("mayfly-runtime: {error}");
            ExitCode::FAILURE
        }
    }
}
