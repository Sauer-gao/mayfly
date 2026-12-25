//! mayfly: a Lambda endpoint on virtax. Every request runs in a machine of its own, forked from its function, and the
//! machine is gone after it.

mod functions;
mod pool;
mod registry;
mod replay;
mod server;
mod sigv4;
mod urls;

use std::error::Error;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Args, Parser, Subcommand};
use tokio::signal::unix::{SignalKind, signal};
use virtax::Client;

#[derive(Parser)]
#[command(version, about = "A Lambda endpoint on virtax, with a machine for every request")]
struct Mayfly {
    #[command(subcommand)]
    does: Does,
}

#[derive(Subcommand)]
enum Does {
    /// Serve the Lambda API. The cluster is the one VIRTAX_API and VIRTAX_API_KEY name.
    Serve(Serve),
    /// Serve the image of the guest service, for the workers to pull.
    Registry {
        /// The program to serve: mayfly-runtime, built for the workers' architecture.
        #[arg(long, default_value = "mayfly-runtime")]
        runtime: PathBuf,
        #[arg(long)]
        listen: SocketAddr,
    },
    #[command(flatten)]
    Replay(replay::Does),
}

#[derive(Args)]
struct Serve {
    #[arg(long, default_value = "127.0.0.1:9000")]
    listen: SocketAddr,
    /// The network a function's machines join. Without one they have no network device at all.
    #[arg(long)]
    network: Option<String>,
    /// The most requests that have a machine at once. One more is answered with TooManyRequestsException.
    #[arg(long, default_value_t = 32)]
    most: usize,
    /// The most machines that are started at once. The requests beyond these wait for their turn.
    #[arg(long, default_value_t = 4)]
    starting: usize,
    /// Also answer plain HTTP at /_/NAME/…, as Lambda's function URLs do. Nobody has to sign for these.
    #[arg(long)]
    urls: bool,
    /// Take only requests signed with this access key and its secret. Needed to listen beyond this host.
    #[arg(long, env = "MAYFLY_ACCESS_KEY_ID", requires = "secret_access_key")]
    access_key_id: Option<String>,
    #[arg(
        long,
        env = "MAYFLY_SECRET_ACCESS_KEY",
        hide_env_values = true,
        requires = "access_key_id"
    )]
    secret_access_key: Option<String>,
}

type Done = Result<(), Box<dyn Error>>;

#[tokio::main]
async fn main() -> ExitCode {
    let done = match Mayfly::parse().does {
        Does::Serve(asks) => serve(asks).await,
        Does::Registry { runtime, listen } => registry::serve(&runtime, listen).await,
        Does::Replay(does) => match does.done().await {
            Ok(true) => Ok(()),
            // It said why.
            Ok(false) => return ExitCode::FAILURE,
            Err(error) => Err(error),
        },
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("mayfly: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn serve(asks: Serve) -> Done {
    let keys = asks.access_key_id.zip(asks.secret_access_key);
    let keys = keys.map(|(access, secret)| sigv4::Keys { access, secret });
    if keys.is_none() && !asks.listen.ip().is_loopback() {
        return Err("to listen beyond this host, give --access-key-id and its secret".into());
    }
    let network = asks.network.map(|id| id.parse()).transpose();
    let network = network.map_err(|error| format!("--network: {error}"))?;
    let functions = functions::Functions::new(Client::from_env().await?);
    let swept = functions.sweep().await?;
    if swept > 0 {
        println!("mayfly: removed {swept} machines an earlier daemon left");
    }
    let pool = pool::Pool::new(functions, asks.most, asks.starting.max(1));
    pool.refresh().await?;
    tokio::spawn(pool.clone().follow());
    let settings = server::Settings { keys, network, urls: asks.urls };
    let daemon = Arc::new(server::Daemon { pool: pool.clone(), settings });
    let listener = tokio::net::TcpListener::bind(asks.listen).await?;
    println!("mayfly: {} functions, listening on http://{}", pool.all().len(), asks.listen);
    let mut term = signal(SignalKind::terminate())?;
    let ends = async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    };
    axum::serve(listener, server::router(daemon)).with_graceful_shutdown(ends).await?;
    pool.close(asks.most, asks.starting.max(1)).await;
    Ok(())
}
