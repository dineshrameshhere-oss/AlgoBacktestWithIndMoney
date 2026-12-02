use std::net::SocketAddr;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "bhav", version, about = "Rust-native streaming backtester")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the local API and credential-entry page.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match Args::parse().command {
        Command::Serve { listen } => {
            if !listen.ip().is_loopback() {
                return Err("Bhav refuses to bind outside loopback; use a local address such as 127.0.0.1:8080".into());
            }
            let listener = tokio::net::TcpListener::bind(listen).await?;
            println!("Bhav is listening at http://{}", listener.local_addr()?);
            axum::serve(
                listener,
                bhav_app::router(bhav_app::AppState::from_env().await),
            )
            .await?;
        }
    }
    Ok(())
}
