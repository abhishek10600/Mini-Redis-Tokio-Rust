use structopt::StructOpt;
use tokio::net::TcpListener;
use tokio::signal;
use tokio_mini_redis_project::{DEFEAULT_PORT, server};

#[derive(Debug, StructOpt)]
#[structopt(name = "mini-redis-project-server", version = env!("CARGO_PKG_VERSION"), author = env!("CARGO_PKG_AUTHORS"))]
struct Cli {
    port: Option<String>,
}

#[tokio::main]
pub async fn main() -> tokio_mini_redis_project::Result<()> {
    tracing_subscriber::fmt::try_init()?;

    let cli = Cli::from_args();

    let port = cli.port.as_deref().unwrap_or(DEFEAULT_PORT);

    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await?;

    server::run(listener, signal::ctrl_c()).await
}
