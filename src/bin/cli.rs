use bytes::Bytes;
use std::time::Duration;
use structopt::StructOpt;
use tokio_mini_redis_project::{DEFEAULT_PORT, client};
use tracing_subscriber::fmt::init;

#[derive(Debug)]
enum Command {
    Get {
        key: String,
    },

    Set {
        key: String,

        #[structopt(parse(from_str = bytes_from_str))]
        value: Bytes,

        #[structopt(parse(try_from_str = duration_from_ms_str))]
        expires: Option<Duration>,
    },
}

#[derive(StructOpt, Debug)]
#[structopt(name = "mini-redis-project-cli", version = env!("CARGO_PKG_VERSION"), author = env!("CARGI_PKG_AUTHORS"), about = "Issue Mini Redis Commands")]
struct Cli {
    #[structopt(subcommand)]
    command: Command,

    #[structopt(name = "hostname", long = "--host", default_value = "127.0.0.1")]
    host: String,

    #[structopt(name = "port", long = "--port", default_value = DEFEAULT_PORT)]
    port: String,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> tokio_mini_redis_project::Result<()> {
    tracing_subscriber::fmt::try_init()?;

    let cli = Cli::from_args();

    let addr = format!("{}:{}", cli.host, cli.port);

    let mut client = client::connect(&addr).await?;

    match cli.command {
        Command::Get { key } => {
            if let Some(value) = client.get(&key).await? {
                if let Ok(string) = str::from_utf8(&value) {
                    println!("\"{}\"", string);
                } else {
                    println!("{:?}", value);
                }
            } else {
                println!("{nil}");
            }
        }

        Command::Set {
            key,
            value,
            expires: None,
        } => {
            client.set(&key, value).await?;
            println!();
        }

        Command::Set {
            key,
            value,
            expires: Some(expires),
        } => {
            client.set_expires(&key, value, expires).await?;
            println!("Ok");
        }
    }

    Ok(())
}
