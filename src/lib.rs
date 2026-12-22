pub mod buffer;

pub mod client;

pub mod cmd;

mod connection;

mod db;

mod server;

mod parse;

mod shutdown;

pub const DEFEAULT_PORT: &str = "6379";

pub type Error = Box<dyn std::error::Error + Send + Sync>;

pub type Result = std::result::Result<T, Error>;
