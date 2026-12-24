mod del;
pub use del::Del;

mod get;
pub use get::Get;

mod publish;
pub use publish::Publish;

mod set;
pub use set::Set;

mod subscribe;
pub use subscribe::{Subscribe, Unsubscribe};

mod ttl;
pub use ttl::Ttl;

mod unknown;
pub use unknown::Unknown;

use crate::{connection, db, frame, parse, shutdown};

#[derive(Debug)]
pub enum Command {
    Del(Del),
    Get(Get),
    Publish(Publish),
    Set(Set),
    Subscribe(Subscribe),
    Ttl(Ttl),
    Unsubscribe(Unsubscribe),
    Unknown(Unknown),
}

impl Command {
    pub fn from_frame(frame: frame::Frame) -> crate::Result<Command> {
        let mut parse = parse::Parse::new(frame)?;

        let command_name = parse.next_string()?.to_lowercase();

        let command = match &command_name[..] {
            "del" => Command::Del(Del::parse_frames(&mut parse)?),
            "get" => Command::Get(Get::parse_frames(&mut parse)?),
            "publish" => Command::Publish(Publish::parse_frames(&mut parse)?),
            "set" => Command::Set(Set::parse_frames(&mut parse)?),
            "subscribe" => Command::Subscribe(Subscribe::parse_frames(&mut parse)?),
            "ttl" => Command::Ttl(Ttl::parse_frames(&mut parse)?),
            "unsubscribe" => Command::Unsubscribe(Unsubscribe::parse_frames(&mut parse)?),
            _ => {
                return Ok(Command::Unknown(Unknown::new(command_name)));
            }
        };

        parse.finish()?;

        Ok(command)
    }

    pub(crate) async fn apply(
        self,
        db: &db::Db,
        dst: &mut connection::Connection,
        shutdown: &mut shutdown::Shutdown,
    ) -> crate::Result<()> {
        use Command::*;

        match self {
            Del(cmd) => cmd.apply(db, dst).await,
            Get(cmd) => cmd.apply(db, dst).await,
            Publish(cmd) => cmd.apply(db, dst).await,
            Set(cmd) => cmd.apply(db, dst).await,
            Subscribe(cmd) => cmd.apply(db, dst, shutdown).await,
            Ttl(cmd) => cmd.apply(db, dst).await,
            Unknown(cmd) => cmd.apply(dst).await,
            Unsubscribe(_cmd) => Err("`Unsubscribe` is unsupported in this context".into()),
        }
    }

    pub(crate) fn get_name(&self) -> &str {
        match self {
            Command::Del(_) => "del",
            Command::Get(_) => "get",
            Command::Publish(_) => "pub",
            Command::Set(_) => "set",
            Command::Subscribe(_) => "subscribe",
            Command::Ttl(_) => "ttl",
            Command::Unsubscribe(_) => "unsubscribe",
            Command::Unknown(cmd) => cmd.get_name(),
        }
    }
}
