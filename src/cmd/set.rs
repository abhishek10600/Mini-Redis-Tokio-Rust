use crate::{connection, db, frame, parse};

use bytes::Bytes;
use std::time::Duration;
use tracing::debug;

#[derive(Debug)]
pub struct Set {
    key: String,
    value: Bytes,
    expire: Option<Duration>,
}

impl Set {
    pub fn new(key: impl ToString, value: Bytes, expire: Option<Duration>) -> Set {
        Set {
            key: key.to_string(),
            value,
            expire,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn value(&self) -> &Bytes {
        &self.value
    }

    pub fn expire(&self) -> Option<Duration> {
        self.expire
    }

    pub(crate) fn parse_frames(parse: &mut parse::Parse) -> crate::Result<Set> {
        use parse::ParseError::EndOfStream;

        let key = parse.next_string()?;

        let value = parse.next_bytes()?;

        let mut expire = None;

        match parse.next_string() {
            Ok(s) if s == "EX" => {
                let secs = parse.next_int()?;
                expire = Some(Duration::from_secs(secs));
            }
            Ok(s) if s == "PX" => {
                let ms = parse.next_int()?;
                expire = Some(Duration::from_millis(ms));
            }
            Ok(_) => return Err("currently `SET` only supports the expiration option".into()),
            Err(EndOfStream) => {}
            Err(err) => return Err(err.into()),
        }

        Ok(Set { key, value, expire })
    }

    pub(crate) async fn apply(
        self,
        db: &db::Db,
        dst: &mut connection::Connection,
    ) -> crate::Result<()> {
        db.set(self.key, self.value, self.expire);

        let response = frame::Frame::Simple("OK".to_string());

        debug!(?response);

        dst.write_frame(&response).await?;

        Ok(())
    }

    pub(crate) fn into_frame(self) -> frame::Frame {
        let mut frame = frame::Frame::array();
        frame.push_bulk(Bytes::from("set".as_bytes()));
        frame.push_bulk(Bytes::from(self.key.into_bytes()));
        frame.push_bulk(self.value);

        if let Some(expire) = self.expire {
            frame.push_bulk(Bytes::from("PX".as_bytes()));
            frame.push_bulk(Bytes::from(expire.as_millis().to_string()));
        }

        frame
    }
}
