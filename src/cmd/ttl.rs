use crate::{connection, db, frame, parse};

use bytes::Bytes;
use tracing::debug;

#[derive(Debug)]
pub struct Ttl {
    key: String,
}

impl Ttl {
    pub(crate) fn new(key: impl ToString) -> Ttl {
        Ttl {
            key: key.to_string(),
        }
    }

    pub(crate) fn parse_frames(parse: &mut parse::Parse) -> crate::Result<Ttl> {
        let key = parse.next_string()?;

        Ok(Ttl { key })
    }

    pub(crate) async fn apply(
        self,
        db: &db::Db,
        dst: &mut connection::Connection,
    ) -> crate::Result<()> {
        let seconds = match db.ttl(&self.key) {
            None => -2,
            Some(None) => -1,
            // Rounded like Redis, so a fresh `EX 10` reads as 10 rather than 9
            Some(Some(remaining)) => remaining.as_secs_f64().round() as i64,
        };

        let response = frame::Frame::Integer(seconds);

        debug!(?response);

        dst.write_frame(&response).await?;

        Ok(())
    }

    pub(crate) fn into_frame(self) -> frame::Frame {
        let mut frame = frame::Frame::array();
        frame.push_bulk(Bytes::from("ttl".as_bytes()));
        frame.push_bulk(Bytes::from(self.key.into_bytes()));
        frame
    }
}
