use crate::{connection, db, frame, parse};

use bytes::Bytes;
use tracing::debug;

#[derive(Debug)]
pub struct Del {
    keys: Vec<String>,
}

impl Del {
    pub(crate) fn new(keys: &[String]) -> Del {
        Del {
            keys: keys.to_vec(),
        }
    }

    pub(crate) fn parse_frames(parse: &mut parse::Parse) -> crate::Result<Del> {
        use parse::ParseError::EndOfStream;

        let mut keys = vec![parse.next_string()?];

        loop {
            match parse.next_string() {
                Ok(s) => keys.push(s),

                Err(EndOfStream) => break,

                Err(err) => return Err(err.into()),
            }
        }

        Ok(Del { keys })
    }

    pub(crate) async fn apply(
        self,
        db: &db::Db,
        dst: &mut connection::Connection,
    ) -> crate::Result<()> {
        let num_deleted = db.del(&self.keys);

        let response = frame::Frame::Integer(num_deleted as i64);

        debug!(?response);

        dst.write_frame(&response).await?;

        Ok(())
    }

    pub(crate) fn into_frame(self) -> frame::Frame {
        let mut frame = frame::Frame::array();

        frame.push_bulk(Bytes::from("del".as_bytes()));

        for key in self.keys {
            frame.push_bulk(Bytes::from(key.into_bytes()));
        }

        frame
    }
}
