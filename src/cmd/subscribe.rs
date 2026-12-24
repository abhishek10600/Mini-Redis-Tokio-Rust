use crate::cmd::{Command, Unknown};
use crate::{connection, db, frame, parse, shutdown};

use bytes::Bytes;
use tokio::select;
use tokio_stream::{StreamExt, StreamMap, wrappers::BroadcastStream};

#[derive(Debug)]
pub struct Subscribe {
    channels: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct Unsubscribe {
    channels: Vec<String>,
}

type Subscriptions = StreamMap<String, BroadcastStream<Bytes>>;

impl Subscribe {
    pub(crate) fn new(channels: &[String]) -> Subscribe {
        Subscribe {
            channels: channels.to_vec(),
        }
    }

    pub(crate) fn parse_frames(parse: &mut parse::Parse) -> crate::Result<Subscribe> {
        use parse::ParseError::EndOfStream;

        let mut channels = vec![parse.next_string()?];

        loop {
            match parse.next_string() {
                Ok(s) => channels.push(s),

                Err(EndOfStream) => break,

                Err(err) => return Err(err.into()),
            }
        }

        Ok(Subscribe { channels })
    }

    pub(crate) async fn apply(
        mut self,
        db: &db::Db,
        dst: &mut connection::Connection,
        shutdown: &mut shutdown::Shutdown,
    ) -> crate::Result<()> {
        let mut subscriptions: Subscriptions = StreamMap::new();

        loop {
            for channel_name in self.channels.drain(..) {
                subscribe_to_channel(channel_name, &mut subscriptions, db, dst).await?;
            }

            select! {
                Some((channel_name, msg)) = subscriptions.next() => {
                    use tokio_stream::wrappers::errors::BroadcastStreamRecvError;

                    let msg = match msg {
                        Ok(msg) => msg,
                        Err(BroadcastStreamRecvError::Lagged(_)) => continue,
                    };

                    dst.write_frame(&make_message_frame(channel_name, msg)).await?;
                }

                res = dst.read_frame() => {
                    let frame = match res? {
                        Some(frame) => frame,
                        None => return Ok(())
                    };

                    handle_command(frame, &mut self.channels, &mut subscriptions, dst).await?;
                }

                _ = shutdown.recv() => {
                    return Ok(())
                }
            };
        }
    }

    pub(crate) fn into_frame(self) -> frame::Frame {
        let mut frame = frame::Frame::array();

        frame.push_bulk(Bytes::from("subscribe".as_bytes()));

        for channel in self.channels {
            frame.push_bulk(Bytes::from(channel.into_bytes()));
        }

        frame
    }
}

async fn subscribe_to_channel(
    channel_name: String,
    subscription: &mut Subscriptions,
    db: &db::Db,
    dst: &mut connection::Connection,
) -> crate::Result<()> {
    let rx = db.subscribe(channel_name.clone());

    subscription.insert(channel_name.clone(), BroadcastStream::new(rx));

    let response = make_subscribe_frame(channel_name, subscription.len());

    dst.write_frame(&response).await?;

    Ok(())
}

async fn handle_command(
    frame: frame::Frame,
    subscribe_to: &mut Vec<String>,
    subscriptions: &mut Subscriptions,
    dst: &mut connection::Connection,
) -> crate::Result<()> {
    match Command::from_frame(frame)? {
        Command::Subscribe(subscribe) => {
            subscribe_to.extend(subscribe.channels.into_iter());
        }
        Command::Unsubscribe(mut unsubscribe) => {
            if unsubscribe.channels.is_empty() {
                unsubscribe.channels = subscriptions
                    .keys()
                    .map(|channel_name| channel_name.to_string())
                    .collect();
            }

            for channel_name in unsubscribe.channels {
                subscriptions.remove(&channel_name);

                let response = make_unsubscribe_frame(channel_name, subscriptions.len());

                dst.write_frame(&response).await?;
            }
        }

        command => {
            let cmd = Unknown::new(command.get_name());

            cmd.apply(dst).await?;
        }
    }

    Ok(())
}

fn make_subscribe_frame(channel_name: String, num_subs: usize) -> frame::Frame {
    let mut response = frame::Frame::array();

    response.push_bulk(Bytes::from_static(b"subscribe"));
    response.push_bulk(Bytes::from(channel_name));
    response.push_int(num_subs as i64);

    response
}

fn make_unsubscribe_frame(channel_name: String, num_subs: usize) -> frame::Frame {
    let mut response = frame::Frame::array();

    response.push_bulk(Bytes::from_static(b"unsubscribe"));
    response.push_bulk(Bytes::from(channel_name));
    response.push_int(num_subs as i64);

    response
}

fn make_message_frame(channel_name: String, msg: Bytes) -> frame::Frame {
    let mut response = frame::Frame::array();

    response.push_bulk(Bytes::from_static(b"message"));
    response.push_bulk(Bytes::from(channel_name));
    response.push_bulk(msg);

    response
}

impl Unsubscribe {
    pub(crate) fn new(channels: &[String]) -> Unsubscribe {
        Unsubscribe {
            channels: channels.to_vec(),
        }
    }

    pub(crate) fn parse_frames(parse: &mut parse::Parse) -> Result<Unsubscribe, parse::ParseError> {
        use parse::ParseError::EndOfStream;

        let mut channels = vec![];

        loop {
            match parse.next_string() {
                Ok(s) => channels.push(s),
                Err(EndOfStream) => break,
                Err(err) => return Err(err),
            }
        }

        Ok(Unsubscribe { channels })
    }

    pub(crate) fn into_frame(self) -> frame::Frame {
        let mut frame = frame::Frame::array();

        frame.push_bulk(Bytes::from("unsubscribe".as_bytes()));

        for channel in self.channels {
            frame.push_bulk(Bytes::from(channel.into_bytes()))
        }

        frame
    }
}
