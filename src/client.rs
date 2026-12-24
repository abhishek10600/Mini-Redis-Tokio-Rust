use crate::cmd::{Del, Get, Publish, Set, Subscribe, Ttl, Unsubscribe};
use crate::{connection, frame};

use async_stream::try_stream;
use bytes::Bytes;
use std::io::{Error, ErrorKind};
use std::time::Duration;
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio_stream::Stream;
use tracing::{debug, instrument};

pub struct Client {
    connection: connection::Connection,
}

pub struct Subscriber {
    client: Client,
    subscribed_channels: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct Message {
    pub channel: String,
    pub content: Bytes,
}

pub async fn connect<T: ToSocketAddrs>(addr: T) -> crate::Result<Client> {
    let socket = TcpStream::connect(addr).await?;

    let connection = connection::Connection::new(socket);

    Ok(Client { connection })
}

impl Client {
    #[instrument(skip(self))]
    pub async fn get(&mut self, key: &str) -> crate::Result<Option<Bytes>> {
        let frame = Get::new(key).into_frame();

        debug!(request = ?frame);

        self.connection.write_frame(&frame).await?;

        match self.read_response().await? {
            frame::Frame::Simple(value) => Ok(Some(value.into())),
            frame::Frame::Bulk(value) => Ok(Some(value)),
            frame::Frame::Null => Ok(None),

            frame => Err(frame.to_error()),
        }
    }

    #[instrument(skip(self))]
    pub async fn set(&mut self, key: &str, value: Bytes) -> crate::Result<()> {
        self.set_cmd(Set::new(key, value, None)).await
    }

    #[instrument(skip(self))]
    pub async fn set_expires(
        &mut self,
        key: &str,
        value: Bytes,
        expiration: Duration,
    ) -> crate::Result<()> {
        self.set_cmd(Set::new(key, value, Some(expiration))).await
    }

    pub async fn set_cmd(&mut self, cmd: Set) -> crate::Result<()> {
        let frame = cmd.into_frame();

        debug!(request = ?frame);

        self.connection.write_frame(&frame).await?;

        match self.read_response().await? {
            frame::Frame::Simple(response) if response == "OK" => Ok(()),
            frame => Err(frame.to_error()),
        }
    }

    #[instrument(skip(self))]
    pub async fn del(&mut self, keys: &[String]) -> crate::Result<u64> {
        let frame = Del::new(keys).into_frame();

        debug!(request = ?frame);

        self.connection.write_frame(&frame).await?;

        match self.read_response().await? {
            frame::Frame::Integer(num_deleted) => Ok(u64::try_from(num_deleted)?),
            frame => Err(frame.to_error()),
        }
    }

    // Seconds left, -1 if the key never expires, -2 if there is no such key
    #[instrument(skip(self))]
    pub async fn ttl(&mut self, key: &str) -> crate::Result<i64> {
        let frame = Ttl::new(key).into_frame();

        debug!(request = ?frame);

        self.connection.write_frame(&frame).await?;

        match self.read_response().await? {
            frame::Frame::Integer(seconds) => Ok(seconds),
            frame => Err(frame.to_error()),
        }
    }

    #[instrument(skip(self))]
    pub async fn publish(&mut self, channel: &str, message: Bytes) -> crate::Result<u64> {
        let frame = Publish::new(channel, message).into_frame();

        debug!(request = ?frame);

        self.connection.write_frame(&frame).await?;

        match self.read_response().await? {
            frame::Frame::Integer(response) => Ok(u64::try_from(response)?),
            frame => Err(frame.to_error()),
        }
    }

    pub async fn subscribe_cmd(&mut self, channels: &[String]) -> crate::Result<()> {
        let frame = Subscribe::new(&channels).into_frame();

        debug!(request = ?frame);

        self.connection.write_frame(&frame).await?;

        for channel in channels {
            let response = self.read_response().await?;

            match response {
                frame::Frame::Array(ref frame) => match frame.as_slice() {
                    [subscribe, schannel, ..]
                        if *subscribe == "subscribe" && *schannel == channel => {}
                    _ => return Err(response.to_error()),
                },
                frame => return Err(frame.to_error()),
            };
        }

        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn subscribe(mut self, channels: Vec<String>) -> crate::Result<Subscriber> {
        self.subscribe_cmd(&channels).await?;

        Ok(Subscriber {
            client: self,
            subscribed_channels: channels,
        })
    }

    async fn read_response(&mut self) -> crate::Result<frame::Frame> {
        let response = self.connection.read_frame().await?;

        debug!(?response);

        match response {
            Some(frame::Frame::Error(msg)) => Err(msg.into()),
            Some(frame) => Ok(frame),
            None => {
                let err = Error::new(ErrorKind::ConnectionReset, "connection reset by server");

                Err(err.into())
            }
        }
    }
}

impl Subscriber {
    pub fn get_subscribed(&self) -> &[String] {
        &self.subscribed_channels
    }

    pub async fn next_message(&mut self) -> crate::Result<Option<Message>> {
        match self.client.connection.read_frame().await? {
            Some(mframe) => {
                debug!(?mframe);

                match mframe {
                    frame::Frame::Array(ref frame) => match frame.as_slice() {
                        [message, channel, content] if *message == "message" => Ok(Some(Message {
                            channel: channel.to_string(),
                            content: Bytes::from(content.to_string()),
                        })),

                        _ => Err(mframe.to_error()),
                    },

                    frame => Err(frame.to_error()),
                }
            }

            None => Ok(None),
        }
    }

    pub fn into_stream(mut self) -> impl Stream<Item = crate::Result<Message>> {
        try_stream! {
            while let Some(message) = self.next_message().await? {
                yield message;
            }
        }
    }

    #[instrument(skip(self))]
    pub async fn subscribe(&mut self, channels: &[String]) -> crate::Result<()> {
        self.client.subscribe_cmd(channels).await?;

        self.subscribed_channels
            .extend(channels.iter().map(Clone::clone));

        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn unsubscribe(&mut self, channels: &[String]) -> crate::Result<()> {
        let frame = Unsubscribe::new(&channels).into_frame();

        debug!(request = ?frame);

        self.client.connection.write_frame(&frame).await?;

        let num = if channels.is_empty() {
            self.subscribed_channels.len()
        } else {
            channels.len()
        };

        for _ in 0..num {
            let response = self.client.read_response().await?;

            match response {
                frame::Frame::Array(ref frame) => match frame.as_slice() {
                    [unsubscribe, channel, ..] if *unsubscribe == "unsubscribe" => {
                        let len = self.subscribed_channels.len();

                        if len == 0 {
                            return Err(response.to_error());
                        }

                        self.subscribed_channels.retain(|c| *channel != &c[..]);

                        if self.subscribed_channels.len() != len - 1 {
                            return Err(response.to_error());
                        }
                    }

                    _ => return Err(response.to_error()),
                },

                frame => return Err(frame.to_error()),
            };
        }

        Ok(())
    }
}
