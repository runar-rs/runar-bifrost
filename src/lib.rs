use anyhow::Result;
use bytes::{Buf, BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg(feature = "tokio")]
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
};

/// Asynchronous TCP transport layer for [`TraceableBifrostMessage`]
#[cfg(feature = "tokio")]
pub struct TCPTransport {
    tcp_reader: OwnedReadHalf,
    tcp_writer: OwnedWriteHalf,
}

#[cfg(feature = "tokio")]
impl TCPTransport {
    pub fn new(tcp_stream: TcpStream) -> Self {
        let (tcp_reader, tcp_writer) = tcp_stream.into_split();
        Self {
            tcp_reader,
            tcp_writer,
        }
    }
}

#[cfg(feature = "tokio")]
impl AsyncBifrostTransport for TCPTransport {
    async fn send_msg(&mut self, msg: TraceableBifrostMessage) -> Result<()> {
        // Serialize msg to bytes
        let mut bytes_buf = BytesMut::new();
        postcard::to_slice(&msg, &mut bytes_buf)?;
        // Serialize length of bytes
        let mut len = BytesMut::with_capacity(4);
        len.put_u32(u32::try_from(bytes_buf.len())?);
        // Write serialized data
        self.tcp_writer.write_all(&len).await?;
        self.tcp_writer.write_all(&bytes_buf).await?;

        Ok(())
    }

    async fn receive_msg(&mut self) -> Result<TraceableBifrostMessage> {
        // Prepare the buffer for the length of the message
        let mut len_buf = BytesMut::with_capacity(4);
        // Read the length of the message
        self.tcp_reader.read_exact(&mut len_buf).await?;
        // Decode len
        let len = len_buf.get_u32();

        let mut bytes_buf = BytesMut::with_capacity(usize::try_from(len)?);
        self.tcp_reader.read_exact(&mut bytes_buf).await?;

        let msg = postcard::from_bytes::<TraceableBifrostMessage>(&bytes_buf)?;

        Ok(msg)
    }
}

/// Asynchronous transport layer for sending and receiving [`TraceableBifrostMessage`].
///
/// Implementors of this trait provide non-blocking message transmission and reception,
/// returning futures that can be awaited. This is useful for async runtimes and
/// high-concurrency scenarios.
///
/// # Implementing
///
/// Implementations should ensure that:
/// - Messages are reliably transmitted without loss
/// - The future returned by [`send_msg`](Self::send_msg) completes when the message is sent
/// - The future returned by [`receive_msg`](Self::receive_msg) completes when a message arrives
/// - Both methods are safe to call concurrently
pub trait AsyncBifrostTransport {
    /// Sends a message asynchronously.
    ///
    /// # Arguments
    ///
    /// * `msg` - The message to send, which includes a UUID and optional parent UUID for tracing
    ///
    /// # Returns
    ///
    /// A future that completes when the message has been sent. Note that completion does not
    /// guarantee delivery by the receiver.
    fn send_msg(
        &mut self,
        msg: TraceableBifrostMessage,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;

    /// Receives a message asynchronously.
    ///
    /// # Returns
    ///
    /// A future that yields `Some(msg)` when a message is received, or `None` if the
    /// transport is closed or has disconnected.
    fn receive_msg(
        &mut self,
    ) -> impl std::future::Future<Output = anyhow::Result<TraceableBifrostMessage>> + Send;
}

/// Synchronous, blocking transport layer for sending and receiving [`TraceableBifrostMessage`].
///
/// Implementors of this trait provide blocking message transmission and reception.
/// This is useful for simpler, single-threaded scenarios or when async code is not available.
///
/// # Implementing
///
/// Implementations should ensure that:
/// - Messages are reliably transmitted without loss
/// - [`send_msg`](Self::send_msg) blocks until the message is sent
/// - [`receive_msg`](Self::receive_msg) blocks until a message arrives or the transport closes
/// - The implementor is not required to be thread-safe unless documented otherwise
pub trait BifrostTransport {
    /// Sends a message synchronously.
    ///
    /// # Arguments
    ///
    /// * `msg` - The message to send, which includes a UUID and optional parent UUID for tracing
    ///
    /// This call blocks until the message is sent. Note that this does not guarantee
    /// delivery by the receiver.
    fn send_msg(&mut self, msg: TraceableBifrostMessage);

    /// Receives a message synchronously.
    ///
    /// # Returns
    ///
    /// `Some(msg)` when a message is received, or `None` if the transport is closed
    /// or has disconnected. This call blocks until a message arrives or the transport closes.
    fn receive_msg(&mut self) -> Option<TraceableBifrostMessage>;
}

/// A [`BifrostMessage`] wrapped with tracing information for message correlation.
///
/// This struct adds a unique identifier (`UUID`) and an optional parent `UUID` to each message,
/// enabling request-response correlation and message chain tracing across distributed systems.
///
/// # Tracing
///
/// Each [`TraceableBifrostMessage`] has:
/// - A unique `uuid` generated at creation time
/// - An optional `responding_to` field that links this message to a previous message
///
/// This allows tracking message conversations and debugging request flows.
///
/// # Example
///
/// ```ignore
/// let request = TraceableBifrostMessage::new(msg);
/// let response = TraceableBifrostMessage::new(reply).responding_to(&request);
/// // response.uuid links back to request.uuid through responding_to
/// ```
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TraceableBifrostMessage {
    uuid: Uuid,
    responding_to: Option<Uuid>,
    pub msg: BifrostMessage,
}

impl TraceableBifrostMessage {
    /// Creates a new [`TraceableBifrostMessage`] with a unique UUID and no parent.
    ///
    /// # Arguments
    ///
    /// * `msg` - The payload message to wrap
    ///
    /// # Returns
    ///
    /// A new `TraceableBifrostMessage` with a randomly generated UUID and `responding_to` set to `None`.
    /// Use [`responding_to`](Self::responding_to) to link this message to a parent.
    #[must_use]
    pub fn new(msg: BifrostMessage) -> Self {
        Self {
            uuid: Uuid::new_v4(),
            responding_to: None,
            msg,
        }
    }

    /// Sets the parent UUID to create a message chain.
    ///
    /// # Arguments
    ///
    /// * `msg` - The message being responded to
    ///
    /// # Returns
    ///
    /// Self with `responding_to` set to the UUID of the provided message.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let request = TraceableBifrostMessage::new(msg);
    /// let response = TraceableBifrostMessage::new(reply).responding_to(&request);
    /// ```
    #[must_use]
    pub fn responding_to(mut self, msg: &TraceableBifrostMessage) -> Self {
        self.responding_to = Some(msg.uuid);
        self
    }
}

/// The core message type for Bifrost communication.
///
/// This enum represents the different types of messages that can be sent over
/// a Bifrost transport. Each variant should correspond to a specific message kind
/// or request/response pair in your protocol.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum BifrostMessage {
    // TODO: Add message variants here
}
