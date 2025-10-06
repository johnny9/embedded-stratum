//! Core Stratum V2 client implementation.

use crate::error::{FrameError, ProtocolError};
use crate::framing::{FrameHeader, FrameReader, HEADER_LEN};
use crate::messages::{IncomingMessage, OutboundMessage};
use crate::transport::{self, StratumLinkRx, StratumLinkTx};

/// Size (in bytes) of the temporary chunk used to accumulate incoming data.
const DEFAULT_CHUNK: usize = 128;

/// Async Stratum client parameterized over transport halves implementing `embedded-io-async`.
pub struct Client<'buf, RX, TX> {
    reader: RX,
    writer: TX,
    frames: FrameReader<'buf>,
}

impl<'buf, RX, TX> Client<'buf, RX, TX>
where
    RX: StratumLinkRx,
    TX: StratumLinkTx,
{
    /// Creates a new client, using the supplied buffer to accumulate incoming frames.
    ///
    /// The receive buffer is reused across calls to [`next_message`], so it must
    /// remain valid for the lifetime of the client.
    pub fn new(reader: RX, writer: TX, rx_buffer: &'buf mut [u8], max_payload: usize) -> Self {
        Self {
            reader,
            writer,
            frames: FrameReader::new(rx_buffer, max_payload),
        }
    }

    /// Splits the client back into the owned transport halves, returning the buffer state.
    pub fn into_parts(self) -> (RX, TX, &'buf mut [u8], usize) {
        let Client {
            reader,
            writer,
            frames,
        } = self;
        let (buffer, pending) = frames.into_inner();
        (reader, writer, buffer, pending)
    }

    /// Sends a message using a caller-provided scratch buffer for payload encoding.
    ///
    /// The provided buffer must be large enough to hold the message payload. When
    /// the buffer is too small, a [`FrameError::BufferTooSmall`](crate::error::FrameError::BufferTooSmall)
    /// is returned so the caller can resize and retry.
    pub async fn send_with_buffer<M>(
        &mut self,
        message: &M,
        payload_buf: &mut [u8],
    ) -> Result<(), ProtocolError<RX::Error, TX::Error>>
    where
        M: OutboundMessage,
    {
        let payload_len = message.encode_payload(payload_buf)?;
        let channel_id = if M::CHANNEL_REQUIRED {
            message.channel_id().ok_or(FrameError::InvalidHeader)?
        } else {
            0
        };
        let header = FrameHeader::new(
            M::MESSAGE_TYPE,
            channel_id,
            M::EXTENSION_TYPE,
            payload_len as u32,
        );
        let mut header_bytes = [0u8; HEADER_LEN];
        header.encode_into(&mut header_bytes)?;
        transport::write_all(&mut self.writer, &header_bytes)
            .await
            .map_err(ProtocolError::TransportWrite)?;
        transport::write_all(&mut self.writer, &payload_buf[..payload_len])
            .await
            .map_err(ProtocolError::TransportWrite)?;
        Ok(())
    }

    /// Waits for the next incoming frame and exposes it as a high level message view.
    ///
    /// The returned [`IncomingMessage`] borrows from the client's receive buffer and
    /// must be dropped before calling this method again.
    pub async fn next_message(
        &mut self,
    ) -> Result<IncomingMessage<'_>, ProtocolError<RX::Error, TX::Error>> {
        loop {
            if self.frames.has_frame()? {
                let frame = self.frames.pop_frame()?;
                let header = frame.header;
                let payload = frame.payload;
                return Ok(IncomingMessage::new(
                    header.message_type,
                    header.extension_type,
                    header.channel_id,
                    payload,
                ));
            }

            let mut chunk = [0u8; DEFAULT_CHUNK];
            let spare = self.frames.spare_capacity();
            let read_len = core::cmp::min(core::cmp::max(spare, 1), DEFAULT_CHUNK);
            let read = self
                .reader
                .read(&mut chunk[..read_len])
                .await
                .map_err(ProtocolError::TransportRead)?;
            if read == 0 {
                return Err(FrameError::TransportClosed.into());
            }
            self.frames.push(&chunk[..read])?;
        }
    }
}

#[cfg(feature = "alloc")]
impl<'buf, RX, TX> Client<'buf, RX, TX>
where
    RX: StratumLinkRx,
    TX: StratumLinkTx,
{
    /// Sends a message allocating the payload on demand.
    pub async fn send<M>(&mut self, message: &M) -> Result<(), ProtocolError<RX::Error, TX::Error>>
    where
        M: OutboundMessage,
    {
        use alloc::vec::Vec;

        let mut payload = Vec::new();
        let mut capacity = 128usize;
        payload.resize(capacity, 0);

        loop {
            match self.send_with_buffer(message, payload.as_mut_slice()).await {
                Err(ProtocolError::Frame(FrameError::BufferTooSmall { expected, .. })) => {
                    capacity = core::cmp::max(capacity * 2, expected);
                    payload.resize(capacity, 0);
                }
                result => return result,
            }
        }
    }
}
