//! Message abstractions built on top of the official Stratum project definitions.

use crate::error::FrameError;

/// Trait implemented by outbound messages that can be framed by [`Client`](crate::Client).
pub trait OutboundMessage {
    /// Numeric identifier associated to the message according to the spec.
    const MESSAGE_TYPE: u16;
    /// Whether the message carries a channel identifier.
    const CHANNEL_REQUIRED: bool;
    /// Optional extension type.
    const EXTENSION_TYPE: u8 = 0;

    /// Returns the targeted channel identifier when [`Self::CHANNEL_REQUIRED`] is `true`.
    fn channel_id(&self) -> Option<u32> {
        None
    }

    /// Serializes the payload into the provided buffer and returns the number of bytes written.
    fn encode_payload(&self, buf: &mut [u8]) -> Result<usize, FrameError>;
}

/// Borrowed representation of an incoming message.
#[derive(Debug)]
pub struct IncomingMessage<'a> {
    /// Raw message type ID.
    pub message_type: u16,
    /// Optional extension type.
    pub extension_type: u8,
    /// Channel identifier.
    pub channel_id: u32,
    /// Binary payload.
    pub(crate) payload: &'a mut [u8],
}

impl<'a> IncomingMessage<'a> {
    /// Creates a borrowed message representation from framing metadata.
    pub fn new(
        message_type: u16,
        extension_type: u8,
        channel_id: u32,
        payload: &'a mut [u8],
    ) -> Self {
        Self {
            message_type,
            extension_type,
            channel_id,
            payload,
        }
    }

    /// Returns the payload slice.
    pub fn payload(&self) -> &[u8] {
        &*self.payload
    }

    /// Returns the payload slice mutably.
    pub fn payload_mut(&mut self) -> &mut [u8] {
        &mut *self.payload
    }
}

#[cfg(feature = "stratum")]
pub mod sv2 {
    //! Utilities that bridge `embedded-stratum` with the upstream `stratum` project crates.

    use super::{FrameError, IncomingMessage, OutboundMessage};
    use binary_sv2::{self, GetSize, Serialize};
    use common_messages_sv2::{
        ChannelEndpointChanged, Reconnect, SetupConnection, SetupConnectionError,
        SetupConnectionSuccess, CHANNEL_BIT_CHANNEL_ENDPOINT_CHANGED, CHANNEL_BIT_SETUP_CONNECTION,
        CHANNEL_BIT_SETUP_CONNECTION_ERROR, CHANNEL_BIT_SETUP_CONNECTION_SUCCESS,
        MESSAGE_TYPE_CHANNEL_ENDPOINT_CHANGED, MESSAGE_TYPE_RECONNECT,
        MESSAGE_TYPE_SETUP_CONNECTION, MESSAGE_TYPE_SETUP_CONNECTION_ERROR,
        MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS,
    };

    /// Wrapper around common Stratum V2 messages.
    #[derive(Debug)]
    pub enum CommonMessage<'a> {
        SetupConnection(SetupConnection<'a>),
        SetupConnectionSuccess(SetupConnectionSuccess),
        SetupConnectionError(SetupConnectionError<'a>),
        ChannelEndpointChanged(ChannelEndpointChanged),
        Reconnect(Reconnect<'a>),
    }

    fn encode_sv2_payload<M>(message: &M, buf: &mut [u8]) -> Result<usize, FrameError>
    where
        M: Serialize + GetSize + Clone,
    {
        let needed = message.get_size();
        if buf.len() < needed {
            return Err(FrameError::BufferTooSmall {
                expected: needed,
                actual: buf.len(),
            });
        }
        binary_sv2::to_writer(message.clone(), &mut buf[..needed])
            .map_err(|_| FrameError::Codec)?;
        Ok(needed)
    }

    impl OutboundMessage for SetupConnection<'_> {
        const MESSAGE_TYPE: u16 = MESSAGE_TYPE_SETUP_CONNECTION as u16;
        const CHANNEL_REQUIRED: bool = CHANNEL_BIT_SETUP_CONNECTION;

        fn encode_payload(&self, buf: &mut [u8]) -> Result<usize, FrameError> {
            encode_sv2_payload(self, buf)
        }
    }

    impl OutboundMessage for SetupConnectionSuccess {
        const MESSAGE_TYPE: u16 = MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS as u16;
        const CHANNEL_REQUIRED: bool = CHANNEL_BIT_SETUP_CONNECTION_SUCCESS;

        fn encode_payload(&self, buf: &mut [u8]) -> Result<usize, FrameError> {
            encode_sv2_payload(self, buf)
        }
    }

    impl OutboundMessage for SetupConnectionError<'_> {
        const MESSAGE_TYPE: u16 = MESSAGE_TYPE_SETUP_CONNECTION_ERROR as u16;
        const CHANNEL_REQUIRED: bool = CHANNEL_BIT_SETUP_CONNECTION_ERROR;

        fn encode_payload(&self, buf: &mut [u8]) -> Result<usize, FrameError> {
            encode_sv2_payload(self, buf)
        }
    }

    impl OutboundMessage for ChannelEndpointChanged {
        const MESSAGE_TYPE: u16 = MESSAGE_TYPE_CHANNEL_ENDPOINT_CHANGED as u16;
        const CHANNEL_REQUIRED: bool = CHANNEL_BIT_CHANNEL_ENDPOINT_CHANGED;

        fn channel_id(&self) -> Option<u32> {
            Some(self.channel_id)
        }

        fn encode_payload(&self, buf: &mut [u8]) -> Result<usize, FrameError> {
            encode_sv2_payload(self, buf)
        }
    }

    impl OutboundMessage for Reconnect<'_> {
        const MESSAGE_TYPE: u16 = MESSAGE_TYPE_RECONNECT as u16;
        const CHANNEL_REQUIRED: bool = false;

        fn encode_payload(&self, buf: &mut [u8]) -> Result<usize, FrameError> {
            encode_sv2_payload(self, buf)
        }
    }

    impl<'a> IncomingMessage<'a> {
        /// Attempts to decode the payload as a Common Stratum V2 message.
        pub fn try_into_common(self) -> Result<CommonMessage<'a>, FrameError> {
            let payload = self.payload;
            match self.message_type as u8 {
                MESSAGE_TYPE_SETUP_CONNECTION => {
                    let payload = binary_sv2::from_bytes(payload).map_err(|_| FrameError::Codec)?;
                    Ok(CommonMessage::SetupConnection(payload))
                }
                MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS => {
                    let payload = binary_sv2::from_bytes(payload).map_err(|_| FrameError::Codec)?;
                    Ok(CommonMessage::SetupConnectionSuccess(payload))
                }
                MESSAGE_TYPE_SETUP_CONNECTION_ERROR => {
                    let payload = binary_sv2::from_bytes(payload).map_err(|_| FrameError::Codec)?;
                    Ok(CommonMessage::SetupConnectionError(payload))
                }
                MESSAGE_TYPE_CHANNEL_ENDPOINT_CHANGED => {
                    let payload = binary_sv2::from_bytes(payload).map_err(|_| FrameError::Codec)?;
                    Ok(CommonMessage::ChannelEndpointChanged(payload))
                }
                MESSAGE_TYPE_RECONNECT => {
                    let payload = binary_sv2::from_bytes(payload).map_err(|_| FrameError::Codec)?;
                    Ok(CommonMessage::Reconnect(payload))
                }
                _ => Err(FrameError::InvalidHeader),
            }
        }
    }
}
