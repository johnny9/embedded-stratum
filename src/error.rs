//! Error types used across the crate.

use core::fmt;

/// Errors related to Stratum V2 frame encoding/decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameError {
    /// The provided buffer is smaller than required.
    BufferTooSmall { expected: usize, actual: usize },
    /// Payload length exceeds the configured maximum.
    PayloadTooLarge { max: usize, attempted: usize },
    /// The frame header could not be parsed.
    InvalidHeader,
    /// Unsupported or unknown frame version.
    UnsupportedVersion(u8),
    /// Transport returned EOF without an error.
    TransportClosed,
    /// Frame data is not yet complete in the buffer.
    IncompleteFrame,
    /// Encoding/decoding error while handling SV2 payloads.
    Codec,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FrameError::BufferTooSmall { expected, actual } => {
                write!(
                    f,
                    "buffer too small: expected {} bytes, got {}",
                    expected, actual
                )
            }
            FrameError::PayloadTooLarge { max, attempted } => {
                write!(
                    f,
                    "payload too large: attempted {} bytes, max {}",
                    attempted, max
                )
            }
            FrameError::InvalidHeader => f.write_str("invalid frame header"),
            FrameError::UnsupportedVersion(v) => write!(f, "unsupported frame version {}", v),
            FrameError::TransportClosed => f.write_str("transport closed"),
            FrameError::IncompleteFrame => f.write_str("incomplete frame"),
            FrameError::Codec => f.write_str("codec error"),
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for FrameError {}

/// High level protocol errors.
#[derive(Debug)]
pub enum ProtocolError<RxError, TxError> {
    /// Transport read failure.
    TransportRead(RxError),
    /// Transport write failure.
    TransportWrite(TxError),
    /// Frame level error.
    Frame(FrameError),
    /// Received a message with an unexpected type.
    UnexpectedMessage(u16),
}

impl<RxError, TxError> ProtocolError<RxError, TxError> {
    /// Map the inner transport errors to another type.
    pub fn map_transport<E>(
        self,
        f: impl Fn(RxError) -> E,
        g: impl Fn(TxError) -> E,
    ) -> ProtocolError<E, E> {
        match self {
            ProtocolError::TransportRead(err) => ProtocolError::TransportRead(f(err)),
            ProtocolError::TransportWrite(err) => ProtocolError::TransportWrite(g(err)),
            ProtocolError::Frame(err) => ProtocolError::Frame(err),
            ProtocolError::UnexpectedMessage(ty) => ProtocolError::UnexpectedMessage(ty),
        }
    }
}

impl<RxError, TxError> From<FrameError> for ProtocolError<RxError, TxError> {
    fn from(err: FrameError) -> Self {
        ProtocolError::Frame(err)
    }
}

impl<RxError: fmt::Display, TxError: fmt::Display> fmt::Display
    for ProtocolError<RxError, TxError>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProtocolError::TransportRead(err) => write!(f, "transport read error: {}", err),
            ProtocolError::TransportWrite(err) => write!(f, "transport write error: {}", err),
            ProtocolError::Frame(err) => write!(f, "frame error: {}", err),
            ProtocolError::UnexpectedMessage(ty) => write!(f, "unexpected message type {}", ty),
        }
    }
}

#[cfg(feature = "std")]
impl<
        RxError: fmt::Display + fmt::Debug + std::error::Error + 'static,
        TxError: fmt::Display + fmt::Debug + std::error::Error + 'static,
    > std::error::Error for ProtocolError<RxError, TxError>
{
}
