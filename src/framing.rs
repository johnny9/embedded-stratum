//! Frame encoding and decoding for Stratum V2.

use crate::error::FrameError;

/// Length (in bytes) of the Stratum V2 frame header.
pub const HEADER_LEN: usize = 12;

/// Stratum V2 framing version supported by this crate.
pub const SUPPORTED_VERSION: u8 = 1;

/// Default maximum payload length accepted by the [`FrameReader`].
pub const DEFAULT_MAX_PAYLOAD: usize = 4096;

/// Header that prefixes every Stratum V2 message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    /// Framing version. Currently fixed to `1`.
    pub version: u8,
    /// Logical message type as defined by the protocol.
    pub message_type: u16,
    /// Extension type (for vendor specific frames).
    pub extension_type: u8,
    /// Channel identifier negotiated during setup.
    pub channel_id: u32,
    /// Payload length in bytes.
    pub payload_len: u32,
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;

    #[test]
    fn frame_roundtrip() {
        let mut storage = [0u8; 128];
        let mut reader = FrameReader::new(&mut storage, DEFAULT_MAX_PAYLOAD);

        let header = FrameHeader::new(0x1001, 7, 0, 3);
        let mut header_bytes = [0u8; HEADER_LEN];
        header.encode_into(&mut header_bytes).unwrap();
        reader.push(&header_bytes).unwrap();
        reader.push(&[0xAA, 0xBB, 0xCC]).unwrap();

        assert!(reader.has_frame().unwrap());
        let frame = reader.pop_frame().unwrap();
        assert_eq!(frame.header.message_type, 0x1001);
        assert_eq!(frame.header.channel_id, 7);
        assert_eq!(frame.payload(), &[0xAA, 0xBB, 0xCC]);
        assert_eq!(reader.buffered(), 0);
    }
}

impl FrameHeader {
    /// Creates a new header with the supported framing version.
    pub const fn new(
        message_type: u16,
        channel_id: u32,
        extension_type: u8,
        payload_len: u32,
    ) -> Self {
        Self {
            version: SUPPORTED_VERSION,
            message_type,
            extension_type,
            channel_id,
            payload_len,
        }
    }

    /// Total length of the frame (header + payload) in bytes.
    pub fn frame_len(&self) -> usize {
        HEADER_LEN + self.payload_len as usize
    }

    /// Serializes the header into the provided buffer.
    pub fn encode_into(&self, buf: &mut [u8]) -> Result<(), FrameError> {
        if buf.len() < HEADER_LEN {
            return Err(FrameError::BufferTooSmall {
                expected: HEADER_LEN,
                actual: buf.len(),
            });
        }
        buf[0] = self.version;
        buf[1..3].copy_from_slice(&self.message_type.to_le_bytes());
        buf[3] = self.extension_type;
        buf[4..8].copy_from_slice(&self.channel_id.to_le_bytes());
        buf[8..12].copy_from_slice(&self.payload_len.to_le_bytes());
        Ok(())
    }

    /// Parses a header from raw bytes.
    pub fn decode_from(buf: &[u8]) -> Result<Self, FrameError> {
        if buf.len() < HEADER_LEN {
            return Err(FrameError::BufferTooSmall {
                expected: HEADER_LEN,
                actual: buf.len(),
            });
        }
        let version = buf[0];
        if version != SUPPORTED_VERSION {
            return Err(FrameError::UnsupportedVersion(version));
        }
        let message_type = u16::from_le_bytes([buf[1], buf[2]]);
        let extension_type = buf[3];
        let channel_id = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
        let payload_len = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
        Ok(Self {
            version,
            message_type,
            extension_type,
            channel_id,
            payload_len,
        })
    }
}

/// Borrowed representation of a Stratum frame.
#[derive(Debug)]
pub struct Frame<'a> {
    /// Frame header metadata.
    pub header: FrameHeader,
    /// Raw payload bytes.
    pub payload: &'a mut [u8],
}

impl<'a> Frame<'a> {
    /// Creates a new frame view.
    pub fn new(header: FrameHeader, payload: &'a mut [u8]) -> Self {
        Self { header, payload }
    }

    /// Returns the payload bytes as an immutable slice.
    pub fn payload(&self) -> &[u8] {
        &*self.payload
    }

    /// Returns the payload bytes as a mutable slice.
    pub fn payload_mut(&mut self) -> &mut [u8] {
        &mut *self.payload
    }
}

/// Streaming frame reader on top of a ring buffer.
pub struct FrameReader<'a> {
    buf: &'a mut [u8],
    start: usize,
    len: usize,
    max_payload: usize,
}

impl<'a> FrameReader<'a> {
    /// Creates a new frame reader backed by the supplied buffer.
    pub fn new(buffer: &'a mut [u8], max_payload: usize) -> Self {
        Self {
            buf: buffer,
            start: 0,
            len: 0,
            max_payload,
        }
    }

    /// Returns the amount of already buffered bytes.
    pub fn buffered(&self) -> usize {
        self.len
    }

    /// Resets the reader state.
    pub fn clear(&mut self) {
        self.start = 0;
        self.len = 0;
    }

    /// Returns the remaining spare capacity in the internal buffer.
    pub fn spare_capacity(&self) -> usize {
        self.buf.len().saturating_sub(self.start + self.len)
    }

    /// Pushes new bytes into the ring buffer (no wrap-around, the caller must
    /// ensure that `data.len()` does not exceed the buffer capacity).
    pub fn push(&mut self, data: &[u8]) -> Result<(), FrameError> {
        if data.len() > self.buf.len() {
            return Err(FrameError::BufferTooSmall {
                expected: data.len(),
                actual: self.buf.len(),
            });
        }
        if self.start + self.len + data.len() > self.buf.len() {
            self.compact();
            if self.start + self.len + data.len() > self.buf.len() {
                return Err(FrameError::BufferTooSmall {
                    expected: self.start + self.len + data.len(),
                    actual: self.buf.len(),
                });
            }
        }
        let offset = self.start + self.len;
        self.buf[offset..offset + data.len()].copy_from_slice(data);
        self.len += data.len();
        Ok(())
    }

    /// Attempts to extract a full frame from the buffered data.
    pub fn next_frame(&mut self) -> Result<Option<Frame<'_>>, FrameError> {
        if self.len < HEADER_LEN {
            return Ok(None);
        }
        let header = FrameHeader::decode_from(&self.buf[self.start..self.start + HEADER_LEN])?;
        let total_len = HEADER_LEN + header.payload_len as usize;
        if header.payload_len as usize > self.max_payload {
            return Err(FrameError::PayloadTooLarge {
                max: self.max_payload,
                attempted: header.payload_len as usize,
            });
        }
        if self.len < total_len {
            return Ok(None);
        }
        let base = self.start;
        let payload = &mut self.buf[base + HEADER_LEN..base + total_len];
        self.start += total_len;
        self.len -= total_len;
        if self.len == 0 {
            self.start = 0;
        }
        Ok(Some(Frame::new(header, payload)))
    }

    /// Returns whether a full frame is currently buffered.
    pub fn has_frame(&self) -> Result<bool, FrameError> {
        if self.len < HEADER_LEN {
            return Ok(false);
        }
        let header = FrameHeader::decode_from(&self.buf[self.start..self.start + HEADER_LEN])?;
        if header.payload_len as usize > self.max_payload {
            return Err(FrameError::PayloadTooLarge {
                max: self.max_payload,
                attempted: header.payload_len as usize,
            });
        }
        let total_len = HEADER_LEN + header.payload_len as usize;
        Ok(self.len >= total_len)
    }

    /// Pops the next frame from the buffer, returning an error if it is not yet complete.
    pub fn pop_frame(&mut self) -> Result<Frame<'_>, FrameError> {
        match self.next_frame()? {
            Some(frame) => Ok(frame),
            None => Err(FrameError::IncompleteFrame),
        }
    }

    /// Consumes the reader and yields the underlying buffer and the amount of queued bytes.
    pub fn into_inner(mut self) -> (&'a mut [u8], usize) {
        self.compact();
        (self.buf, self.len)
    }

    fn compact(&mut self) {
        if self.start != 0 && self.len != 0 {
            // Move data to the front of the buffer.
            let range = self.start..self.start + self.len;
            self.buf.copy_within(range, 0);
        }
        self.start = 0;
    }
}
