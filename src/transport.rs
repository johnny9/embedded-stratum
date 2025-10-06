//! Transport abstractions for framing over asynchronous IO backends.

use embedded_io_async::{Read, Write};

/// Marker trait alias for asynchronous readers compatible with this crate.
pub trait StratumLinkRx: Read {}
impl<T> StratumLinkRx for T where T: Read {}

/// Marker trait alias for asynchronous writers compatible with this crate.
pub trait StratumLinkTx: Write {}
impl<T> StratumLinkTx for T where T: Write {}

/// Helper to send an entire buffer through a [`Write`] implementation.
pub async fn write_all<W>(writer: &mut W, buf: &[u8]) -> Result<(), W::Error>
where
    W: Write + ?Sized,
{
    let mut offset = 0;
    while offset < buf.len() {
        let written = writer.write(&buf[offset..]).await?;
        if written == 0 {
            panic!("write returned 0 without error");
        }
        offset += written;
    }
    Ok(())
}

/// Helper to fill a buffer completely from a [`Read`] implementation.
pub async fn read_exact<R>(reader: &mut R, buf: &mut [u8]) -> Result<(), R::Error>
where
    R: Read + ?Sized,
{
    let mut offset = 0;
    while offset < buf.len() {
        let read = reader.read(&mut buf[offset..]).await?;
        if read == 0 {
            panic!("read returned 0 without error");
        }
        offset += read;
    }
    Ok(())
}
