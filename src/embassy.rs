//! Helpers for using `embedded-stratum` together with Embassy.

use embassy_net::tcp::{TcpReader, TcpSocket, TcpWriter};

/// Re-export of the Embassy TCP reader half implementing `embedded-io-async` traits.
pub type EmbassyTcpReader<'a> = TcpReader<'a>;
/// Re-export of the Embassy TCP writer half implementing `embedded-io-async` traits.
pub type EmbassyTcpWriter<'a> = TcpWriter<'a>;

/// Splits a [`TcpSocket`] into reader and writer halves compatible with [`Client`](crate::Client).
#[inline]
pub fn split<'a>(socket: &'a mut TcpSocket<'a>) -> (EmbassyTcpReader<'a>, EmbassyTcpWriter<'a>) {
    socket.split()
}
