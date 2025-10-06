use std::convert::TryFrom;
use std::env;
use std::error::Error;
use std::fmt;

use binary_sv2::Str0255;
use common_messages_sv2::{Protocol, SetupConnection};
use embedded_io_async::{Error as EmbeddedError, ErrorKind, ErrorType, Read, Write};
use embedded_stratum::client::Client;
use embedded_stratum::messages::sv2::CommonMessage;
use embedded_stratum::DEFAULT_MAX_PAYLOAD;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;

#[derive(Debug)]
struct TokioError(std::io::Error);

impl From<std::io::Error> for TokioError {
    fn from(err: std::io::Error) -> Self {
        Self(err)
    }
}

impl fmt::Display for TokioError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl EmbeddedError for TokioError {
    fn kind(&self) -> embedded_io_async::ErrorKind {
        match self.0.kind() {
            std::io::ErrorKind::NotFound => ErrorKind::NotFound,
            std::io::ErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
            std::io::ErrorKind::ConnectionRefused => ErrorKind::ConnectionRefused,
            std::io::ErrorKind::ConnectionReset => ErrorKind::ConnectionReset,
            std::io::ErrorKind::ConnectionAborted => ErrorKind::ConnectionAborted,
            std::io::ErrorKind::NotConnected => ErrorKind::NotConnected,
            std::io::ErrorKind::AddrInUse => ErrorKind::AddrInUse,
            std::io::ErrorKind::AddrNotAvailable => ErrorKind::AddrNotAvailable,
            std::io::ErrorKind::BrokenPipe => ErrorKind::BrokenPipe,
            std::io::ErrorKind::AlreadyExists => ErrorKind::AlreadyExists,
            std::io::ErrorKind::InvalidInput => ErrorKind::InvalidInput,
            std::io::ErrorKind::InvalidData => ErrorKind::InvalidData,
            std::io::ErrorKind::TimedOut => ErrorKind::TimedOut,
            std::io::ErrorKind::Interrupted => ErrorKind::Interrupted,
            std::io::ErrorKind::Unsupported => ErrorKind::Unsupported,
            std::io::ErrorKind::OutOfMemory => ErrorKind::OutOfMemory,
            std::io::ErrorKind::WriteZero => ErrorKind::WriteZero,
            _ => ErrorKind::Other,
        }
    }
}

impl std::error::Error for TokioError {}

struct TokioReader(OwnedReadHalf);

impl TokioReader {
    fn new(inner: OwnedReadHalf) -> Self {
        Self(inner)
    }
}

impl ErrorType for TokioReader {
    type Error = TokioError;
}

impl Read for TokioReader {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        self.0.read(buf).await.map_err(TokioError::from)
    }
}

struct TokioWriter(OwnedWriteHalf);

impl TokioWriter {
    fn new(inner: OwnedWriteHalf) -> Self {
        Self(inner)
    }
}

impl ErrorType for TokioWriter {
    type Error = TokioError;
}

impl Write for TokioWriter {
    async fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        self.0.write(buf).await.map_err(TokioError::from)
    }

    async fn flush(&mut self) -> Result<(), Self::Error> {
        self.0.flush().await.map_err(TokioError::from)
    }
}

fn str_field(value: &str) -> Str0255<'static> {
    Str0255::try_from(value.as_bytes().to_vec())
        .unwrap_or_else(|_| panic!("value exceeds 255 bytes: {value}"))
}

fn parse_endpoint(raw: &str) -> Result<(String, u16), Box<dyn Error>> {
    let (host_raw, port_raw) = raw
        .rsplit_once(':')
        .ok_or_else(|| format!("endpoint must be HOST:PORT, got '{raw}'"))?;
    let port: u16 = port_raw.parse()?;
    let host = host_raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    if host.is_empty() {
        return Err("host component cannot be empty".into());
    }
    Ok((host, port))
}

fn setup_connection(host: &str, port: u16) -> SetupConnection<'static> {
    SetupConnection {
        protocol: Protocol::MiningProtocol,
        min_version: 2,
        max_version: 2,
        flags: 0,
        endpoint_host: str_field(host),
        endpoint_port: port,
        vendor: str_field("embedded-stratum"),
        hardware_version: str_field("demo"),
        firmware: str_field(env!("CARGO_PKG_VERSION")),
        device_id: str_field("example-client"),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let endpoint = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: cargo run --example stratum_client --features std -- <host:port>");
        std::process::exit(1);
    });

    let (host, port) = parse_endpoint(&endpoint)?;
    println!("Connecting to {}:{}", host, port);

    let stream = TcpStream::connect((host.as_str(), port)).await?;
    stream.set_nodelay(true)?;
    let (rx, tx) = stream.into_split();

    let mut rx_buffer = vec![0u8; DEFAULT_MAX_PAYLOAD];
    let mut client = Client::new(
        TokioReader::new(rx),
        TokioWriter::new(tx),
        rx_buffer.as_mut_slice(),
        DEFAULT_MAX_PAYLOAD,
    );

    let setup = setup_connection(&host, port);
    client.send(&setup).await?;
    println!(
        "Sent SetupConnection (min_version={}, max_version={})",
        setup.min_version, setup.max_version
    );

    match client.next_message().await {
        Ok(message) => match message.try_into_common() {
            Ok(CommonMessage::SetupConnectionSuccess(success)) => {
                println!(
                    "Negotiated version {} with flags 0x{:08x}",
                    success.used_version, success.flags
                );
            }
            Ok(CommonMessage::SetupConnectionError(error)) => {
                println!("Upstream rejected the connection: {:?}", error);
            }
            Ok(other) => {
                println!("Received unexpected message: {:?}", other);
            }
            Err(err) => {
                eprintln!("Failed to decode incoming frame: {err}");
            }
        },
        Err(err) => {
            eprintln!("Client error while waiting for response: {err}");
        }
    }

    Ok(())
}
