#![cfg_attr(not(feature = "embassy-executor"), allow(unused_imports))]

#[cfg(all(feature = "embassy-executor", feature = "std"))]
mod host {
    use std::env;
    use std::fmt;
    use std::io::{Read as _, Write as _};
    use std::net::{Shutdown, TcpStream};
    use std::string::String;
    use std::thread;
    use std::vec::Vec;

    use async_channel::{bounded, Receiver, Sender};
    use binary_sv2::Str0255;
    use embassy_executor::Executor;
    use embedded_io_async::{Error as EmbeddedError, ErrorKind, ErrorType, Read, Write};
    use embedded_stratum::client::Client;
    use embedded_stratum::messages::sv2::{CommonMessage, Protocol, SetupConnection};
    use embedded_stratum::DEFAULT_MAX_PAYLOAD;
    use static_cell::StaticCell;

    #[derive(Debug)]
    struct ChannelError;

    impl fmt::Display for ChannelError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("channel closed")
        }
    }

    impl EmbeddedError for ChannelError {
        fn kind(&self) -> ErrorKind {
            ErrorKind::Other
        }
    }

    impl std::error::Error for ChannelError {}

    struct ChannelReader {
        rx: Receiver<Vec<u8>>,
        buffer: Vec<u8>,
    }

    impl ChannelReader {
        fn new(rx: Receiver<Vec<u8>>) -> Self {
            Self {
                rx,
                buffer: Vec::new(),
            }
        }
    }

    impl ErrorType for ChannelReader {
        type Error = ChannelError;
    }

    impl Read for ChannelReader {
        async fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
            if buf.is_empty() {
                return Ok(0);
            }

            loop {
                if !self.buffer.is_empty() {
                    let n = buf.len().min(self.buffer.len());
                    buf[..n].copy_from_slice(&self.buffer[..n]);
                    self.buffer.drain(..n);
                    return Ok(n);
                }

                match self.rx.recv().await {
                    Ok(chunk) if !chunk.is_empty() => {
                        self.buffer = chunk;
                    }
                    Ok(_) => return Ok(0),
                    Err(_) => return Ok(0),
                }
            }
        }
    }

    struct ChannelWriter {
        tx: Sender<Vec<u8>>,
    }

    impl ChannelWriter {
        fn new(tx: Sender<Vec<u8>>) -> Self {
            Self { tx }
        }
    }

    impl ErrorType for ChannelWriter {
        type Error = ChannelError;
    }

    impl Write for ChannelWriter {
        async fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
            if buf.is_empty() {
                return Ok(0);
            }

            self.tx.send(buf.to_vec()).await.map_err(|_| ChannelError)?;
            Ok(buf.len())
        }

        async fn flush(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    struct EndpointConfig {
        raw: &'static str,
        host: &'static str,
        port: u16,
    }

    fn str_field(value: &str) -> Str0255<'static> {
        Str0255::try_from(value.as_bytes().to_vec())
            .unwrap_or_else(|_| panic!("value exceeds 255 bytes: {value}"))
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
            device_id: str_field("embassy-host"),
        }
    }

    fn parse_endpoint(raw: &str) -> Result<(String, u16), String> {
        let (host_raw, port_raw) = raw
            .rsplit_once(':')
            .ok_or_else(|| format!("endpoint must be HOST:PORT, got '{raw}'"))?;
        let port: u16 = port_raw
            .parse()
            .map_err(|_| format!("invalid port in '{raw}'"))?;
        let host = host_raw
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        if host.is_empty() {
            return Err("host component cannot be empty".into());
        }
        Ok((host, port))
    }

    fn spawn_network_threads(
        endpoint: String,
        inbound: Sender<Vec<u8>>,
        outbound: Receiver<Vec<u8>>,
    ) -> std::io::Result<()> {
        let stream = TcpStream::connect(endpoint.as_str())?;
        stream.set_nodelay(true)?;

        let mut reader_stream = stream.try_clone()?;
        let writer_stream = stream;

        let inbound_reader = inbound.clone();
        thread::Builder::new()
            .name("stratum-reader".into())
            .spawn(move || {
                let mut buf = vec![0u8; 4096];
                loop {
                    match reader_stream.read(&mut buf) {
                        Ok(0) => {
                            let _ = inbound_reader.send_blocking(Vec::new());
                            inbound_reader.close();
                            break;
                        }
                        Ok(n) => {
                            let chunk = (&buf[..n]).to_vec();
                            if inbound_reader.send_blocking(chunk).is_err() {
                                break;
                            }
                        }
                        Err(err) => {
                            eprintln!("reader error: {err}");
                            let _ = inbound_reader.send_blocking(Vec::new());
                            inbound_reader.close();
                            break;
                        }
                    }
                }
            })?;

        thread::Builder::new()
            .name("stratum-writer".into())
            .spawn(move || {
                let mut writer_stream = writer_stream;
                while let Ok(chunk) = outbound.recv_blocking() {
                    if chunk.is_empty() {
                        break;
                    }
                    if let Err(err) = writer_stream.write_all(&chunk) {
                        eprintln!("writer error: {err}");
                        break;
                    }
                }
                let _ = writer_stream.shutdown(Shutdown::Both);
            })?;

        Ok(())
    }

    #[embassy_executor::task]
    async fn run_client(config: &'static EndpointConfig) {
        let (to_embassy_tx, to_embassy_rx) = bounded::<Vec<u8>>(8);
        let (from_embassy_tx, from_embassy_rx) = bounded::<Vec<u8>>(8);

        if let Err(err) =
            spawn_network_threads(config.raw.to_string(), to_embassy_tx, from_embassy_rx)
        {
            eprintln!("Failed to connect to {}: {err}", config.raw);
            return;
        }

        let reader = ChannelReader::new(to_embassy_rx);
        let writer = ChannelWriter::new(from_embassy_tx);

        static mut FRAME_BUF: [u8; DEFAULT_MAX_PAYLOAD] = [0; DEFAULT_MAX_PAYLOAD];
        let buffer = unsafe { &mut FRAME_BUF };

        let mut client = Client::new(reader, writer, buffer, DEFAULT_MAX_PAYLOAD);

        let setup = setup_connection(config.host, config.port);
        if let Err(err) = client.send(&setup).await {
            eprintln!("Failed to send SetupConnection: {err}");
            return;
        }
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
    }

    pub fn main() {
        let endpoint = env::args().nth(1).unwrap_or_else(|| {
            eprintln!(
                "Usage: cargo +nightly run --example embassy_host --features \"std embassy-executor\" -- <host:port>"
            );
            std::process::exit(1);
        });

        let (host, port) = parse_endpoint(&endpoint).unwrap_or_else(|err| {
            eprintln!("{err}");
            std::process::exit(1);
        });

        let raw_leaked = Box::leak(endpoint.into_boxed_str());
        let host_leaked = Box::leak(host.into_boxed_str());
        let config = Box::leak(Box::new(EndpointConfig {
            raw: raw_leaked,
            host: host_leaked,
            port,
        }));

        static EXECUTOR: StaticCell<Executor> = StaticCell::new();
        let executor = EXECUTOR.init(Executor::new());
        executor.run(|spawner| {
            spawner.spawn(run_client(config)).unwrap();
        });
    }
}

#[cfg(all(feature = "embassy-executor", feature = "std"))]
fn main() {
    host::main();
}

#[cfg(not(all(feature = "embassy-executor", feature = "std")))]
fn main() {
    eprintln!(
        "Enable the `embassy-executor` and `std` features to run this example: \n    cargo +nightly run --example embassy_host --features \"std embassy-executor\" -- <host:port>"
    );
}
