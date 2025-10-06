# embedded-stratum

`embedded-stratum` is a transport-agnostic, `no_std` friendly Rust implementation of the Stratum V2 client framing layer. It targets both resource constrained microcontrollers (ESP-HAL, STM32, etc.) running [Embassy](https://embassy.dev/) as well as desktop environments using any executor that implements the `embedded-io-async` traits.

## Highlights

- `no_std` core with optional `alloc` usage for convenience helpers.
- Built on top of the [`embedded-io-async`](https://crates.io/crates/embedded-io-async) traits, making it portable across executors.
- Minimal Stratum V2 control messages (SetupConnection) with ergonomic helpers for encoding/decoding.
- Ready-to-use adapters for Embassy (`embassy-executor` runtime and `embassy-net` TCP sockets).

## Feature Flags

- `alloc` *(default)* – enables helpers that allocate temporary payload buffers.
- `std` – enables usage on desktop targets and unlocks richer error reporting.
- `embassy-net` – enables bindings for `embassy-net` TCP sockets.
- `embassy-executor` – exposes helpers for spawning Stratum clients inside `embassy-executor`.
- `stratum` *(default)* – reuses the official [`stratum-mining/stratum`](https://github.com/stratum-mining/stratum)
  protocol crate definitions for message encoding/decoding.

## Quick Start (Embassy)

```rust
use embedded_stratum::{client::Client, executor, DEFAULT_MAX_PAYLOAD};
use embedded_stratum::embassy::split;
use embedded_stratum::messages::sv2::CommonMessage;
use embassy_executor::Spawner;
use embassy_net::tcp::TcpSocket;

#[embassy_executor::task]
async fn stratum_task(spawner: Spawner, mut socket: TcpSocket<'static>) {
    socket.connect("pool.example.com:3333").await.unwrap();
    let (reader, writer) = split(&mut socket);

    static mut FRAME_BUF: [u8; 2048] = [0; 2048];
    let buffer = unsafe { &mut FRAME_BUF };
    let client = Client::new(reader, writer, buffer, DEFAULT_MAX_PAYLOAD);

    // Spawn a background loop that consumes incoming frames.
    executor::spawn_message_loop(&spawner, client, |message| async move {
        if let Ok(common) = message.try_into_common() {
            match common {
                CommonMessage::SetupConnectionSuccess(resp) => {
                    // handle negotiated version/flags
                    let _ = resp;
                }
                _ => {}
            }
        }
    }).unwrap();
}
```

Run the example on a desktop host with:

```
cargo +nightly run --example embassy_host --features "embassy-executor"
```

> **Note:** the upstream `embassy-executor` crate currently requires a nightly toolchain because of
> its timer-queue implementation. Once a stable release lands you can drop the `+nightly` prefix.

## License

Dual licensed under either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE).
