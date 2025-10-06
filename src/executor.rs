#![cfg(feature = "embassy-executor")]

//! Helpers for running `Client` within an `embassy-executor` runtime.

use core::future::Future;

use embassy_executor::Spawner;

use crate::client::Client;
use crate::messages::IncomingMessage;
use crate::transport::{StratumLinkRx, StratumLinkTx};

/// Spawns a background task that continuously pulls messages from the provided [`Client`].
///
/// The `handler` closure is awaited for every incoming message. If `Client::next_message`
/// returns an error (for example because the underlying transport closes), the loop exits
/// silently.
///
/// # Example
/// ```ignore
/// #[embassy_executor::task]
/// async fn client_task(spawner: Spawner, client: Client<'static, Rx, Tx>) {
///     executor::spawn_message_loop(&spawner, client, |message| async move {
///         // process message
///     }).unwrap();
/// }
/// ```
pub fn spawn_message_loop<'buf, RX, TX, H, Fut>(
    spawner: &Spawner,
    mut client: Client<'buf, RX, TX>,
    mut handler: H,
) -> Result<(), embassy_executor::SpawnError>
where
    RX: StratumLinkRx + 'static,
    TX: StratumLinkTx + 'static,
    RX::Error: 'static,
    TX::Error: 'static,
    H: FnMut(IncomingMessage<'_>) -> Fut + 'static,
    Fut: Future<Output = ()> + 'static,
{
    spawner.spawn(async move {
        while let Ok(message) = client.next_message().await {
            handler(message).await;
        }
    })
}
