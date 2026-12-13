// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Bounded, reconnecting Arcus WebSocket client built on `nautilus-network::websocket::WebSocketClient`.

use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use nautilus_common::live::dst::task::{self, JoinHandle};
use nautilus_network::{
    RECONNECTED, SocketState, SocketStateSink,
    transport::Message,
    websocket::{
        TransportBackend, WebSocketClient, WebSocketConfig,
        types::{EpochMessageHandler, EpochPingHandler},
    },
};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;

use crate::{
    common::credential::validate_address,
    websocket::messages::{
        ArcusWsEvent, same_subscription, subscription_identity, validate_subscription,
    },
};

const CONNECT_TIMEOUT_MS: u64 = 10_000;
const RECONNECT_DELAY_INITIAL_MS: u64 = 1_500;
const RECONNECT_DELAY_MAX_MS: u64 = 30_000;
const RECONNECT_BACKOFF_FACTOR: f64 = 2.0;
const RECONNECT_JITTER_MS: u64 = 100;
const PING_CHANNEL_CAPACITY: usize = 16;

#[derive(Debug)]
struct SharedState {
    health: Arc<AtomicBool>,
    connected: Arc<AtomicBool>,
    epoch: Arc<AtomicU64>,
    // Tracks the highest transport epoch invalidated; `u64::MAX` means none invalidated yet.
    invalidated_transport_epoch: AtomicU64,
}

impl SharedState {
    fn new() -> Self {
        Self {
            health: Arc::new(AtomicBool::new(false)),
            connected: Arc::new(AtomicBool::new(true)),
            epoch: Arc::new(AtomicU64::new(1)),
            invalidated_transport_epoch: AtomicU64::new(u64::MAX),
        }
    }

    /// Marks `transport_epoch` invalidated at most once, synchronously clearing health/connected
    /// and advancing the consumer-facing generation before stale queued events can be drained.
    /// Stale epochs that have already been invalidated return `false` without mutating state.
    fn invalidate(&self, transport_epoch: u64) -> bool {
        let mut current = self.invalidated_transport_epoch.load(Ordering::Acquire);
        loop {
            if current != u64::MAX && current >= transport_epoch {
                return false;
            }
            match self.invalidated_transport_epoch.compare_exchange_weak(
                current,
                transport_epoch,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.health.store(false, Ordering::Release);
                    self.connected.store(false, Ordering::Release);
                    self.epoch.fetch_add(1, Ordering::AcqRel);
                    return true;
                }
                Err(actual) => current = actual,
            }
        }
    }

    fn is_invalidated(&self, transport_epoch: u64) -> bool {
        let current = self.invalidated_transport_epoch.load(Ordering::Acquire);
        current != u64::MAX && current >= transport_epoch
    }
}

#[derive(Debug)]
enum Command {
    Subscribe(Value),
    Unsubscribe(Value),
}

#[derive(Debug)]
enum LifecycleSignal {
    Disconnected(u64),
    Overflow(u64),
    Reconnected(u64),
}

/// Owns one `nautilus-network` WebSocket client and bounded command/event queues.
#[derive(Debug)]
pub struct ArcusWebSocketClient {
    commands: mpsc::Sender<Command>,
    reconnect_notify: Arc<Notify>,
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
    shared: Arc<SharedState>,
    transport_epoch: Arc<AtomicU64>,
}

impl ArcusWebSocketClient {
    /// Connects to Arcus using `nautilus-network` and starts the subscription worker.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid limits or a failed initial handshake.
    pub async fn connect(
        url: String,
        queue_capacity: usize,
        idle_timeout: Duration,
    ) -> anyhow::Result<(Self, mpsc::Receiver<ArcusWsEvent>)> {
        Self::connect_with_minimum(url, queue_capacity, idle_timeout, 1).await
    }

    async fn connect_with_minimum(
        url: String,
        queue_capacity: usize,
        idle_timeout: Duration,
        minimum_subscriptions: usize,
    ) -> anyhow::Result<(Self, mpsc::Receiver<ArcusWsEvent>)> {
        anyhow::ensure!(queue_capacity > 0, "Arcus queue capacity must be positive");
        anyhow::ensure!(
            !idle_timeout.is_zero(),
            "Arcus idle timeout must be positive"
        );

        let config = build_ws_config(url, idle_timeout)?;
        let shared = Arc::new(SharedState::new());
        let (commands, command_rx) = mpsc::channel(queue_capacity);
        let (event_tx, events) = mpsc::channel(queue_capacity);
        let (inbound_tx, inbound_rx) = mpsc::channel::<(u64, Message)>(queue_capacity);
        let (ping_tx, ping_rx) = mpsc::channel::<(u64, Vec<u8>)>(PING_CHANNEL_CAPACITY);
        let (lifecycle_tx, lifecycle_rx) = mpsc::unbounded_channel::<LifecycleSignal>();

        let ws_epoch_cell: Arc<OnceLock<Arc<AtomicU64>>> = Arc::new(OnceLock::new());
        let reconnect_notify = Arc::new(Notify::new());

        let state_sink = {
            let shared = Arc::clone(&shared);
            let ws_epoch_cell = Arc::clone(&ws_epoch_cell);
            let lifecycle_tx = lifecycle_tx.clone();
            SocketStateSink::new(move |state| {
                if state == SocketState::Disconnected {
                    let transport_epoch = ws_epoch_cell
                        .get()
                        .map_or(0, |epoch| epoch.load(Ordering::Acquire));
                    shared.invalidate(transport_epoch);
                    let _ = lifecycle_tx.send(LifecycleSignal::Disconnected(transport_epoch));
                }
            })
        };

        let epoch_handler: EpochMessageHandler = {
            let shared = Arc::clone(&shared);
            let lifecycle_tx = lifecycle_tx.clone();
            Arc::new(move |transport_epoch: u64, msg: Message| {
                if msg.as_text() == Some(RECONNECTED) {
                    let _ = lifecycle_tx.send(LifecycleSignal::Reconnected(transport_epoch));
                    return;
                }

                if shared.is_invalidated(transport_epoch) {
                    return;
                }

                if inbound_tx.try_send((transport_epoch, msg)).is_err() {
                    shared.invalidate(transport_epoch);
                    let _ = lifecycle_tx.send(LifecycleSignal::Overflow(transport_epoch));
                }
            })
        };

        let epoch_ping_handler: EpochPingHandler = Arc::new(move |transport_epoch, payload| {
            let _ = ping_tx.try_send((transport_epoch, payload));
        });

        let ws = WebSocketClient::epoch_builder()
            .config(config)
            .epoch_handler(epoch_handler)
            .epoch_ping_handler(epoch_ping_handler)
            .state_sink(state_sink)
            .connect()
            .await
            .context("Arcus WebSocket connect failed")?;

        let transport_epoch = ws.connection_epoch_atomic();
        let _ = ws_epoch_cell.set(Arc::clone(&transport_epoch));

        let cancel = CancellationToken::new();
        let task = task::spawn(run_worker(
            ws,
            command_rx,
            Arc::clone(&reconnect_notify),
            inbound_rx,
            ping_rx,
            lifecycle_rx,
            event_tx,
            cancel.clone(),
            Arc::clone(&shared),
            minimum_subscriptions,
        ));

        Ok((
            Self {
                commands,
                reconnect_notify,
                cancel,
                task: Some(task),
                shared,
                transport_epoch,
            },
            events,
        ))
    }

    /// Enqueues a subscription without waiting for queue space.
    ///
    /// # Errors
    ///
    /// Returns an error if the queue is full or closed, or the subscription is invalid.
    pub fn try_subscribe(&self, subscription: Value) -> anyhow::Result<()> {
        validate_subscription(&subscription)?;
        self.commands
            .try_send(Command::Subscribe(subscription))
            .context("Arcus command queue unavailable")
    }

    /// Enqueues removal of a subscription without waiting for queue space.
    ///
    /// # Errors
    ///
    /// Returns an error if the queue is full or closed, or the subscription is invalid.
    pub fn try_unsubscribe(&self, subscription: Value) -> anyhow::Result<()> {
        validate_subscription(&subscription)?;
        self.commands
            .try_send(Command::Unsubscribe(subscription))
            .context("Arcus command queue unavailable")
    }

    /// Enqueues a subscription, waiting for bounded queue space.
    ///
    /// # Errors
    ///
    /// Returns an error if the transport is closed or the subscription is invalid.
    pub async fn subscribe(&self, subscription: Value) -> anyhow::Result<()> {
        validate_subscription(&subscription)?;
        self.commands
            .send(Command::Subscribe(subscription))
            .await
            .context("Arcus transport closed")
    }

    /// Enqueues removal of a subscription.
    ///
    /// # Errors
    ///
    /// Returns an error if the transport is closed or the subscription is invalid.
    pub async fn unsubscribe(&self, subscription: Value) -> anyhow::Result<()> {
        validate_subscription(&subscription)?;
        self.commands
            .send(Command::Unsubscribe(subscription))
            .await
            .context("Arcus transport closed")
    }

    /// Requests a fresh connection and fresh snapshots for every subscription.
    ///
    /// Uses an independent coalescing signal so a full subscription command queue
    /// cannot block recovery.
    ///
    /// # Errors
    ///
    /// Returns an error if the transport worker has stopped.
    pub fn reconnect(&self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.is_closed(), "Arcus WebSocket worker is closed");
        let current_transport_epoch = self.transport_epoch.load(Ordering::Acquire);
        self.shared.invalidate(current_transport_epoch);
        self.reconnect_notify.notify_one();
        Ok(())
    }

    /// Returns whether the background worker has exited or been cancelled.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.cancel.is_cancelled() || self.commands.is_closed()
    }

    /// Returns the synchronous stream readiness flag.
    #[must_use]
    pub fn health(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shared.health)
    }

    /// Returns the connection generation, advanced before any stale events can be drained.
    #[must_use]
    pub fn epoch(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.shared.epoch)
    }

    /// Returns the transport connection flag, cleared synchronously on failure.
    #[must_use]
    pub fn connected(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shared.connected)
    }

    /// Cancels the worker without waiting for it.
    pub fn abort(&self) {
        self.shared.health.store(false, Ordering::Release);
        self.shared.connected.store(false, Ordering::Release);
        self.shared.epoch.fetch_add(1, Ordering::AcqRel);
        self.cancel.cancel();

        if let Some(task) = &self.task {
            task.abort();
        }
    }

    /// Cancels and joins the worker.
    pub async fn close(&mut self) {
        self.shared.health.store(false, Ordering::Release);
        self.shared.connected.store(false, Ordering::Release);
        self.shared.epoch.fetch_add(1, Ordering::AcqRel);
        self.cancel.cancel();

        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for ArcusWebSocketClient {
    fn drop(&mut self) {
        self.abort();
    }
}

/// Account subscriptions are public reads; writes are signed independently.
#[derive(Debug)]
pub struct ArcusPrivateStream(ArcusWebSocketClient);

impl ArcusPrivateStream {
    /// Connects and subscribes to the selected account's reconciliation channels.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid account identity or a failed handshake.
    pub async fn connect(
        url: String,
        address: &str,
        subaccount: u8,
        queue_capacity: usize,
        idle_timeout: Duration,
    ) -> anyhow::Result<(Self, mpsc::Receiver<ArcusWsEvent>)> {
        anyhow::ensure!(
            queue_capacity >= 8,
            "Arcus private stream queue capacity must be at least eight"
        );
        validate_address(address, subaccount)?;
        let (socket, events) =
            ArcusWebSocketClient::connect_with_minimum(url, queue_capacity, idle_timeout, 4)
                .await?;

        for channel in ["account", "orders", "positions", "userFills"] {
            socket
                .subscribe(json!({
                    "type": "subscribe",
                    "channel": channel,
                    "id": address.to_ascii_lowercase(),
                    "accountIndex": subaccount,
                }))
                .await?;
        }
        Ok((Self(socket), events))
    }

    /// Returns readiness, cleared immediately on a broken stream.
    #[must_use]
    pub fn health(&self) -> Arc<AtomicBool> {
        self.0.health()
    }

    /// Returns the generation for rejecting events from an ended connection.
    #[must_use]
    pub fn epoch(&self) -> Arc<AtomicU64> {
        self.0.epoch()
    }

    /// Returns the physical connection flag.
    #[must_use]
    pub fn connected(&self) -> Arc<AtomicBool> {
        self.0.connected()
    }

    /// Cancels the worker immediately.
    pub fn abort(&self) {
        self.0.abort();
    }

    /// Cancels and joins the worker.
    pub async fn close(&mut self) {
        self.0.close().await;
    }
}

fn build_ws_config(url: String, idle_timeout: Duration) -> anyhow::Result<WebSocketConfig> {
    let builder = WebSocketConfig::builder()
        .url(url)
        .backend(TransportBackend::Sockudo)
        .connect_timeout_ms(CONNECT_TIMEOUT_MS)
        .reconnect_delay_initial_ms(RECONNECT_DELAY_INITIAL_MS)
        .reconnect_delay_max_ms(RECONNECT_DELAY_MAX_MS)
        .reconnect_backoff_factor(RECONNECT_BACKOFF_FACTOR)
        .reconnect_jitter_ms(RECONNECT_JITTER_MS);

    let config = if idle_timeout >= Duration::from_secs(2) {
        let timeout_secs = idle_timeout.as_secs();
        let interval_secs = (timeout_secs / 3).clamp(1, 15).min(timeout_secs - 1);
        builder
            .heartbeat_interval_secs(interval_secs)
            .heartbeat_timeout_secs(timeout_secs)
            .build()?
    } else {
        let idle_ms = u64::try_from(idle_timeout.as_millis()).unwrap_or(1).max(1);
        builder.idle_timeout_ms(idle_ms).build()?
    };

    Ok(config)
}

async fn emit(
    events: &mpsc::Sender<ArcusWsEvent>,
    cancel: &CancellationToken,
    event: ArcusWsEvent,
) -> bool {
    tokio::select! {
        biased;
        () = cancel.cancelled() => false,
        result = events.send(event) => result.is_ok(),
    }
}

async fn send_subscription_frame(
    ws: &WebSocketClient,
    mut subscription: Value,
    kind: &str,
    transport_epoch: u64,
) -> anyhow::Result<()> {
    subscription["type"] = kind.into();
    ws.send_text_on_connection(subscription.to_string(), None, transport_epoch)
        .await
        .map_err(|e| anyhow::anyhow!("Arcus WebSocket {kind} send failed: {e}"))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Worker coordinates independent transport, command, ping, and lifecycle channels"
)]
async fn run_worker(
    ws: WebSocketClient,
    mut commands: mpsc::Receiver<Command>,
    reconnect_notify: Arc<Notify>,
    mut inbound_rx: mpsc::Receiver<(u64, Message)>,
    mut ping_rx: mpsc::Receiver<(u64, Vec<u8>)>,
    mut lifecycle_rx: mpsc::UnboundedReceiver<LifecycleSignal>,
    events: mpsc::Sender<ArcusWsEvent>,
    cancel: CancellationToken,
    shared: Arc<SharedState>,
    minimum_subscriptions: usize,
) {
    let mut subscriptions = Vec::<Value>::new();
    let mut acknowledged = Vec::<Value>::new();
    let mut active_transport_epoch: u64 = 0;
    let mut session_epoch: u64 = shared.epoch.load(Ordering::Acquire);
    let mut disconnected_emitted_for: Option<u64> = None;
    let mut deferred_inbound: Option<(u64, Message)> = None;

    // `WebSocketClient::epoch_builder` does not emit `RECONNECTED` for initial epoch 0.
    if !shared.is_invalidated(0) {
        shared.connected.store(true, Ordering::Release);
        if !emit(&events, &cancel, ArcusWsEvent::Connected).await {
            shutdown_ws(ws).await;
            return;
        }
    }

    loop {
        if deferred_inbound
            .as_ref()
            .is_some_and(|(msg_epoch, _)| *msg_epoch <= active_transport_epoch)
        {
            if let Some((msg_epoch, msg)) = deferred_inbound.take()
                && msg_epoch == active_transport_epoch
                && !shared.is_invalidated(msg_epoch)
                && let Err(e) = handle_inbound_message(
                    &msg,
                    session_epoch,
                    minimum_subscriptions,
                    &subscriptions,
                    &mut acknowledged,
                    &shared,
                    &events,
                )
            {
                log::warn!("Arcus WebSocket reconnecting: {e}");
                if !trigger_reconnect(
                    &ws,
                    &shared,
                    active_transport_epoch,
                    &mut acknowledged,
                    &mut disconnected_emitted_for,
                    &events,
                    &cancel,
                )
                .await
                {
                    break;
                }
            }
            continue;
        }

        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            signal = lifecycle_rx.recv() => {
                let Some(signal) = signal else { break; };
                match signal {
                    LifecycleSignal::Disconnected(old_epoch) | LifecycleSignal::Overflow(old_epoch) => {
                        if old_epoch < active_transport_epoch {
                            continue;
                        }
                        shared.invalidate(old_epoch);
                        if matches!(signal, LifecycleSignal::Overflow(_))
                            && ws.connection_epoch_atomic().load(Ordering::Acquire) == old_epoch
                        {
                            let _ = ws.request_reconnect();
                        }
                        acknowledged.clear();
                        if disconnected_emitted_for != Some(old_epoch) {
                            disconnected_emitted_for = Some(old_epoch);
                            if !emit(&events, &cancel, ArcusWsEvent::Disconnected).await {
                                break;
                            }
                        }
                        if deferred_inbound
                            .as_ref()
                            .is_some_and(|(epoch, _)| *epoch <= old_epoch)
                        {
                            deferred_inbound = None;
                        }
                        if deferred_inbound.is_none() {
                            deferred_inbound = drain_stale_inbound(&mut inbound_rx, old_epoch);
                        }
                    }
                    LifecycleSignal::Reconnected(new_epoch) => {
                        if new_epoch <= active_transport_epoch {
                            continue;
                        }
                        if disconnected_emitted_for.is_none_or(|e| e < active_transport_epoch) {
                            disconnected_emitted_for = Some(active_transport_epoch);
                            if !emit(&events, &cancel, ArcusWsEvent::Disconnected).await {
                                break;
                            }
                        }
                        active_transport_epoch = new_epoch;
                        acknowledged.clear();
                        shared.health.store(false, Ordering::Release);

                        if shared.is_invalidated(new_epoch) {
                            continue;
                        }
                        session_epoch = shared.epoch.load(Ordering::Acquire);
                        shared.connected.store(true, Ordering::Release);
                        if !emit(&events, &cancel, ArcusWsEvent::Connected).await {
                            break;
                        }

                        for subscription in &subscriptions {
                            if let Err(e) = send_subscription_frame(
                                &ws,
                                subscription.clone(),
                                "subscribe",
                                new_epoch,
                            )
                            .await
                            {
                                log::warn!("Arcus WebSocket replay failed: {e}");
                                trigger_reconnect(
                                    &ws,
                                    &shared,
                                    new_epoch,
                                    &mut acknowledged,
                                    &mut disconnected_emitted_for,
                                    &events,
                                    &cancel,
                                )
                                .await;
                                break;
                            }
                        }
                    }
                }
            }
            () = reconnect_notify.notified() => {
                if !trigger_reconnect(
                    &ws,
                    &shared,
                    active_transport_epoch,
                    &mut acknowledged,
                    &mut disconnected_emitted_for,
                    &events,
                    &cancel,
                )
                .await
                {
                    break;
                }
            }
            command = commands.recv() => {
                match command {
                    None => break,
                    Some(Command::Subscribe(value)) => {
                        let key = subscription_identity(value);
                        if subscriptions.iter().any(|existing| same_subscription(existing, &key)) {
                            continue;
                        }
                        shared.health.store(false, Ordering::Release);
                        subscriptions.push(key.clone());

                        if !shared.is_invalidated(active_transport_epoch)
                            && let Err(e) = send_subscription_frame(
                                &ws,
                                key,
                                "subscribe",
                                active_transport_epoch,
                            )
                            .await
                        {
                            log::warn!("Arcus WebSocket subscribe failed: {e}");
                            if !trigger_reconnect(
                                &ws,
                                &shared,
                                active_transport_epoch,
                                &mut acknowledged,
                                &mut disconnected_emitted_for,
                                &events,
                                &cancel,
                            )
                            .await
                            {
                                break;
                            }
                        }
                    }
                    Some(Command::Unsubscribe(value)) => {
                        let key = subscription_identity(value);
                        subscriptions.retain(|existing| !same_subscription(existing, &key));
                        acknowledged.retain(|existing| !same_subscription(existing, &key));

                        if !shared.is_invalidated(active_transport_epoch)
                            && let Err(e) = send_subscription_frame(
                                &ws,
                                key,
                                "unsubscribe",
                                active_transport_epoch,
                            )
                            .await
                        {
                            log::warn!("Arcus WebSocket unsubscribe failed: {e}");
                            if !trigger_reconnect(
                                &ws,
                                &shared,
                                active_transport_epoch,
                                &mut acknowledged,
                                &mut disconnected_emitted_for,
                                &events,
                                &cancel,
                            )
                            .await
                            {
                                break;
                            }
                        }
                    }
                }
            }
            ping = ping_rx.recv() => {
                if let Some((epoch, payload)) = ping {
                    let _ = ws.send_pong_on_connection(payload, epoch).await;
                }
            }
            inbound = inbound_rx.recv() => {
                let Some((msg_epoch, msg)) = inbound else { break; };
                if msg_epoch != active_transport_epoch || shared.is_invalidated(msg_epoch) {
                    continue;
                }

                let frame_result = handle_inbound_message(
                    &msg,
                    session_epoch,
                    minimum_subscriptions,
                    &subscriptions,
                    &mut acknowledged,
                    &shared,
                    &events,
                );

                if let Err(e) = frame_result {
                    log::warn!("Arcus WebSocket reconnecting: {e}");
                    if !trigger_reconnect(
                        &ws,
                        &shared,
                        active_transport_epoch,
                        &mut acknowledged,
                        &mut disconnected_emitted_for,
                        &events,
                        &cancel,
                    )
                    .await
                    {
                        break;
                    }
                }
            }
        }
    }

    shutdown_ws(ws).await;
}

fn handle_inbound_message(
    msg: &Message,
    session_epoch: u64,
    minimum_subscriptions: usize,
    subscriptions: &[Value],
    acknowledged: &mut Vec<Value>,
    shared: &SharedState,
    events: &mpsc::Sender<ArcusWsEvent>,
) -> anyhow::Result<()> {
    let text = match msg {
        Message::Text(_) => msg
            .as_text()
            .context("Invalid UTF-8 in Arcus WebSocket text frame")?,
        Message::Pong(_) => return Ok(()),
        Message::Close(_) => anyhow::bail!("Arcus socket closed"),
        _ => anyhow::bail!("Unsupported Arcus WebSocket frame"),
    };

    let value = serde_json::from_str::<Value>(text).context("Invalid Arcus WebSocket JSON")?;

    if value["type"] == "error" {
        shared.health.store(false, Ordering::Release);
        anyhow::bail!("Arcus rejected a WebSocket subscription");
    }

    if matches!(value["type"].as_str(), Some("subscribed" | "degraded")) {
        for subscription in subscriptions {
            if same_subscription(subscription, &value) {
                acknowledged.retain(|item| item != subscription);

                if value["type"] == "subscribed" {
                    acknowledged.push(subscription.clone());
                }
            }
        }
        let ready = subscriptions.len() >= minimum_subscriptions
            && subscriptions.iter().all(|key| acknowledged.contains(key));
        let was_ready = shared.health.swap(ready, Ordering::AcqRel);

        if ready && !was_ready {
            events
                .try_send(ArcusWsEvent::Ready)
                .context("Arcus event queue overflow or closed")?;
        }
    }

    events
        .try_send(ArcusWsEvent::Message {
            epoch: session_epoch,
            value,
        })
        .context("Arcus event queue overflow or closed")
}

async fn trigger_reconnect(
    ws: &WebSocketClient,
    shared: &SharedState,
    transport_epoch: u64,
    acknowledged: &mut Vec<Value>,
    disconnected_emitted_for: &mut Option<u64>,
    events: &mpsc::Sender<ArcusWsEvent>,
    cancel: &CancellationToken,
) -> bool {
    shared.invalidate(transport_epoch);
    acknowledged.clear();
    let _ = ws.request_reconnect();

    if *disconnected_emitted_for != Some(transport_epoch) {
        *disconnected_emitted_for = Some(transport_epoch);
        return emit(events, cancel, ArcusWsEvent::Disconnected).await;
    }
    true
}

fn drain_stale_inbound(
    inbound_rx: &mut mpsc::Receiver<(u64, Message)>,
    max_stale_epoch: u64,
) -> Option<(u64, Message)> {
    while let Ok((epoch, msg)) = inbound_rx.try_recv() {
        if epoch > max_stale_epoch {
            return Some((epoch, msg));
        }
    }
    None
}

async fn shutdown_ws(ws: WebSocketClient) {
    if ws.is_active() {
        let _ = ws.send_close_message().await;
        ws.disconnect().await;
    }
}
