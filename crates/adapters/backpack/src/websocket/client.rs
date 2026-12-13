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

//! Outer Backpack Exchange WebSocket client managing lifecycle, reconnect, and subscriptions.

use std::{
    fmt,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::Duration,
};

use arc_swap::ArcSwap;
use dashmap::DashMap;
use nautilus_core::string::secret::{SecretString, redact_option};
use nautilus_live::{
    SocketControl,
    task::{TaskJoinOutcome, TaskSlot, finish_task},
};
use nautilus_model::{
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use nautilus_network::{
    ConnectionUrl, Message,
    http::create_standard_nautilus_headers,
    mode::ConnectionMode,
    websocket::{
        EpochMessageHandler, InitialConnectRetryPolicy, TransportBackend, WebSocketClient,
        WebSocketConfig,
    },
};
use parking_lot::RwLock;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{
    common::{
        consts::{
            BACKPACK_DISCONNECT_TIMEOUT, BACKPACK_RECONNECT_BACKOFF_FACTOR,
            BACKPACK_RECONNECT_INITIAL_MS, BACKPACK_RECONNECT_JITTER_MS, BACKPACK_RECONNECT_MAX_MS,
            BACKPACK_WS_HEARTBEAT_INTERVAL_SECS, BACKPACK_WS_HEARTBEAT_TIMEOUT_SECS,
        },
        credential::BackpackCredential,
    },
    signing::BackpackReceiveWindow,
    websocket::{
        error::BackpackWsError,
        handler::{FeedHandler, HandlerCommand},
        messages::BackpackWsMessage,
    },
};

const INITIAL_CONNECT_MAX_ATTEMPTS: NonZeroU32 = NonZeroU32::new(5).unwrap();

/// Outer WebSocket client for both public market data and authenticated private Backpack streams.
pub struct BackpackWebSocketClient {
    url: ConnectionUrl,
    credential: Option<BackpackCredential>,
    window: BackpackReceiveWindow,
    transport_backend: TransportBackend,
    ws_timeout_secs: u64,
    proxy_url: Option<SecretString>,
    connection_mode: Arc<ArcSwap<AtomicU8>>,
    connection_epoch: Arc<ArcSwap<AtomicU64>>,
    signal: Arc<AtomicBool>,
    cmd_tx: Arc<RwLock<mpsc::UnboundedSender<HandlerCommand>>>,
    out_rx: Option<mpsc::UnboundedReceiver<BackpackWsMessage>>,
    instruments_by_symbol: Arc<DashMap<String, InstrumentAny>>,
    funding_intervals_ms: Arc<DashMap<InstrumentId, u64>>,
    task_handle: TaskSlot<()>,
    socket_control: Option<SocketControl>,
}

impl fmt::Debug for BackpackWebSocketClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(BackpackWebSocketClient))
            .field("url", &self.url)
            .field("authenticated", &self.credential.is_some())
            .field("is_active", &self.is_active())
            .field("transport_backend", &self.transport_backend)
            .field("ws_timeout_secs", &self.ws_timeout_secs)
            .field("proxy_url", &redact_option(self.proxy_url.as_ref()))
            .finish_non_exhaustive()
    }
}

impl Clone for BackpackWebSocketClient {
    fn clone(&self) -> Self {
        Self {
            url: self.url.clone(),
            credential: self.credential.clone(),
            window: self.window,
            transport_backend: self.transport_backend,
            ws_timeout_secs: self.ws_timeout_secs,
            proxy_url: self.proxy_url.clone(),
            connection_mode: Arc::clone(&self.connection_mode),
            connection_epoch: Arc::clone(&self.connection_epoch),
            signal: Arc::clone(&self.signal),
            cmd_tx: Arc::clone(&self.cmd_tx),
            out_rx: None,
            instruments_by_symbol: Arc::clone(&self.instruments_by_symbol),
            funding_intervals_ms: Arc::clone(&self.funding_intervals_ms),
            task_handle: TaskSlot::new(),
            socket_control: self.socket_control.clone(),
        }
    }
}

impl BackpackWebSocketClient {
    /// Creates a new disconnected Backpack WebSocket client.
    #[must_use]
    pub fn new(
        url: String,
        credential: Option<BackpackCredential>,
        window: BackpackReceiveWindow,
        transport_backend: TransportBackend,
        ws_timeout_secs: u64,
        proxy_url: Option<SecretString>,
    ) -> Self {
        let (placeholder_tx, _) = mpsc::unbounded_channel();
        Self {
            url: url.into(),
            credential,
            window,
            transport_backend,
            ws_timeout_secs: ws_timeout_secs.max(1),
            proxy_url,
            connection_mode: Arc::new(ArcSwap::new(Arc::new(AtomicU8::new(
                ConnectionMode::Closed as u8,
            )))),
            connection_epoch: Arc::new(ArcSwap::new(Arc::new(AtomicU64::new(0)))),
            signal: Arc::new(AtomicBool::new(false)),
            cmd_tx: Arc::new(RwLock::new(placeholder_tx)),
            out_rx: None,
            instruments_by_symbol: Arc::new(DashMap::new()),
            funding_intervals_ms: Arc::new(DashMap::new()),
            task_handle: TaskSlot::new(),
            socket_control: None,
        }
    }

    /// Attaches a `nautilus-live` [`SocketControl`] handle for availability edges and reconnects.
    #[must_use]
    pub fn with_socket_control(mut self, control: SocketControl) -> Self {
        self.socket_control = Some(control);
        self
    }

    /// Returns `true` when the underlying WebSocket transport is active.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.connection_mode.load().load(Ordering::Relaxed) == ConnectionMode::Active as u8
    }

    /// Caches a single instrument for stream decoding.
    pub fn cache_instrument(&self, instrument: InstrumentAny, funding_interval_ms: Option<u64>) {
        let sym = instrument.raw_symbol().to_string();
        if let Some(ms) = funding_interval_ms {
            self.funding_intervals_ms.insert(instrument.id(), ms);
        }
        self.instruments_by_symbol.insert(sym, instrument);
    }

    /// Replaces the cached instrument set for stream decoding.
    pub fn cache_instruments(
        &self,
        instruments: &[InstrumentAny],
        funding_intervals: &DashMap<InstrumentId, u64>,
    ) {
        self.instruments_by_symbol.clear();
        for inst in instruments {
            let interval = funding_intervals.get(&inst.id()).map(|e| *e);
            self.cache_instrument(inst.clone(), interval);
        }
    }

    /// Synchronously requests shutdown of the underlying feed handler (used by sync `stop`/`dispose`).
    pub fn request_shutdown(&self) {
        self.signal.store(true, Ordering::Release);
        let _ = self.cmd_tx.read().send(HandlerCommand::Disconnect);
        self.connection_mode
            .store(Arc::new(AtomicU8::new(ConnectionMode::Closed as u8)));
    }

    /// Connects the WebSocket transport and spawns the dedicated feed-handler task.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection times out, is cancelled, or fails handshake.
    pub async fn connect(&mut self, cancellation_token: CancellationToken) -> anyhow::Result<()> {
        if self.is_active() {
            return Ok(());
        }

        if self.task_handle.is_some() {
            self.request_shutdown();
            let _ = finish_task(
                &mut self.task_handle,
                BACKPACK_DISCONNECT_TIMEOUT,
                BACKPACK_DISCONNECT_TIMEOUT,
            )
            .await;
        }

        self.signal.store(false, Ordering::Release);

        // Backend-neutral channel directly receiving `nautilus_network::Message` (no tungstenite dep).
        let (raw_tx, raw_rx) = mpsc::unbounded_channel::<(u64, Message)>();
        let epoch_handler: EpochMessageHandler = Arc::new(move |epoch, msg| {
            let _ = raw_tx.send((epoch, msg));
        });

        let cfg = WebSocketConfig {
            url: self.url.expose().to_owned(),
            headers: create_standard_nautilus_headers(),
            heartbeat_interval_secs: Some(BACKPACK_WS_HEARTBEAT_INTERVAL_SECS),
            heartbeat_payload: None,
            connect_timeout_ms: Some(self.ws_timeout_secs.saturating_mul(1_000).max(1)),
            reconnect_delay_initial_ms: Some(BACKPACK_RECONNECT_INITIAL_MS),
            reconnect_delay_max_ms: Some(BACKPACK_RECONNECT_MAX_MS),
            reconnect_backoff_factor: Some(BACKPACK_RECONNECT_BACKOFF_FACTOR),
            reconnect_jitter_ms: Some(BACKPACK_RECONNECT_JITTER_MS),
            reconnect_max_attempts: None,
            heartbeat_timeout_secs: Some(BACKPACK_WS_HEARTBEAT_TIMEOUT_SECS),
            idle_timeout_ms: None,
            writer_capacity: None,
            backend: self.transport_backend,
            proxy_url: self
                .proxy_url
                .as_ref()
                .map(|v| v.expose_secret().to_owned()),
            max_message_size_bytes: None,
            max_frame_size_bytes: None,
        };

        let retry_policy = InitialConnectRetryPolicy {
            max_attempts: INITIAL_CONNECT_MAX_ATTEMPTS,
            delay_initial: Duration::from_millis(500),
            delay_max: Duration::from_secs(5),
            backoff_factor: 2.0,
            jitter_ms: 250,
        };

        let connect_fut = WebSocketClient::epoch_builder()
            .config(cfg)
            .epoch_handler(epoch_handler)
            .initial_connect_retry_policy(retry_policy)
            .cancellation_token(cancellation_token.clone())
            .maybe_state_sink(self.socket_control.as_ref().map(SocketControl::sink))
            .connect();

        let client = match tokio::time::timeout(
            Duration::from_secs(self.ws_timeout_secs),
            connect_fut,
        )
        .await
        {
            Ok(res) => res?,
            Err(_) => anyhow::bail!(
                "Backpack WebSocket connect timed out after {}s",
                self.ws_timeout_secs
            ),
        };

        if cancellation_token.is_cancelled() {
            client.disconnect().await;
            anyhow::bail!("Backpack WebSocket connect cancelled");
        }

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (out_tx, out_rx) = mpsc::unbounded_channel();

        let mode_atomic = client.connection_mode_atomic();
        let epoch_atomic = client.connection_epoch_atomic();
        let reconnect_handle = client.reconnect_handle();

        if let Some(ref control) = self.socket_control {
            control.register(move || reconnect_handle.request_reconnect());
        }

        cmd_tx
            .send(HandlerCommand::SetClient(client))
            .map_err(|e| anyhow::anyhow!("failed to queue Backpack WS client: {e}"))?;

        let handler = FeedHandler::new(
            Arc::clone(&self.signal),
            cmd_rx,
            raw_rx,
            out_tx,
            self.credential.clone(),
            self.window,
            Duration::from_secs(self.ws_timeout_secs),
            Arc::clone(&self.instruments_by_symbol),
            Arc::clone(&self.funding_intervals_ms),
        );

        self.task_handle
            .spawn(handler.run())
            .map_err(|e| anyhow::anyhow!("failed to spawn Backpack WS handler: {e}"))?;

        {
            let mut tx = self.cmd_tx.write();
            *tx = cmd_tx;
            self.connection_mode.store(mode_atomic);
            self.connection_epoch.store(epoch_atomic);
        }
        self.out_rx = Some(out_rx);

        log::info!("Backpack WebSocket connected: {}", self.url.origin());
        Ok(())
    }

    /// Takes ownership of the decoded inbound message receiver.
    pub fn take_receiver(&mut self) -> Option<mpsc::UnboundedReceiver<BackpackWsMessage>> {
        self.out_rx.take()
    }

    /// Subscribes to one or more Backpack stream topics and awaits the venue control ACK.
    ///
    /// # Errors
    ///
    /// Returns an error if the handler channel is closed, the ACK times out, or the venue
    /// rejects the subscription.
    pub async fn subscribe(&self, topics: Vec<String>) -> Result<(), BackpackWsError> {
        if topics.is_empty() {
            return Ok(());
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        {
            let tx = self.cmd_tx.read();
            tx.send(HandlerCommand::Subscribe {
                topics,
                ack: ack_tx,
            })
            .map_err(|e| BackpackWsError::Client(format!("WS handler channel closed: {e}")))?;
        }
        match tokio::time::timeout(
            Duration::from_secs(self.ws_timeout_secs.saturating_add(1)),
            ack_rx,
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(BackpackWsError::Client(
                "WS handler dropped before subscribe ACK".to_string(),
            )),
            Err(_) => Err(BackpackWsError::Timeout(format!(
                "WS subscribe ACK timed out after {}s",
                self.ws_timeout_secs
            ))),
        }
    }

    /// Unsubscribes from one or more Backpack stream topics and awaits the venue control ACK.
    ///
    /// # Errors
    ///
    /// Returns an error if the handler channel is closed, the ACK times out, or the venue
    /// rejects the unsubscription.
    pub async fn unsubscribe(&self, topics: Vec<String>) -> Result<(), BackpackWsError> {
        if topics.is_empty() {
            return Ok(());
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        {
            let tx = self.cmd_tx.read();
            tx.send(HandlerCommand::Unsubscribe {
                topics,
                ack: ack_tx,
            })
            .map_err(|e| BackpackWsError::Client(format!("WS handler channel closed: {e}")))?;
        }
        match tokio::time::timeout(
            Duration::from_secs(self.ws_timeout_secs.saturating_add(1)),
            ack_rx,
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(BackpackWsError::Client(
                "WS handler dropped before unsubscribe ACK".to_string(),
            )),
            Err(_) => Err(BackpackWsError::Timeout(format!(
                "WS unsubscribe ACK timed out after {}s",
                self.ws_timeout_secs
            ))),
        }
    }

    /// Gracefully disconnects the WebSocket transport and awaits handler termination.
    pub async fn disconnect(&mut self) {
        self.request_shutdown();
        if let Some(outcome) = finish_task(
            &mut self.task_handle,
            BACKPACK_DISCONNECT_TIMEOUT,
            BACKPACK_DISCONNECT_TIMEOUT,
        )
        .await
            && !matches!(outcome, TaskJoinOutcome::Completed(()))
        {
            log::warn!("Backpack WS handler shutdown finished with outcome: {outcome:?}");
        }
        self.out_rx = None;
    }
}
