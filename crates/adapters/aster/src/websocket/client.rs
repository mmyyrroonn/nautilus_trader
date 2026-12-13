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

//! Public market-data WebSocket client for Aster DEX built on `nautilus-network`.

use std::{
    collections::BTreeSet,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use nautilus_core::string::secret::REDACTED;
use nautilus_network::{
    RECONNECTED,
    ratelimiter::quota::Quota,
    transport::Message,
    websocket::{TransportBackend, WebSocketClient, WebSocketConfig},
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use ustr::Ustr;

use crate::websocket::{
    error::{AsterWsError, AsterWsResult},
    messages::{AsterMarketWsMessage, AsterWsControlRequest, decode_market_ws_frame},
};

const WS_CONTROL_RATE_PER_SEC: u32 = 4;
const WS_CONTROL_RATE_KEY: &str = "aster_ws_control";
const WS_SUBSCRIBE_BATCH_SIZE: usize = 32;

/// Public market-data WebSocket client for Aster USD-M streams.
///
/// Uses `nautilus-network`'s `WebSocketClient` in handler mode (defaulting to `sockudo-ws`),
/// tracks active stream subscriptions across automatic reconnects, and delivers decoded
/// [`AsterMarketWsMessage`] items over an unbounded channel.
#[derive(Clone)]
pub struct AsterMarketWsClient {
    url: String,
    proxy_url: Option<String>,
    heartbeat_secs: u64,
    connect_timeout_secs: u64,
    transport_backend: TransportBackend,
    inner: Arc<Mutex<Option<Arc<WebSocketClient>>>>,
    subscriptions: Arc<Mutex<BTreeSet<String>>>,
    next_id: Arc<AtomicU64>,
    is_connected: Arc<AtomicBool>,
    reader_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl std::fmt::Debug for AsterMarketWsClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(AsterMarketWsClient))
            .field("url", &self.url)
            .field("proxy_url", &self.proxy_url.as_ref().map(|_| REDACTED))
            .field("heartbeat_secs", &self.heartbeat_secs)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("transport_backend", &self.transport_backend)
            .field("is_connected", &self.is_connected())
            .field("subscription_count", &self.subscriptions.lock().len())
            .finish()
    }
}

impl AsterMarketWsClient {
    /// Creates a new [`AsterMarketWsClient`].
    #[must_use]
    pub fn new(
        url: &str,
        proxy_url: Option<String>,
        heartbeat_secs: u64,
        connect_timeout_secs: u64,
        transport_backend: TransportBackend,
    ) -> Self {
        Self {
            url: url.trim_end_matches('/').to_string(),
            proxy_url,
            heartbeat_secs,
            connect_timeout_secs,
            transport_backend,
            inner: Arc::new(Mutex::new(None)),
            subscriptions: Arc::new(Mutex::new(BTreeSet::new())),
            next_id: Arc::new(AtomicU64::new(1)),
            is_connected: Arc::new(AtomicBool::new(false)),
            reader_task: Arc::new(Mutex::new(None)),
        }
    }

    /// Returns whether the client currently holds an active WebSocket connection.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.is_connected.load(Ordering::Acquire)
            && self.inner.lock().as_ref().is_some_and(|c| c.is_active())
    }

    /// Connects to Aster's market-data WebSocket and returns a receiver of decoded messages.
    ///
    /// # Errors
    ///
    /// Returns an error if the WebSocket handshake fails.
    pub async fn connect(&self) -> AsterWsResult<mpsc::UnboundedReceiver<AsterMarketWsMessage>> {
        self.disconnect().await;

        let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<Message>();
        let (out_tx, out_rx) = mpsc::unbounded_channel::<AsterMarketWsMessage>();

        let handler = Arc::new(move |msg: Message| {
            let _ = raw_tx.send(msg);
        });

        let heartbeat = (self.heartbeat_secs > 0).then_some(self.heartbeat_secs);
        let config = WebSocketConfig {
            url: self.url.clone(),
            headers: Vec::new(),
            heartbeat_interval_secs: heartbeat,
            heartbeat_payload: None,
            connect_timeout_ms: Some(self.connect_timeout_secs.max(1).saturating_mul(1_000)),
            reconnect_delay_initial_ms: Some(1_000),
            reconnect_delay_max_ms: Some(30_000),
            reconnect_backoff_factor: Some(2.0),
            reconnect_jitter_ms: Some(250),
            reconnect_max_attempts: None,
            heartbeat_timeout_secs: heartbeat.map(|s| s.saturating_mul(3)),
            idle_timeout_ms: None,
            writer_capacity: None,
            backend: self.transport_backend,
            proxy_url: self.proxy_url.clone(),
            max_message_size_bytes: None,
            max_frame_size_bytes: None,
        };

        let per_sec = NonZeroU32::new(WS_CONTROL_RATE_PER_SEC)
            .ok_or_else(|| AsterWsError::Transport("invalid WS control rate limit".to_string()))?;
        let quota = Quota::per_second(per_sec)
            .ok_or_else(|| AsterWsError::Transport("invalid WS control quota".to_string()))?;

        let client = WebSocketClient::builder()
            .config(config)
            .message_handler(handler)
            .default_quota(quota)
            .connect()
            .await
            .map_err(|e| AsterWsError::Transport(e.to_string()))?;

        let client = Arc::new(client);
        *self.inner.lock() = Some(Arc::clone(&client));
        self.is_connected.store(true, Ordering::Release);

        // Replay any previously registered streams on initial connect.
        let initial_streams: Vec<String> = self.subscriptions.lock().iter().cloned().collect();
        if !initial_streams.is_empty()
            && let Err(e) =
                Self::send_control(&client, &self.next_id, "SUBSCRIBE", &initial_streams).await
        {
            log::warn!("Aster initial stream subscribe failed: {e}");
        }

        let inner_ref = Arc::clone(&self.inner);
        let subs_ref = Arc::clone(&self.subscriptions);
        let next_id_ref = Arc::clone(&self.next_id);

        let handle = tokio::spawn(async move {
            while let Some(msg) = raw_rx.recv().await {
                let text = match &msg {
                    Message::Text(_) => msg.as_text(),
                    Message::Binary(bytes) => std::str::from_utf8(bytes).ok(),
                    Message::Ping(_) | Message::Pong(_) | Message::Close(_) => continue,
                };
                let Some(text) = text else {
                    continue;
                };

                if text == RECONNECTED {
                    log::info!("Aster market WebSocket reconnected; re-subscribing active streams");
                    let active: Vec<String> = subs_ref.lock().iter().cloned().collect();
                    let ws_opt = inner_ref.lock().clone();
                    if let Some(ws) = ws_opt
                        && !active.is_empty()
                        && let Err(e) =
                            Self::send_control(&ws, &next_id_ref, "SUBSCRIBE", &active).await
                    {
                        log::error!("Aster reconnect re-subscribe failed: {e}");
                    }
                    if out_tx.send(AsterMarketWsMessage::Reconnected).is_err() {
                        break;
                    }
                    continue;
                }

                match decode_market_ws_frame(text) {
                    Ok(Some(decoded)) => {
                        if out_tx.send(decoded).is_err() {
                            break;
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        log::warn!("Failed to decode Aster market WS frame: {e}");
                    }
                }
            }
        });

        *self.reader_task.lock() = Some(handle);
        Ok(out_rx)
    }

    /// Subscribes to one or more lowercase Aster stream names (e.g. `btcusdt@bookTicker`).
    ///
    /// # Errors
    ///
    /// Returns an error if the control frame fails to send while connected.
    pub async fn subscribe_streams(&self, streams: Vec<String>) -> AsterWsResult<()> {
        let mut added = Vec::new();
        {
            let mut guard = self.subscriptions.lock();
            for stream in streams {
                if guard.insert(stream.clone()) {
                    added.push(stream);
                }
            }
        }
        if added.is_empty() {
            return Ok(());
        }

        let ws_opt = self.inner.lock().clone();
        if let Some(ws) = ws_opt {
            Self::send_control(&ws, &self.next_id, "SUBSCRIBE", &added).await?;
        }
        Ok(())
    }

    /// Unsubscribes from one or more Aster stream names.
    ///
    /// # Errors
    ///
    /// Returns an error if the control frame fails to send while connected.
    pub async fn unsubscribe_streams(&self, streams: Vec<String>) -> AsterWsResult<()> {
        let mut removed = Vec::new();
        {
            let mut guard = self.subscriptions.lock();
            for stream in streams {
                if guard.remove(&stream) {
                    removed.push(stream);
                }
            }
        }
        if removed.is_empty() {
            return Ok(());
        }

        let ws_opt = self.inner.lock().clone();
        if let Some(ws) = ws_opt {
            Self::send_control(&ws, &self.next_id, "UNSUBSCRIBE", &removed).await?;
        }
        Ok(())
    }

    /// Disconnects the market WebSocket and aborts the reader task (idempotent).
    pub async fn disconnect(&self) {
        self.is_connected.store(false, Ordering::Release);
        let ws = self.inner.lock().take();
        if let Some(ws) = ws {
            ws.disconnect().await;
        }
        let handle = self.reader_task.lock().take();
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
    }

    /// Initiates non-blocking shutdown of the WebSocket transport and reader task (for sync `stop()`).
    pub fn stop_nonblocking(&self) {
        self.is_connected.store(false, Ordering::Release);
        if let Some(handle) = self.reader_task.lock().take() {
            handle.abort();
        }
        if let Some(ws) = self.inner.lock().take()
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            rt.spawn(async move {
                ws.disconnect().await;
            });
        }
    }

    /// Clears recorded subscriptions (used on `reset()`).
    pub fn clear_subscriptions(&self) {
        self.subscriptions.lock().clear();
    }

    async fn send_control(
        ws: &WebSocketClient,
        next_id: &AtomicU64,
        method: &'static str,
        streams: &[String],
    ) -> AsterWsResult<()> {
        let rate_keys = [Ustr::from(WS_CONTROL_RATE_KEY)];
        for chunk in streams.chunks(WS_SUBSCRIBE_BATCH_SIZE) {
            let id = next_id.fetch_add(1, Ordering::Relaxed);
            let req = AsterWsControlRequest {
                method,
                params: chunk.to_vec(),
                id,
            };
            let payload =
                serde_json::to_string(&req).map_err(|e| AsterWsError::Parse(e.to_string()))?;
            ws.send_text(payload, Some(&rate_keys))
                .await
                .map_err(|e| AsterWsError::Send(e.to_string()))?;
        }
        Ok(())
    }
}
