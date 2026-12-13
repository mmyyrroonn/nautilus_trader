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

//! Aster private User Data Stream client built on `nautilus-network`.
//!
//! Obtains a signed listen key via `POST /fapi/v3/listenKey`, connects to
//! `<ws_base>/<listen_key>` (path segment, never `?listenKey=`), renews via
//! `PUT /fapi/v3/listenKey`, and releases via `DELETE /fapi/v3/listenKey`.

use std::{fmt::Debug, sync::Arc};

use nautilus_core::string::secret::REDACTED;
use nautilus_network::{
    SocketState, SocketStateSink,
    transport::Message,
    websocket::{TransportBackend, WebSocketClient, WebSocketConfig},
};
use tokio::sync::{Notify, mpsc};

use crate::{
    http::AsterHttpClient,
    websocket::{
        error::{AsterWsError, AsterWsResult},
        messages::{AsterUserWsMessage, decode_user_ws_frame},
    },
};

/// Builds the Aster User Data Stream URL (`<ws_base>/<listen_key>`).
///
/// Aster appends the listen key as a path segment (`wss://fstream.asterdex.com/ws/<key>`),
/// unlike Binance USD-M which uses `?listenKey=<key>`.
#[must_use]
pub fn user_stream_url(ws_base_url: &str, listen_key: &str) -> String {
    format!("{}/{listen_key}", ws_base_url.trim_end_matches('/'))
}

/// Active User Data Stream session handle.
pub struct AsterUserStreamSession {
    ws_client: WebSocketClient,
    raw_rx: mpsc::UnboundedReceiver<Message>,
    disconnected: Arc<Notify>,
}

impl Debug for AsterUserStreamSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(AsterUserStreamSession))
            .field("is_active", &self.is_active())
            .finish_non_exhaustive()
    }
}

impl AsterUserStreamSession {
    /// Returns whether the underlying socket is currently active.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.ws_client.is_active()
    }

    /// Receives the next decoded [`AsterUserWsMessage`], returning `None` when the socket closes.
    pub async fn next_message(&mut self) -> Option<AsterUserWsMessage> {
        loop {
            let msg = tokio::select! {
                biased;
                maybe = self.raw_rx.recv() => maybe?,
                () = self.disconnected.notified() => return None,
            };

            let text = match &msg {
                Message::Text(_) => msg.as_text(),
                Message::Binary(bytes) => std::str::from_utf8(bytes).ok(),
                Message::Close(_) => return None,
                Message::Ping(_) | Message::Pong(_) => continue,
            };
            let Some(text) = text else {
                continue;
            };

            match decode_user_ws_frame(text) {
                Ok(Some(decoded)) => return Some(decoded),
                Ok(None) => {}
                Err(e) => {
                    log::warn!("Failed to decode Aster user stream frame: {e}");
                }
            }
        }
    }

    /// Disconnects the underlying WebSocket transport.
    pub async fn close(self) {
        self.ws_client.disconnect().await;
    }
}

/// Client managing the Aster User Data Stream listen key and WebSocket lifecycle.
pub struct AsterUserStreamClient {
    http_client: AsterHttpClient,
    ws_base_url: String,
    proxy_url: Option<String>,
    heartbeat_secs: u64,
    connect_timeout_secs: u64,
    transport_backend: TransportBackend,
    listen_key: Option<String>,
}

impl Debug for AsterUserStreamClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(AsterUserStreamClient))
            .field("ws_base_url", &self.ws_base_url)
            .field("proxy_url", &self.proxy_url.as_ref().map(|_| REDACTED))
            .field("heartbeat_secs", &self.heartbeat_secs)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("transport_backend", &self.transport_backend)
            .field("listen_key", &self.listen_key.as_ref().map(|_| REDACTED))
            .finish()
    }
}

impl AsterUserStreamClient {
    /// Creates a new [`AsterUserStreamClient`].
    #[must_use]
    pub fn new(
        http_client: AsterHttpClient,
        ws_base_url: &str,
        proxy_url: Option<String>,
        heartbeat_secs: u64,
        connect_timeout_secs: u64,
        transport_backend: TransportBackend,
    ) -> Self {
        Self {
            http_client,
            ws_base_url: ws_base_url.trim_end_matches('/').to_string(),
            proxy_url,
            heartbeat_secs,
            connect_timeout_secs,
            transport_backend,
            listen_key: None,
        }
    }

    /// Opens a fresh user-data stream session with a newly issued listen key.
    ///
    /// Automatic in-socket reconnect is disabled (`reconnect_max_attempts: Some(0)`) because the
    /// listen key is embedded in the URL path; when a session drops or expires, the caller obtains
    /// a fresh listen key and calls `open_session` again.
    ///
    /// # Errors
    ///
    /// Returns an error if listen-key creation or the WebSocket handshake fails.
    pub async fn open_session(&mut self) -> AsterWsResult<AsterUserStreamSession> {
        let listen_key = self.http_client.create_listen_key().await?;
        let url = user_stream_url(&self.ws_base_url, &listen_key);

        let (raw_tx, raw_rx) = mpsc::unbounded_channel::<Message>();
        let disconnected = Arc::new(Notify::new());
        let disconnected_close = Arc::clone(&disconnected);
        let disconnected_sink = Arc::clone(&disconnected);

        let message_handler = Arc::new(move |msg: Message| {
            let _ = raw_tx.send(msg);
        });
        let close_handler = Arc::new(move |_| {
            disconnected_close.notify_one();
            false
        });
        let state_sink = SocketStateSink::new(move |state| {
            if matches!(state, SocketState::Disconnected) {
                disconnected_sink.notify_one();
            }
        });

        let heartbeat = (self.heartbeat_secs > 0).then_some(self.heartbeat_secs);
        let config = WebSocketConfig {
            url,
            headers: Vec::new(),
            heartbeat_interval_secs: heartbeat,
            heartbeat_payload: None,
            connect_timeout_ms: Some(self.connect_timeout_secs.max(1).saturating_mul(1_000)),
            reconnect_delay_initial_ms: None,
            reconnect_delay_max_ms: None,
            reconnect_backoff_factor: None,
            reconnect_jitter_ms: None,
            reconnect_max_attempts: Some(0),
            heartbeat_timeout_secs: heartbeat.map(|s| s.saturating_mul(3)),
            idle_timeout_ms: None,
            writer_capacity: None,
            backend: self.transport_backend,
            proxy_url: self.proxy_url.clone(),
            max_message_size_bytes: None,
            max_frame_size_bytes: None,
        };

        let ws_client = WebSocketClient::builder()
            .config(config)
            .message_handler(message_handler)
            .close_handler(close_handler)
            .state_sink(state_sink)
            .connect()
            .await
            .map_err(|e| AsterWsError::Transport(format!("Failed to connect user stream: {e}")))?;

        self.listen_key = Some(listen_key);

        Ok(AsterUserStreamSession {
            ws_client,
            raw_rx,
            disconnected,
        })
    }

    /// Renews the active listen key (`PUT /fapi/v3/listenKey`).
    ///
    /// # Errors
    ///
    /// Returns an error if the keepalive request fails.
    pub async fn keepalive(&self) -> AsterWsResult<()> {
        if self.listen_key.is_none() {
            return Ok(());
        }
        self.http_client.keepalive_listen_key().await?;
        Ok(())
    }

    /// Releases the active listen key (`DELETE /fapi/v3/listenKey`), logging failures without
    /// blocking shutdown.
    pub async fn release_listen_key(&mut self) {
        if self.listen_key.take().is_some()
            && let Err(e) = self.http_client.close_listen_key().await
        {
            log::debug!("Aster listen key close failed (key may already be expired): {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::common::consts::{ASTER_TESTNET_WS_URL, ASTER_WS_URL};

    #[rstest]
    fn test_user_stream_url_uses_path_segment_not_query() {
        let key = "pqia91ma19a5s61cv6a81va65sdf19v8a65a1a5s61cv";
        let mainnet = user_stream_url(ASTER_WS_URL, key);
        assert_eq!(mainnet, format!("wss://fstream.asterdex.com/ws/{key}"));
        assert!(!mainnet.contains("?listenKey="));

        let testnet = user_stream_url(ASTER_TESTNET_WS_URL, key);
        assert_eq!(
            testnet,
            format!("wss://fstream5.asterdex-testnet.com/ws/{key}")
        );

        let trailing = user_stream_url("wss://fstream.asterdex.com/ws/", key);
        assert_eq!(trailing, mainnet);
    }
}
