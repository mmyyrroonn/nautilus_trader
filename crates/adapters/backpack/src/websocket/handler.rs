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

//! Dedicated WebSocket feed-handler task owning `nautilus-network::websocket::WebSocketClient`.

use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dashmap::DashMap;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use nautilus_network::{Message, RECONNECTED, websocket::WebSocketClient};
use tokio::sync::{mpsc, oneshot};

use crate::{
    common::{credential::BackpackCredential, parse::micros_to_unix_nanos},
    signing::BackpackReceiveWindow,
    websocket::{
        error::BackpackWsError,
        messages::{
            BackpackWsBalanceUpdate, BackpackWsBookTicker, BackpackWsCommandFrame, BackpackWsDepth,
            BackpackWsEnvelope, BackpackWsMarkPrice, BackpackWsMessage, BackpackWsOrderUpdate,
            BackpackWsPositionUpdate, BackpackWsTrade,
        },
        parse::{parse_ws_book_ticker, parse_ws_depth, parse_ws_mark_price, parse_ws_trade},
    },
};

/// Commands sent from [`crate::websocket::client::BackpackWebSocketClient`] to [`FeedHandler`].
#[derive(Debug)]
pub(crate) enum HandlerCommand {
    SetClient(WebSocketClient),
    Subscribe {
        topics: Vec<String>,
        ack: oneshot::Sender<Result<(), BackpackWsError>>,
    },
    Unsubscribe {
        topics: Vec<String>,
        ack: oneshot::Sender<Result<(), BackpackWsError>>,
    },
    Disconnect,
}

#[derive(Debug)]
struct PendingWsRequest {
    method: &'static str,
    topics: Vec<String>,
    ack: Option<oneshot::Sender<Result<(), BackpackWsError>>>,
    is_reconnect: bool,
    epoch: u64,
    deadline: tokio::time::Instant,
}

/// Inner feed-handler task owning the active [`WebSocketClient`] and subscription state.
pub(crate) struct FeedHandler {
    signal: Arc<AtomicBool>,
    inner: Option<WebSocketClient>,
    cmd_rx: mpsc::UnboundedReceiver<HandlerCommand>,
    raw_rx: mpsc::UnboundedReceiver<(u64, Message)>,
    out_tx: mpsc::UnboundedSender<BackpackWsMessage>,
    credential: Option<BackpackCredential>,
    window: BackpackReceiveWindow,
    ws_timeout: Duration,
    instruments_by_symbol: Arc<DashMap<String, InstrumentAny>>,
    funding_intervals_ms: Arc<DashMap<InstrumentId, u64>>,
    active_topics: BTreeSet<String>,
    pending_requests: HashMap<String, PendingWsRequest>,
    next_request_id: AtomicU64,
    current_epoch: u64,
}

impl std::fmt::Debug for FeedHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(FeedHandler))
            .field("active_topics_len", &self.active_topics.len())
            .field("current_epoch", &self.current_epoch)
            .field("authenticated", &self.credential.is_some())
            .finish_non_exhaustive()
    }
}

impl FeedHandler {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        signal: Arc<AtomicBool>,
        cmd_rx: mpsc::UnboundedReceiver<HandlerCommand>,
        raw_rx: mpsc::UnboundedReceiver<(u64, Message)>,
        out_tx: mpsc::UnboundedSender<BackpackWsMessage>,
        credential: Option<BackpackCredential>,
        window: BackpackReceiveWindow,
        ws_timeout: Duration,
        instruments_by_symbol: Arc<DashMap<String, InstrumentAny>>,
        funding_intervals_ms: Arc<DashMap<InstrumentId, u64>>,
    ) -> Self {
        Self {
            signal,
            inner: None,
            cmd_rx,
            raw_rx,
            out_tx,
            credential,
            window,
            ws_timeout,
            instruments_by_symbol,
            funding_intervals_ms,
            active_topics: BTreeSet::new(),
            pending_requests: HashMap::new(),
            next_request_id: AtomicU64::new(1),
            current_epoch: 0,
        }
    }

    pub(crate) async fn run(mut self) {
        let mut deadline_tick = tokio::time::interval(Duration::from_secs(1));
        deadline_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            if self.signal.load(Ordering::Acquire) {
                break;
            }

            tokio::select! {
                biased;
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(HandlerCommand::SetClient(client)) => {
                            self.current_epoch = client.connection_epoch();
                            self.inner = Some(client);
                        }
                        Some(HandlerCommand::Subscribe { topics, ack }) => {
                            let new_topics: Vec<String> = topics
                                .into_iter()
                                .filter(|t| self.active_topics.insert(t.clone()))
                                .collect();
                            if new_topics.is_empty() {
                                let _ = ack.send(Ok(()));
                            } else {
                                self.send_subscribe(new_topics, Some(ack), false, None).await;
                            }
                        }
                        Some(HandlerCommand::Unsubscribe { topics, ack }) => {
                            // Retain topics in active_topics until ACK succeeds so failed or timed-out
                            // unsubscribes never desynchronize local subscription state.
                            let active: Vec<String> = topics
                                .into_iter()
                                .filter(|t| self.active_topics.contains(t))
                                .collect();
                            if active.is_empty() {
                                let _ = ack.send(Ok(()));
                            } else {
                                self.send_unsubscribe(active, Some(ack)).await;
                            }
                        }
                        Some(HandlerCommand::Disconnect) | None => {
                            break;
                        }
                    }
                }
                raw = self.raw_rx.recv() => {
                    match raw {
                        Some((epoch, msg)) => {
                            self.handle_raw_message(epoch, msg).await;
                        }
                        None => break,
                    }
                }
                _ = deadline_tick.tick() => {
                    self.expire_timed_out_requests();
                }
            }
        }

        self.fail_pending_requests("Backpack WS handler disconnected before ACK");
        if let Some(client) = self.inner.take() {
            client.disconnect().await;
        }
    }

    fn expire_timed_out_requests(&mut self) {
        let now = tokio::time::Instant::now();
        let expired_ids: Vec<String> = self
            .pending_requests
            .iter()
            .filter(|(_, req)| req.deadline <= now)
            .map(|(id, _)| id.clone())
            .collect();

        for id in expired_ids {
            if let Some(req) = self.pending_requests.remove(&id) {
                log::warn!(
                    "Backpack WS {} id={id} timed out after {}s",
                    req.method,
                    self.ws_timeout.as_secs()
                );
                if req.method == "SUBSCRIBE" && !req.is_reconnect {
                    for t in &req.topics {
                        self.active_topics.remove(t);
                    }
                }
                if req.is_reconnect
                    && let Some(ref client) = self.inner
                {
                    log::error!(
                        "Backpack WS reconnect re-subscribe timed out on epoch {}; requesting reconnect",
                        req.epoch
                    );
                    let _ = client.reconnect_handle().request_reconnect();
                }
                if let Some(ack) = req.ack {
                    let _ = ack.send(Err(BackpackWsError::Timeout(format!(
                        "WS {} id={id} ACK timed out after {}s",
                        req.method,
                        self.ws_timeout.as_secs()
                    ))));
                }
            }
        }
    }

    fn fail_pending_requests(&mut self, reason: &str) {
        for (_, req) in self.pending_requests.drain() {
            if req.method == "SUBSCRIBE" && !req.is_reconnect {
                for t in &req.topics {
                    self.active_topics.remove(t);
                }
            }
            if let Some(ack) = req.ack {
                let _ = ack.send(Err(BackpackWsError::Client(reason.to_string())));
            }
        }
    }

    async fn send_subscribe(
        &mut self,
        topics: Vec<String>,
        ack: Option<oneshot::Sender<Result<(), BackpackWsError>>>,
        is_reconnect: bool,
        explicit_epoch: Option<u64>,
    ) {
        let Some(ref client) = self.inner else {
            if !is_reconnect {
                for t in &topics {
                    self.active_topics.remove(t);
                }
            }
            if let Some(tx) = ack {
                let _ = tx.send(Err(BackpackWsError::Client(
                    "Backpack WS client not initialized".to_string(),
                )));
            }
            return;
        };

        let needs_private_sig =
            self.credential.is_some() && topics.iter().any(|t| is_private_topic(t));
        let signature = if needs_private_sig {
            let Some(ref cred) = self.credential else {
                unreachable!();
            };
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64);
            match cred.ws_subscribe_signature(now_ms, self.window) {
                Ok(sig) => Some(sig.to_vec()),
                Err(e) => {
                    log::error!("Failed to sign Backpack private WS subscribe: {e}");
                    if !is_reconnect {
                        for t in &topics {
                            self.active_topics.remove(t);
                        }
                    }
                    if let Some(tx) = ack {
                        let _ = tx.send(Err(BackpackWsError::Client(format!(
                            "failed to sign private WS subscribe: {e}"
                        ))));
                    }
                    return;
                }
            }
        } else {
            None
        };

        let id = format!(
            "bp-{}",
            self.next_request_id.fetch_add(1, Ordering::Relaxed)
        );
        let frame = BackpackWsCommandFrame {
            method: "SUBSCRIBE",
            params: topics.clone(),
            id: id.clone(),
            signature,
        };
        let payload = match serde_json::to_string(&frame) {
            Ok(p) => p,
            Err(e) => {
                log::error!("Failed to serialize Backpack WS subscribe frame: {e}");
                if !is_reconnect {
                    for t in &topics {
                        self.active_topics.remove(t);
                    }
                }
                if let Some(tx) = ack {
                    let _ = tx.send(Err(BackpackWsError::Client(format!(
                        "failed to serialize WS subscribe frame: {e}"
                    ))));
                }
                return;
            }
        };

        let epoch = explicit_epoch.unwrap_or_else(|| client.connection_epoch());
        self.current_epoch = epoch;

        // Always use connection-bound send so private signed timestamps are never replayed stale.
        if let Err(e) = client.send_text_on_connection(payload, None, epoch).await {
            log::warn!("Backpack WS subscribe send failed on epoch {epoch}: {e}");
            if is_reconnect {
                let _ = client.reconnect_handle().request_reconnect();
            } else {
                for t in &topics {
                    self.active_topics.remove(t);
                }
            }
            if let Some(tx) = ack {
                let _ = tx.send(Err(BackpackWsError::Transport(e)));
            }
            return;
        }

        self.pending_requests.insert(
            id,
            PendingWsRequest {
                method: "SUBSCRIBE",
                topics,
                ack,
                is_reconnect,
                epoch,
                deadline: tokio::time::Instant::now() + self.ws_timeout,
            },
        );
    }

    async fn send_unsubscribe(
        &mut self,
        topics: Vec<String>,
        ack: Option<oneshot::Sender<Result<(), BackpackWsError>>>,
    ) {
        let Some(ref client) = self.inner else {
            if let Some(tx) = ack {
                let _ = tx.send(Err(BackpackWsError::Client(
                    "Backpack WS client not initialized".to_string(),
                )));
            }
            return;
        };

        // Backpack private UNSUBSCRIBE requires `[verifyingKey]` in `signature`.
        let signature = if topics.iter().any(|t| is_private_topic(t)) {
            self.credential
                .as_ref()
                .map(|cred| vec![cred.verifying_key().to_string()])
        } else {
            None
        };

        let id = format!(
            "bp-{}",
            self.next_request_id.fetch_add(1, Ordering::Relaxed)
        );
        let frame = BackpackWsCommandFrame {
            method: "UNSUBSCRIBE",
            params: topics.clone(),
            id: id.clone(),
            signature,
        };
        let payload = match serde_json::to_string(&frame) {
            Ok(p) => p,
            Err(e) => {
                if let Some(tx) = ack {
                    let _ = tx.send(Err(BackpackWsError::Client(format!(
                        "failed to serialize WS unsubscribe frame: {e}"
                    ))));
                }
                return;
            }
        };

        let epoch = client.connection_epoch();
        if let Err(e) = client.send_text_on_connection(payload, None, epoch).await {
            log::debug!("Backpack WS unsubscribe send failed on epoch {epoch}: {e}");
            if let Some(tx) = ack {
                let _ = tx.send(Err(BackpackWsError::Transport(e)));
            }
            return;
        }

        self.pending_requests.insert(
            id,
            PendingWsRequest {
                method: "UNSUBSCRIBE",
                topics,
                ack,
                is_reconnect: false,
                epoch,
                deadline: tokio::time::Instant::now() + self.ws_timeout,
            },
        );
    }

    async fn handle_raw_message(&mut self, epoch: u64, msg: Message) {
        if epoch < self.current_epoch {
            return;
        }

        let text = match msg {
            Message::Text(bytes) => match std::str::from_utf8(&bytes) {
                Ok(s) => s.to_owned(),
                Err(e) => {
                    log::warn!("Backpack WS received non-UTF-8 text frame: {e}");
                    return;
                }
            },
            Message::Ping(_) | Message::Pong(_) | Message::Binary(_) | Message::Close(_) => return,
        };

        if text == RECONNECTED {
            self.current_epoch = epoch;
            self.fail_pending_requests("Backpack WS reconnected before control ACK");
            log::info!("Backpack WS reconnected (epoch={epoch}); re-subscribing active topics");
            if self.active_topics.is_empty() {
                let _ = self.out_tx.send(BackpackWsMessage::Reconnected { epoch });
            } else {
                let topics: Vec<String> = self.active_topics.iter().cloned().collect();
                self.send_subscribe(topics, None, true, Some(epoch)).await;
            }
            return;
        }

        self.decode_text_frame(&text);
    }

    fn decode_text_frame(&mut self, text: &str) {
        let env: BackpackWsEnvelope<'_> = match serde_json::from_str(text) {
            Ok(e) => e,
            Err(e) => {
                log::warn!("Failed to decode Backpack WS envelope: {e}");
                return;
            }
        };

        if let Some(id) = env.id {
            if let Some(req) = self.pending_requests.remove(id) {
                if let Some(err) = env.error {
                    let msg = format!(
                        "Backpack WS {} id={id} rejected: code={} msg={}",
                        req.method, err.code, err.message
                    );
                    log::error!("{msg}");
                    if req.method == "SUBSCRIBE" && !req.is_reconnect {
                        for t in &req.topics {
                            self.active_topics.remove(t);
                        }
                    }
                    if req.is_reconnect
                        && let Some(ref client) = self.inner
                    {
                        log::error!(
                            "Backpack WS reconnect re-subscribe failed on epoch {}; requesting reconnect",
                            req.epoch
                        );
                        let _ = client.reconnect_handle().request_reconnect();
                    }
                    if let Some(ack) = req.ack {
                        let _ = ack.send(Err(BackpackWsError::Client(msg)));
                    }
                } else {
                    log::debug!(
                        "Backpack WS control request id={id} ({} {:?}) acknowledged",
                        req.method,
                        req.topics
                    );
                    if req.method == "UNSUBSCRIBE" {
                        for t in &req.topics {
                            self.active_topics.remove(t);
                        }
                    }
                    if req.is_reconnect {
                        let _ = self
                            .out_tx
                            .send(BackpackWsMessage::Reconnected { epoch: req.epoch });
                    }
                    if let Some(ack) = req.ack {
                        let _ = ack.send(Ok(()));
                    }
                }
            } else if let Some(err) = env.error {
                log::error!(
                    "Backpack WS unmatched control error id={id}: code={} msg={}",
                    err.code,
                    err.message
                );
            }
            return;
        }

        if let Some(err) = env.error {
            log::error!(
                "Backpack WS error frame: code={} msg={}",
                err.code,
                err.message
            );
            return;
        }

        let (Some(stream), Some(raw_data)) = (env.stream, env.data) else {
            return;
        };

        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let data_str = raw_data.get();

        if let Some(symbol) = stream.strip_prefix("bookTicker.") {
            let Some(inst) = self.instruments_by_symbol.get(symbol).map(|e| e.clone()) else {
                return;
            };
            match serde_json::from_str::<BackpackWsBookTicker>(data_str) {
                Ok(bt) => match parse_ws_book_ticker(&bt, &inst, ts_init) {
                    Ok(Some(quote)) => {
                        let _ = self.out_tx.send(BackpackWsMessage::Quote(quote));
                    }
                    Ok(None) => {}
                    Err(e) => log::warn!("Backpack bookTicker parse error ({symbol}): {e}"),
                },
                Err(e) => log::warn!("Backpack bookTicker decode error ({symbol}): {e}"),
            }
        } else if let Some(symbol) = stream.strip_prefix("depth.") {
            let Some(inst) = self.instruments_by_symbol.get(symbol).map(|e| e.clone()) else {
                return;
            };
            match serde_json::from_str::<BackpackWsDepth>(data_str) {
                Ok(depth) => match parse_ws_depth(&depth, &inst, ts_init) {
                    Ok(update) => {
                        let _ = self.out_tx.send(BackpackWsMessage::Depth(update));
                    }
                    Err(e) => log::warn!("Backpack depth parse error ({symbol}): {e}"),
                },
                Err(e) => log::warn!("Backpack depth decode error ({symbol}): {e}"),
            }
        } else if let Some(symbol) = stream.strip_prefix("trade.") {
            let Some(inst) = self.instruments_by_symbol.get(symbol).map(|e| e.clone()) else {
                return;
            };
            match serde_json::from_str::<BackpackWsTrade>(data_str) {
                Ok(trade) => match parse_ws_trade(&trade, &inst, ts_init) {
                    Ok(tick) => {
                        let _ = self.out_tx.send(BackpackWsMessage::Trade(tick));
                    }
                    Err(e) => log::warn!("Backpack trade parse error ({symbol}): {e}"),
                },
                Err(e) => log::warn!("Backpack trade decode error ({symbol}): {e}"),
            }
        } else if let Some(symbol) = stream.strip_prefix("markPrice.") {
            let Some(inst) = self.instruments_by_symbol.get(symbol).map(|e| e.clone()) else {
                return;
            };
            let interval_ms = self.funding_intervals_ms.get(&inst.id()).map(|e| *e);
            match serde_json::from_str::<BackpackWsMarkPrice>(data_str) {
                Ok(mp) => match parse_ws_mark_price(&mp, &inst, interval_ms, ts_init) {
                    Ok((mark_price, index_price, funding_rate)) => {
                        let _ = self.out_tx.send(BackpackWsMessage::MarkBundle {
                            instrument_id: inst.id(),
                            mark_price,
                            index_price,
                            funding_rate,
                        });
                    }
                    Err(e) => log::warn!("Backpack markPrice parse error ({symbol}): {e}"),
                },
                Err(e) => log::warn!("Backpack markPrice decode error ({symbol}): {e}"),
            }
        } else if stream == "account.orderUpdate" || stream.starts_with("account.orderUpdate.") {
            match serde_json::from_str::<BackpackWsOrderUpdate>(data_str) {
                Ok(order) => {
                    let _ = self
                        .out_tx
                        .send(BackpackWsMessage::OrderUpdate(Box::new(order)));
                }
                Err(e) => log::warn!("Backpack account.orderUpdate decode error: {e}"),
            }
        } else if stream == "account.positionUpdate"
            || stream.starts_with("account.positionUpdate.")
        {
            match serde_json::from_str::<BackpackWsPositionUpdate>(data_str) {
                Ok(pos) => match micros_to_unix_nanos(pos.T) {
                    Ok(ts_event) => {
                        let _ = self.out_tx.send(BackpackWsMessage::PositionUpdate {
                            update: Box::new(pos),
                            ts_event,
                        });
                    }
                    Err(e) => log::warn!("Backpack account.positionUpdate timestamp error: {e}"),
                },
                Err(e) => log::warn!("Backpack account.positionUpdate decode error: {e}"),
            }
        } else if stream == "account.balanceUpdate" {
            match serde_json::from_str::<BackpackWsBalanceUpdate>(data_str) {
                Ok(bal) => match micros_to_unix_nanos(bal.T) {
                    Ok(ts_event) => {
                        let _ = self.out_tx.send(BackpackWsMessage::BalanceUpdate {
                            update: Box::new(bal),
                            ts_event,
                        });
                    }
                    Err(e) => log::warn!("Backpack account.balanceUpdate timestamp error: {e}"),
                },
                Err(e) => log::warn!("Backpack account.balanceUpdate decode error: {e}"),
            }
        }
    }
}

fn is_private_topic(topic: &str) -> bool {
    topic.starts_with("account.")
}
