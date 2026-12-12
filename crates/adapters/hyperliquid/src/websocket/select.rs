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

//! Startup multi-WebSocket probing and fastest-candidate selection for Hyperliquid.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures_util::future::join_all;
use nautilus_common::{
    live::{runner::try_get_system_event_sender, sender::EventSender},
    messages::{
        SystemEvent,
        system::{SocketState as SystemSocketState, SocketStateChange},
    },
};
use nautilus_model::identifiers::{ClientId, Venue};
use nautilus_network::{
    RECONNECTED, SocketState, SocketStateSink,
    transport::Message as TransportMessage,
    websocket::{MessageHandler, WebSocketClient, WebSocketConfig},
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use ustr::Ustr;

use super::rate_limits::WebSocketRateLimits;

const PROBE_CONNECT_TIMEOUT: Duration = Duration::from_secs(6);
const PROBE_SEND_TIMEOUT: Duration = Duration::from_millis(250);
const WINNER_DRAIN_BUDGET: Duration = Duration::from_millis(500);
const WINNER_DRAIN_IDLE: Duration = Duration::from_millis(35);
const PROBE_POST_ID_BASE: u64 = 900_000_000;
const PROBE_COINS: [&str; 2] = ["BTC", "ETH"];

const ROUTE_PROBING: u8 = 0;
const ROUTE_ACTIVE: u8 = 1;
const ROUTE_DROPPED: u8 = 2;

/// Metric priority used when ranking candidate Hyperliquid WebSocket connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsSelectMode {
    /// Rank primarily by earliest BBO arrival relative to peer candidates, then post/ping RTT.
    MarketData,
    /// Rank primarily by WS `post` info round-trip time, then ping RTT.
    ExecutionPost,
}

type BboKey = (String, u64, String, String);

/// Adapter-local socket state publisher for selected connections.
///
/// Mirrors `SocketControl`'s generation-fenced `SystemEvent::SocketState` emission so candidate
/// probe sockets stay completely isolated until a single winning connection is promoted.
#[derive(Clone, Debug)]
pub(crate) struct SocketEndpointPublisher {
    client_id: ClientId,
    venue: Option<Venue>,
    endpoint: Ustr,
    sender: Option<EventSender<SystemEvent>>,
    active_generation: Arc<AtomicU64>,
    publish_lock: Arc<Mutex<()>>,
}

#[derive(Debug, Default)]
struct DeferredState {
    promoted: bool,
    generation: u64,
    last_state: Option<SocketState>,
}

struct CandidateStateGate {
    state: Mutex<DeferredState>,
    endpoint: SocketEndpointPublisher,
}

pub(super) struct CandidateStatePromoter {
    gate: Arc<CandidateStateGate>,
}

impl SocketEndpointPublisher {
    pub(crate) fn new(
        client_id: ClientId,
        venue: Option<Venue>,
        endpoint: impl AsRef<str>,
    ) -> Self {
        Self {
            client_id,
            venue,
            endpoint: Ustr::from(endpoint.as_ref()),
            sender: try_get_system_event_sender(),
            active_generation: Arc::new(AtomicU64::new(0)),
            publish_lock: Arc::new(Mutex::new(())),
        }
    }

    pub(crate) fn invalidate(&self) {
        let _guard = self.publish_lock.lock();
        let _ = self.advance_generation_locked();
    }

    fn deferred_sink(&self) -> (SocketStateSink, CandidateStatePromoter) {
        let gate = Arc::new(CandidateStateGate {
            state: Mutex::new(DeferredState::default()),
            endpoint: self.clone(),
        });
        let gate_cb = Arc::clone(&gate);
        let sink = SocketStateSink::new(move |state| {
            let _publish_guard = gate_cb.endpoint.publish_lock.lock();
            let mut deferred = gate_cb.state.lock();
            if deferred.promoted {
                if gate_cb.endpoint.is_current(deferred.generation) {
                    gate_cb.endpoint.publish_locked(state);
                }
            } else {
                deferred.last_state = Some(state);
            }
        });
        (sink, CandidateStatePromoter { gate })
    }

    fn is_current(&self, generation: u64) -> bool {
        generation != 0 && self.active_generation.load(Ordering::Acquire) == generation
    }

    fn advance_generation_locked(&self) -> u64 {
        let next = self
            .active_generation
            .load(Ordering::Relaxed)
            .wrapping_add(1)
            .max(1);
        self.active_generation.store(next, Ordering::Release);
        next
    }

    fn publish_locked(&self, state: SocketState) {
        let Some(sender) = &self.sender else {
            return;
        };
        let state = match state {
            SocketState::Connected => SystemSocketState::Connected,
            SocketState::Disconnected => SystemSocketState::Disconnected,
        };
        let change = SocketStateChange::new(self.client_id, self.venue, self.endpoint, state);
        if let Err(e) = sender.send(SystemEvent::SocketState(change)) {
            log::error!("Failed to emit socket state change: {e}");
        }
    }
}

impl CandidateStatePromoter {
    pub(super) fn promote(self) {
        let _publish_guard = self.gate.endpoint.publish_lock.lock();
        let generation = self.gate.endpoint.advance_generation_locked();
        let mut deferred = self.gate.state.lock();
        deferred.promoted = true;
        deferred.generation = generation;
        if let Some(state) = deferred.last_state.take() {
            self.gate.endpoint.publish_locked(state);
        }
    }
}

struct ConnectedCandidate {
    index: usize,
    client: WebSocketClient,
    route_state: Arc<AtomicU8>,
    active_handler: Arc<OnceLock<MessageHandler>>,
    promoter: Option<CandidateStatePromoter>,
    connect_us: u64,
}

#[derive(Debug, Default)]
pub(super) struct CandidateStats {
    pub(super) active: bool,
    pub(super) connect_us: u64,
    pub(super) bbo_count: usize,
    pub(super) bbo_vs_best_us: Vec<u64>,
    pub(super) bbo_wall_ages_ms: Vec<i64>,
    pub(super) post_rtts_us: Vec<u64>,
    pub(super) ping_rtts_us: Vec<u64>,
}

#[expect(clippy::too_many_arguments)]
pub(super) async fn connect_and_select_ws(
    cfg: &WebSocketConfig,
    url_origin: &str,
    rate_limits: &Arc<WebSocketRateLimits>,
    socket_endpoint: Option<&SocketEndpointPublisher>,
    message_handler: MessageHandler,
    candidates: usize,
    probe_duration: Duration,
    mode: WsSelectMode,
) -> anyhow::Result<(WebSocketClient, Option<CandidateStatePromoter>)> {
    let selection_guard = Arc::clone(&rate_limits.selection_lock).lock_owned().await;

    let desired_extra = candidates.clamp(2, 12) - 1;
    let available = rate_limits.connection_slots.available_permits();
    // Leave one route slot free when possible so a sibling client (e.g. exec alongside data)
    // can acquire its permanent slot and wait cleanly on `selection_lock`.
    let max_extra = available.saturating_sub(1);
    let mut extra_permits = Vec::with_capacity(desired_extra.min(max_extra));
    for _ in 0..desired_extra.min(max_extra) {
        match Arc::clone(&rate_limits.connection_slots).try_acquire_owned() {
            Ok(permit) => extra_permits.push(permit),
            Err(_) => break,
        }
    }
    let target_count = 1 + extra_permits.len();

    let (probe_tx, mut probe_rx) = mpsc::unbounded_channel::<(usize, Vec<u8>, Instant)>();
    let connection_rate_keys: Arc<[Ustr]> = Arc::from([rate_limits.connection_key()]);

    let connect_futs = (0..target_count).map(|index| {
        let cfg = cfg.clone();
        let rate_limits = Arc::clone(rate_limits);
        let connection_rate_keys = Arc::clone(&connection_rate_keys);
        let probe_tx = probe_tx.clone();
        let deferred = socket_endpoint.map(SocketEndpointPublisher::deferred_sink);
        let route_state = Arc::new(AtomicU8::new(ROUTE_PROBING));
        let route_state_cb = Arc::clone(&route_state);
        let active_handler = Arc::new(OnceLock::<MessageHandler>::new());
        let active_handler_cb = Arc::clone(&active_handler);

        async move {
            let (gated_sink, promoter) = match deferred {
                Some((sink, promoter)) => (Some(sink), Some(promoter)),
                None => (None, None),
            };
            let receive: MessageHandler =
                Arc::new(move |msg: TransportMessage| {
                    match route_state_cb.load(Ordering::Acquire) {
                        ROUTE_ACTIVE => {
                            if let Some(handler) = active_handler_cb.get() {
                                handler(msg);
                            }
                        }
                        ROUTE_PROBING => {
                            if let TransportMessage::Text(bytes) = msg
                                && bytes.as_ref() != RECONNECTED.as_bytes()
                            {
                                let _ = probe_tx.send((index, bytes.to_vec(), Instant::now()));
                            }
                        }
                        _ => {}
                    }
                });

            let started = Instant::now();
            let connect_fut = WebSocketClient::builder()
                .config(cfg)
                .message_handler(receive)
                .rate_limiter(Arc::clone(&rate_limits.messages))
                .connection_rate_limiter(Arc::clone(&rate_limits.connections))
                .connection_rate_keys(connection_rate_keys)
                .maybe_state_sink(gated_sink)
                .connect();

            match tokio::time::timeout(PROBE_CONNECT_TIMEOUT, connect_fut).await {
                Ok(Ok(client)) => Some(ConnectedCandidate {
                    index,
                    client,
                    route_state,
                    active_handler,
                    promoter,
                    connect_us: started.elapsed().as_micros() as u64,
                }),
                Ok(Err(err)) => {
                    log::debug!("HL candidate WS #{index} connect failed: {err}");
                    None
                }
                Err(_) => {
                    log::debug!("HL candidate WS #{index} connect timed out");
                    None
                }
            }
        }
    });

    let mut connected: Vec<ConnectedCandidate> =
        join_all(connect_futs).await.into_iter().flatten().collect();
    drop(probe_tx);

    if connected.is_empty() {
        anyhow::bail!(
            "All {target_count} Hyperliquid WebSocket candidate connections failed for {url_origin}"
        );
    }

    extra_permits.truncate(connected.len().saturating_sub(1));

    if connected.len() == 1 {
        let only = connected.pop().expect("single connected candidate");
        if !only.client.is_active() {
            only.route_state.store(ROUTE_DROPPED, Ordering::Release);
            only.client.disconnect().await;
            drop(only.promoter);
            anyhow::bail!(
                "Only Hyperliquid WebSocket candidate #{} became inactive before promotion for {url_origin}",
                only.index,
            );
        }
        let _ = only.active_handler.set(message_handler);
        only.route_state.store(ROUTE_ACTIVE, Ordering::Release);
        log::info!(
            "HL WS selection ({mode:?}): only 1/{target_count} candidate connected (#{} connect={:.1}ms), promoted directly",
            only.index,
            only.connect_us as f64 / 1000.0
        );
        return Ok((only.client, only.promoter));
    }

    let message_key = rate_limits.message_key();
    let message_keys = std::slice::from_ref(&message_key);
    let n_connected = connected.len();
    let mut subscribed_bbo_coins: Vec<HashSet<&'static str>> = vec![HashSet::new(); n_connected];

    if mode == WsSelectMode::MarketData {
        let sub_results = join_all(connected.iter().enumerate().map(|(slot, cand)| async move {
            let mut coins = HashSet::new();
            for coin in PROBE_COINS {
                if !cand.client.is_active() {
                    break;
                }
                let sub = json!({
                    "method": "subscribe",
                    "subscription": { "type": "bbo", "coin": coin }
                })
                .to_string();
                if send_probe_text(&cand.client, sub, message_keys, PROBE_SEND_TIMEOUT).await {
                    coins.insert(coin);
                }
            }
            (slot, coins)
        }))
        .await;
        for (slot, coins) in sub_results {
            subscribed_bbo_coins[slot] = coins;
        }
    }

    let rounds: usize = if probe_duration >= Duration::from_millis(400) {
        4
    } else {
        3
    };
    let step = (probe_duration / (rounds as u32 + 1)).max(Duration::from_millis(25));
    let start = Instant::now();
    let probe_end = start + probe_duration;
    let mut next_round_at = start;
    let mut rounds_sent: usize = 0;

    let mut pending_pings: Vec<VecDeque<Instant>> = vec![VecDeque::new(); n_connected];
    let mut pending_posts: Vec<HashMap<u64, Instant>> = vec![HashMap::new(); n_connected];
    let mut bbo_arrivals: HashMap<BboKey, Vec<(usize, Instant)>> = HashMap::new();
    let mut stats: Vec<CandidateStats> = connected
        .iter()
        .map(|cand| CandidateStats {
            active: cand.client.is_active(),
            connect_us: cand.connect_us,
            ..CandidateStats::default()
        })
        .collect();
    let idx_to_slot: HashMap<usize, usize> = connected
        .iter()
        .enumerate()
        .map(|(slot, cand)| (cand.index, slot))
        .collect();

    loop {
        let now = Instant::now();
        if rounds_sent < rounds && now >= next_round_at && (rounds_sent == 0 || now < probe_end) {
            let send_timeout = if rounds_sent == 0 {
                PROBE_SEND_TIMEOUT
            } else {
                probe_end
                    .saturating_duration_since(now)
                    .min(PROBE_SEND_TIMEOUT)
            };
            let round_idx = rounds_sent as u64;
            let round_results =
                join_all(connected.iter().enumerate().map(|(slot, cand)| async move {
                    if !cand.client.is_active() || send_timeout.is_zero() {
                        return (slot, None, None);
                    }
                    let ping_sent = Instant::now();
                    if !send_probe_text(
                        &cand.client,
                        r#"{"method":"ping"}"#.to_string(),
                        message_keys,
                        send_timeout,
                    )
                    .await
                    {
                        return (slot, None, None);
                    }

                    let post_id = PROBE_POST_ID_BASE + (slot as u64) * 1000 + round_idx;
                    let post_msg = json!({
                        "method": "post",
                        "id": post_id,
                        "request": {
                            "type": "info",
                            "payload": { "type": "l2Book", "coin": "BTC" }
                        }
                    })
                    .to_string();
                    let post_sent = Instant::now();
                    let post_ok =
                        send_probe_text(&cand.client, post_msg, message_keys, send_timeout).await;
                    (
                        slot,
                        Some(ping_sent),
                        post_ok.then_some((post_id, post_sent)),
                    )
                }))
                .await;

            for (slot, ping_sent, post_sent) in round_results {
                if let Some(t) = ping_sent {
                    pending_pings[slot].push_back(t);
                }
                if let Some((post_id, t)) = post_sent {
                    pending_posts[slot].insert(post_id, t);
                }
            }
            rounds_sent += 1;
            next_round_at = now + step;
        }

        let now = Instant::now();
        if now >= probe_end {
            break;
        }
        let until = if rounds_sent < rounds {
            next_round_at.min(probe_end)
        } else {
            probe_end
        };
        let wait = until.saturating_duration_since(now);

        tokio::select! {
            () = tokio::time::sleep(wait) => {
                if Instant::now() >= probe_end {
                    break;
                }
            }
            msg = probe_rx.recv() => {
                let Some((orig_idx, bytes, recv_at)) = msg else { break; };
                let Some(&slot) = idx_to_slot.get(&orig_idx) else { continue; };
                handle_probe_frame(
                    slot,
                    &bytes,
                    recv_at,
                    &mut pending_pings[slot],
                    &mut pending_posts[slot],
                    &mut bbo_arrivals,
                    &mut stats[slot],
                );
            }
        }
    }

    for (slot, cand) in connected.iter().enumerate() {
        stats[slot].active = cand.client.is_active();
    }
    populate_bbo_vs_best(&bbo_arrivals, &mut stats);

    let Some(winner_slot) = pick_winner_slot(mode, &stats) else {
        for cand in &connected {
            cand.route_state.store(ROUTE_DROPPED, Ordering::Release);
        }
        disconnect_candidates(connected, selection_guard, extra_permits).await;
        anyhow::bail!(
            "All {n_connected} Hyperliquid WebSocket candidates became inactive during selection for {url_origin}"
        );
    };

    log_selection_summary(
        mode,
        target_count,
        n_connected,
        winner_slot,
        &connected,
        &stats,
    );

    let mut winner: Option<ConnectedCandidate> = None;
    let mut losers = Vec::with_capacity(n_connected.saturating_sub(1));
    for (slot, cand) in connected.into_iter().enumerate() {
        if slot == winner_slot {
            winner = Some(cand);
        } else {
            cand.route_state.store(ROUTE_DROPPED, Ordering::Release);
            losers.push(cand);
        }
    }
    let winner = winner.expect("winner slot must exist");

    if mode == WsSelectMode::MarketData {
        let mut pending_unsubs = subscribed_bbo_coins[winner_slot].clone();
        for &coin in &subscribed_bbo_coins[winner_slot] {
            let unsub = json!({
                "method": "unsubscribe",
                "subscription": { "type": "bbo", "coin": coin }
            })
            .to_string();
            if !send_probe_text(&winner.client, unsub, message_keys, PROBE_SEND_TIMEOUT).await {
                log::warn!(
                    "HL WS selection: failed to send probe BBO unsubscribe for {coin} on winner #{}; aborting promotion",
                    winner.index,
                );
                winner.route_state.store(ROUTE_DROPPED, Ordering::Release);
                losers.push(winner);
                disconnect_candidates(losers, selection_guard, extra_permits).await;
                anyhow::bail!(
                    "Failed to unsubscribe probe BBO stream for {coin} on Hyperliquid candidate for {url_origin}"
                );
            }
        }
        drain_winner_probes(
            &mut probe_rx,
            winner.index,
            &mut pending_unsubs,
            &mut pending_pings[winner_slot],
            &mut pending_posts[winner_slot],
        )
        .await;
        if !pending_unsubs.is_empty() {
            log::warn!(
                "HL WS selection: probe BBO unsubscribe acks timed out on winner #{} for {pending_unsubs:?}",
                winner.index,
            );
        }
    } else if !pending_pings[winner_slot].is_empty() || !pending_posts[winner_slot].is_empty() {
        let mut pending_unsubs = HashSet::new();
        drain_winner_probes(
            &mut probe_rx,
            winner.index,
            &mut pending_unsubs,
            &mut pending_pings[winner_slot],
            &mut pending_posts[winner_slot],
        )
        .await;
    }

    if !winner.client.is_active() {
        winner.route_state.store(ROUTE_DROPPED, Ordering::Release);
        let winner_index = winner.index;
        losers.push(winner);
        disconnect_candidates(losers, selection_guard, extra_permits).await;
        anyhow::bail!(
            "Selected Hyperliquid WebSocket candidate #{winner_index} became inactive before promotion for {url_origin}"
        );
    }

    // Disconnect losing sockets in the background while keeping `selection_guard` and temporary
    // route slot permits held until their TCP/WS teardown completes.
    tokio::spawn(async move {
        disconnect_candidates(losers, selection_guard, extra_permits).await;
    });

    let _ = winner.active_handler.set(message_handler);
    winner.route_state.store(ROUTE_ACTIVE, Ordering::Release);
    while probe_rx.try_recv().is_ok() {}

    Ok((winner.client, winner.promoter))
}

async fn send_probe_text(
    client: &WebSocketClient,
    payload: String,
    message_keys: &[Ustr],
    timeout: Duration,
) -> bool {
    matches!(
        tokio::time::timeout(timeout, client.send_text(payload, Some(message_keys))).await,
        Ok(Ok(()))
    )
}

async fn disconnect_candidates(
    candidates: Vec<ConnectedCandidate>,
    selection_guard: tokio::sync::OwnedMutexGuard<()>,
    extra_permits: Vec<tokio::sync::OwnedSemaphorePermit>,
) {
    join_all(candidates.into_iter().map(|cand| async move {
        cand.client.disconnect().await;
        drop(cand.promoter);
    }))
    .await;
    drop(extra_permits);
    drop(selection_guard);
}

async fn drain_winner_probes(
    probe_rx: &mut mpsc::UnboundedReceiver<(usize, Vec<u8>, Instant)>,
    winner_index: usize,
    pending_unsubs: &mut HashSet<&'static str>,
    pending_pings: &mut VecDeque<Instant>,
    pending_posts: &mut HashMap<u64, Instant>,
) {
    let drain_deadline = tokio::time::Instant::now() + WINNER_DRAIN_BUDGET;
    let mut idle_deadline = tokio::time::Instant::now() + WINNER_DRAIN_IDLE;

    loop {
        let now = tokio::time::Instant::now();
        // Do not exit early on idle while waiting for explicit probe BBO unsubscribe acks;
        // an in-flight BBO frame can otherwise arrive after idle expiry and leak into live data.
        let next_deadline = if pending_unsubs.is_empty() {
            drain_deadline.min(idle_deadline)
        } else {
            drain_deadline
        };
        if now >= next_deadline {
            break;
        }
        match tokio::time::timeout_at(next_deadline, probe_rx.recv()).await {
            Ok(Some((orig_idx, bytes, _))) => {
                if orig_idx != winner_index {
                    continue;
                }
                idle_deadline =
                    (tokio::time::Instant::now() + WINNER_DRAIN_IDLE).min(drain_deadline);
                mark_probe_reply_drained(&bytes, pending_unsubs, pending_pings, pending_posts);
                if pending_unsubs.is_empty() && pending_pings.is_empty() && pending_posts.is_empty()
                {
                    break;
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
}

fn mark_probe_reply_drained(
    bytes: &[u8],
    pending_unsubs: &mut HashSet<&'static str>,
    pings: &mut VecDeque<Instant>,
    posts: &mut HashMap<u64, Instant>,
) {
    let Ok(val) = serde_json::from_slice::<Value>(bytes) else {
        return;
    };
    let Some(channel) = val.get("channel").and_then(Value::as_str) else {
        return;
    };
    match channel {
        "subscriptionResponse" => {
            if let Some(coin) = parse_unsubscribed_bbo_coin(&val) {
                pending_unsubs.remove(coin);
            }
        }
        "pong" => {
            pings.pop_front();
        }
        "post" => {
            if let Some(id) = val
                .get("data")
                .and_then(|d| d.get("id"))
                .and_then(Value::as_u64)
            {
                posts.remove(&id);
            }
        }
        _ => {}
    }
}

pub(super) fn parse_unsubscribed_bbo_coin(val: &Value) -> Option<&str> {
    let data = val.get("data")?;
    if data.get("method").and_then(Value::as_str) != Some("unsubscribe") {
        return None;
    }
    let sub = data.get("subscription")?;
    if sub.get("type").and_then(Value::as_str) != Some("bbo") {
        return None;
    }
    sub.get("coin").and_then(Value::as_str)
}

fn handle_probe_frame(
    slot: usize,
    bytes: &[u8],
    recv_at: Instant,
    pings: &mut VecDeque<Instant>,
    posts: &mut HashMap<u64, Instant>,
    bbo_arrivals: &mut HashMap<BboKey, Vec<(usize, Instant)>>,
    stat: &mut CandidateStats,
) {
    let Ok(val) = serde_json::from_slice::<Value>(bytes) else {
        return;
    };
    let Some(channel) = val.get("channel").and_then(Value::as_str) else {
        return;
    };
    match channel {
        "pong" => {
            if let Some(sent_at) = pings.pop_front() {
                stat.ping_rtts_us
                    .push(recv_at.saturating_duration_since(sent_at).as_micros() as u64);
            }
        }
        "post" => {
            if let Some(id) = val
                .get("data")
                .and_then(|d| d.get("id"))
                .and_then(Value::as_u64)
                && let Some(sent_at) = posts.remove(&id)
            {
                let resp_type = val
                    .get("data")
                    .and_then(|d| d.get("response"))
                    .and_then(|r| r.get("type"))
                    .and_then(Value::as_str);
                if resp_type != Some("error") {
                    stat.post_rtts_us
                        .push(recv_at.saturating_duration_since(sent_at).as_micros() as u64);
                }
            }
        }
        "bbo" => {
            if let Some((key, time_ms)) = parse_bbo_key(&val) {
                stat.bbo_count += 1;
                if let Ok(now_ms) = SystemTime::now().duration_since(UNIX_EPOCH) {
                    let age = (now_ms.as_millis() as i64).saturating_sub(time_ms as i64);
                    stat.bbo_wall_ages_ms.push(age);
                }
                bbo_arrivals.entry(key).or_default().push((slot, recv_at));
            }
        }
        _ => {}
    }
}

pub(super) fn parse_bbo_key(val: &Value) -> Option<(BboKey, u64)> {
    let data = val.get("data")?;
    let coin = data.get("coin").and_then(Value::as_str)?.to_string();
    let time_ms = data.get("time").and_then(Value::as_u64)?;
    if let Some(bbo) = data.get("bbo").and_then(Value::as_array) {
        let bid = bbo
            .first()
            .and_then(|v| v.get("px"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let ask = bbo
            .get(1)
            .and_then(|v| v.get("px"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        return Some(((coin, time_ms, bid, ask), time_ms));
    }
    let bid = data
        .get("bid")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let ask = data
        .get("ask")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    Some(((coin, time_ms, bid, ask), time_ms))
}

pub(super) fn populate_bbo_vs_best(
    arrivals: &HashMap<BboKey, Vec<(usize, Instant)>>,
    stats: &mut [CandidateStats],
) {
    for samples in arrivals.values() {
        let mut seen = HashSet::with_capacity(samples.len());
        let unique: Vec<(usize, Instant)> = samples
            .iter()
            .copied()
            .filter(|(slot, _)| seen.insert(*slot))
            .collect();
        if unique.len() < 2 {
            continue;
        }
        let Some(earliest) = unique.iter().map(|(_, t)| *t).min() else {
            continue;
        };
        for (slot, t) in unique {
            if let Some(stat) = stats.get_mut(slot) {
                stat.bbo_vs_best_us
                    .push(t.saturating_duration_since(earliest).as_micros() as u64);
            }
        }
    }
}

pub(super) fn median_u64(values: &[u64]) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    Some(sorted[sorted.len() / 2])
}

pub(super) fn median_i64(values: &[i64]) -> Option<i64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    Some(sorted[sorted.len() / 2])
}

pub(super) fn pick_winner_slot(mode: WsSelectMode, stats: &[CandidateStats]) -> Option<usize> {
    let max_bbo_common = stats
        .iter()
        .filter(|s| s.active)
        .map(|s| s.bbo_vs_best_us.len())
        .max()
        .unwrap_or(0);
    let max_posts = stats
        .iter()
        .filter(|s| s.active)
        .map(|s| s.post_rtts_us.len())
        .max()
        .unwrap_or(0);

    stats
        .iter()
        .enumerate()
        .filter(|(_, s)| s.active)
        .min_by_key(|&(slot, s)| match mode {
            WsSelectMode::MarketData => {
                let bbo_sufficient =
                    max_bbo_common == 0 || s.bbo_vs_best_us.len() * 2 >= max_bbo_common;
                (
                    !bbo_sufficient,
                    median_u64(&s.bbo_vs_best_us).unwrap_or(u64::MAX),
                    median_i64(&s.bbo_wall_ages_ms).unwrap_or(i64::MAX),
                    median_u64(&s.post_rtts_us).unwrap_or(u64::MAX),
                    median_u64(&s.ping_rtts_us).unwrap_or(u64::MAX),
                    s.connect_us,
                    slot,
                )
            }
            WsSelectMode::ExecutionPost => {
                let post_sufficient = max_posts == 0 || s.post_rtts_us.len() * 2 >= max_posts;
                (
                    !post_sufficient,
                    median_u64(&s.post_rtts_us).unwrap_or(u64::MAX),
                    0_i64,
                    median_u64(&s.ping_rtts_us).unwrap_or(u64::MAX),
                    s.connect_us,
                    0_u64,
                    slot,
                )
            }
        })
        .map(|(slot, _)| slot)
}

fn fmt_opt_ms(us: Option<u64>) -> String {
    us.map_or_else(
        || "-".to_string(),
        |v| format!("{:.2}ms", v as f64 / 1000.0),
    )
}

fn log_selection_summary(
    mode: WsSelectMode,
    target_count: usize,
    connected_count: usize,
    winner_slot: usize,
    connected: &[ConnectedCandidate],
    stats: &[CandidateStats],
) {
    let win_stat = &stats[winner_slot];
    let win_cand = &connected[winner_slot];
    let worst_bbo = stats
        .iter()
        .filter_map(|s| median_u64(&s.bbo_vs_best_us))
        .max();
    let worst_post = stats
        .iter()
        .filter_map(|s| median_u64(&s.post_rtts_us))
        .max();
    let worst_ping = stats
        .iter()
        .filter_map(|s| median_u64(&s.ping_rtts_us))
        .max();
    log::info!(
        "HL WS selection ({mode:?}): connected={connected_count}/{target_count}, winner=#{} \
         (bbo_n={}, vs_best_p50={}, post_p50={}, ping_p50={}, connect={:.1}ms) vs worst \
         (vs_best_p50={}, post_p50={}, ping_p50={})",
        win_cand.index,
        win_stat.bbo_count,
        fmt_opt_ms(median_u64(&win_stat.bbo_vs_best_us)),
        fmt_opt_ms(median_u64(&win_stat.post_rtts_us)),
        fmt_opt_ms(median_u64(&win_stat.ping_rtts_us)),
        win_cand.connect_us as f64 / 1000.0,
        fmt_opt_ms(worst_bbo),
        fmt_opt_ms(worst_post),
        fmt_opt_ms(worst_ping),
    );
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn pick_winner_execution_prefers_lowest_post_rtt() {
        let stats = vec![
            CandidateStats {
                active: true,
                post_rtts_us: vec![50_000, 52_000, 48_000],
                ping_rtts_us: vec![4_000, 5_000],
                connect_us: 10_000,
                ..CandidateStats::default()
            },
            CandidateStats {
                active: true,
                post_rtts_us: vec![6_000, 7_000, 5_500],
                ping_rtts_us: vec![5_000, 6_000],
                connect_us: 25_000,
                ..CandidateStats::default()
            },
            CandidateStats {
                active: false,
                post_rtts_us: vec![1_000],
                ..CandidateStats::default()
            },
        ];

        assert_eq!(
            pick_winner_slot(WsSelectMode::ExecutionPost, &stats),
            Some(1)
        );
    }

    #[rstest]
    fn pick_winner_returns_none_when_no_candidate_is_active() {
        let stats = vec![
            CandidateStats {
                active: false,
                post_rtts_us: vec![1_000],
                ..CandidateStats::default()
            },
            CandidateStats {
                active: false,
                bbo_vs_best_us: vec![0],
                ..CandidateStats::default()
            },
        ];

        assert_eq!(pick_winner_slot(WsSelectMode::ExecutionPost, &stats), None);
        assert_eq!(pick_winner_slot(WsSelectMode::MarketData, &stats), None);
    }

    #[rstest]
    fn handle_probe_frame_ignores_post_error_rtt_but_consumes_pending_id() {
        let sent_at = Instant::now();
        let recv_at = sent_at + Duration::from_millis(5);
        let mut pings = VecDeque::new();
        let mut posts = HashMap::from([(900_000_000_u64, sent_at), (900_000_001_u64, sent_at)]);
        let mut bbo_arrivals = HashMap::new();
        let mut stat = CandidateStats::default();

        let err_frame = json!({
            "channel": "post",
            "data": {
                "id": 900_000_000_u64,
                "response": { "type": "error", "payload": "rate limited" }
            }
        })
        .to_string();
        handle_probe_frame(
            0,
            err_frame.as_bytes(),
            recv_at,
            &mut pings,
            &mut posts,
            &mut bbo_arrivals,
            &mut stat,
        );
        assert!(!posts.contains_key(&900_000_000));
        assert!(stat.post_rtts_us.is_empty());

        let ok_frame = json!({
            "channel": "post",
            "data": {
                "id": 900_000_001_u64,
                "response": { "type": "info", "payload": {"status": "ok"} }
            }
        })
        .to_string();
        handle_probe_frame(
            0,
            ok_frame.as_bytes(),
            recv_at,
            &mut pings,
            &mut posts,
            &mut bbo_arrivals,
            &mut stat,
        );
        assert!(!posts.contains_key(&900_000_001));
        assert_eq!(stat.post_rtts_us.len(), 1);
    }

    #[rstest]
    fn parse_unsubscribed_bbo_coin_matches_bbo_unsubscribe_ack() {
        let ack = json!({
            "channel": "subscriptionResponse",
            "data": {
                "method": "unsubscribe",
                "subscription": { "type": "bbo", "coin": "BTC" }
            }
        });
        assert_eq!(parse_unsubscribed_bbo_coin(&ack), Some("BTC"));

        let sub_ack = json!({
            "channel": "subscriptionResponse",
            "data": {
                "method": "subscribe",
                "subscription": { "type": "bbo", "coin": "BTC" }
            }
        });
        assert_eq!(parse_unsubscribed_bbo_coin(&sub_ack), None);

        let trades_ack = json!({
            "channel": "subscriptionResponse",
            "data": {
                "method": "unsubscribe",
                "subscription": { "type": "trades", "coin": "BTC" }
            }
        });
        assert_eq!(parse_unsubscribed_bbo_coin(&trades_ack), None);
    }

    #[rstest]
    fn pick_winner_market_data_prefers_earliest_bbo_with_coverage() {
        let stats = vec![
            CandidateStats {
                active: true,
                bbo_count: 50,
                bbo_vs_best_us: vec![18_000; 40],
                post_rtts_us: vec![8_000; 3],
                ping_rtts_us: vec![4_000; 3],
                connect_us: 10_000,
                ..CandidateStats::default()
            },
            CandidateStats {
                active: true,
                bbo_count: 1,
                // Sparse 1-sample candidate must not beat candidates with full coverage.
                bbo_vs_best_us: vec![0],
                post_rtts_us: vec![50_000; 3],
                connect_us: 10_000,
                ..CandidateStats::default()
            },
            CandidateStats {
                active: true,
                bbo_count: 48,
                bbo_vs_best_us: vec![2_000; 38],
                post_rtts_us: vec![45_000; 3],
                ping_rtts_us: vec![5_000; 3],
                connect_us: 18_000,
                ..CandidateStats::default()
            },
        ];

        assert_eq!(pick_winner_slot(WsSelectMode::MarketData, &stats), Some(2));
    }

    #[rstest]
    fn parse_bbo_key_handles_official_and_simple_shapes() {
        let official = json!({
            "channel": "bbo",
            "data": {
                "coin": "BTC",
                "time": 1_703_875_200_123_u64,
                "bbo": [
                    {"px": "98450.0", "sz": "1.5", "n": 1},
                    {"px": "98451.0", "sz": "2.0", "n": 1}
                ]
            }
        });
        let (k1, t1) = parse_bbo_key(&official).unwrap();
        assert_eq!(t1, 1_703_875_200_123);
        assert_eq!(
            k1,
            (
                "BTC".to_string(),
                1_703_875_200_123,
                "98450.0".to_string(),
                "98451.0".to_string()
            )
        );

        let simple = json!({
            "channel": "bbo",
            "data": {
                "coin": "ETH",
                "time": 1_703_875_200_456_u64,
                "bid": "3400.5",
                "ask": "3401.0"
            }
        });
        let (k2, t2) = parse_bbo_key(&simple).unwrap();
        assert_eq!(t2, 1_703_875_200_456);
        assert_eq!(
            k2,
            (
                "ETH".to_string(),
                1_703_875_200_456,
                "3400.5".to_string(),
                "3401.0".to_string()
            )
        );
    }

    #[rstest]
    fn socket_endpoint_publisher_isolates_losers_and_fences_generations() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let publisher = SocketEndpointPublisher {
            client_id: ClientId::from("HYPERLIQUID"),
            venue: Some(Venue::from("HYPERLIQUID")),
            endpoint: Ustr::from("hyperliquid-data-streams"),
            sender: Some(tx.into()),
            active_generation: Arc::new(AtomicU64::new(0)),
            publish_lock: Arc::new(Mutex::new(())),
        };

        let (loser_sink, loser_promoter) = publisher.deferred_sink();
        let (winner_sink, winner_promoter) = publisher.deferred_sink();

        // Simulate unpromoted loser transitions directly via gate state.
        loser_promoter.gate.state.lock().last_state = Some(SocketState::Connected);
        drop(loser_sink);
        drop(loser_promoter);
        assert!(rx.try_recv().is_err());

        // Simulate winner buffering Connected before promotion.
        winner_promoter.gate.state.lock().last_state = Some(SocketState::Connected);
        assert!(rx.try_recv().is_err());

        let winner_gate = Arc::clone(&winner_promoter.gate);
        winner_promoter.promote();
        let SystemEvent::SocketState(first) = rx.try_recv().expect("expected Connected");
        assert_eq!(first.state, SystemSocketState::Connected);
        assert!(rx.try_recv().is_err());

        // After invalidation, stale winner transitions must be suppressed even after a
        // subsequent reconnect promotes a new winner (generations are strictly monotonic).
        let generation = winner_gate.state.lock().generation;
        assert!(publisher.is_current(generation));
        publisher.invalidate();
        assert!(!publisher.is_current(generation));

        let (second_sink, second_promoter) = publisher.deferred_sink();
        let second_gate = Arc::clone(&second_promoter.gate);
        second_promoter.gate.state.lock().last_state = Some(SocketState::Connected);
        second_promoter.promote();
        let second_generation = second_gate.state.lock().generation;
        assert!(second_generation > generation);
        assert!(!publisher.is_current(generation));
        assert!(publisher.is_current(second_generation));
        let SystemEvent::SocketState(second) = rx.try_recv().expect("expected second Connected");
        assert_eq!(second.state, SystemSocketState::Connected);
        drop(winner_sink);
        drop(second_sink);
    }
}
