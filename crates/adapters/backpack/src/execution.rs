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

//! Unified live execution client for Backpack Exchange USDC perpetual futures.

use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use ahash::{AHashMap, AHashSet};
use async_trait::async_trait;
use futures_util::stream::{self, StreamExt};
use nautilus_common::{
    clients::ExecutionClient,
    live::runner::{get_exec_event_sender, try_get_exec_event_sender},
    messages::{
        ExecutionReport,
        execution::{
            BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
            GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
            ModifyOrder, QueryAccount, QueryOrder, SubmitOrder,
        },
    },
};
use nautilus_core::{
    Params, UUID4, UnixNanos,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_live::{
    ExecutionClientCore, ExecutionEventEmitter, SocketControlFactory, task::TaskGroup,
};
use nautilus_model::{
    accounts::AccountAny,
    enums::{LiquiditySide, OmsType},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TradeId, Venue, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money},
};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{
    common::{
        consts::{BACKPACK_DISCONNECT_TIMEOUT, BACKPACK_EXEC_STREAM_ENDPOINT, BACKPACK_VENUE},
        credential::BackpackCredential,
        enums::{BackpackOrderStatus, BackpackOrderType, BackpackSide, BackpackTimeInForce},
        parse::{
            micros_to_unix_nanos, parse_utc_datetime_to_unix_nanos, price_from_decimal,
            quantity_from_decimal, signed_millis_to_unix_nanos,
        },
        symbol::instrument_id_to_symbol,
    },
    config::{BackpackExecutionClientConfig, validate_proxy_url, validate_window_ms},
    http::{
        client::{BackpackHttpClient, BackpackRawHttpClient, resolve_instrument_filter},
        error::BackpackHttpError,
        models::{BackpackCancelAllOutcome, BackpackCancelOutcome, BackpackOrder},
        parse::{
            parse_collateral_account_state, parse_fill_report, parse_order_status_report,
            parse_position_status_report,
        },
        query::{BackpackExecuteOrderParams, BackpackOrderTargetParams},
    },
    websocket::{
        client::BackpackWebSocketClient,
        messages::{BackpackWsMessage, BackpackWsOrderUpdate},
    },
};

const PRIVATE_STREAMS: &[&str] = &[
    "account.orderUpdate",
    "account.positionUpdate",
    "account.balanceUpdate",
];

/// Overlap window (ms) subtracted from the last completed fill sweep watermark on reconnect.
const RECONNECT_RECONCILE_OVERLAP_MS: i64 = 5 * 60 * 1_000;

/// Maximum clock skew tolerance (5s) when validating historical candidates against submission time.
const CLIENT_ID_TIME_SKEW_NS: u64 = 5_000_000_000;

/// Bounded concurrency for side-filtered `cancel_all_orders` individual cancel fan-out.
const SIDE_FILTERED_CANCEL_CONCURRENCY: usize = 4;

/// Maximum number of unregistered external orders retained for pre-registration fill reconciliation.
const MAX_PENDING_EXTERNAL_FILL_ORDERS: usize = 2_048;

/// In-memory lifecycle state for one locally submitted or externally registered order.
#[derive(Clone, Debug)]
struct TrackedOrder {
    order: OrderAny,
    numeric_client_id: u32,
    venue_order_id: Option<VenueOrderId>,
    submitted_at: UnixNanos,
    delivered_filled_qty: Decimal,
    accepted: bool,
    terminal: bool,
    pending_terminal: Option<(BackpackOrderStatus, Decimal, UnixNanos)>,
}

/// In-memory bidirectional order identity map, restart collision guard, and per-market fill dedup.
#[derive(Debug)]
struct OrderTracking {
    next_client_id: u32,
    reserved_client_ids: AHashSet<u32>,
    by_client_order_id: AHashMap<ClientOrderId, TrackedOrder>,
    numeric_to_client_order_id: AHashMap<u32, (InstrumentId, ClientOrderId)>,
    venue_to_client_order_id: AHashMap<VenueOrderId, ClientOrderId>,
    seen_fills: AHashSet<(AccountId, InstrumentId, TradeId)>,
    external_fills_by_venue_id: AHashMap<VenueOrderId, Vec<(TradeId, Decimal)>>,
    external_fill_order_fifo: VecDeque<VenueOrderId>,
}

impl Default for OrderTracking {
    fn default() -> Self {
        Self {
            next_client_id: 1,
            reserved_client_ids: AHashSet::new(),
            by_client_order_id: AHashMap::new(),
            numeric_to_client_order_id: AHashMap::new(),
            venue_to_client_order_id: AHashMap::new(),
            seen_fills: AHashSet::new(),
            external_fills_by_venue_id: AHashMap::new(),
            external_fill_order_fifo: VecDeque::new(),
        }
    }
}

impl OrderTracking {
    /// Creates an [`OrderTracking`] instance seeded from wall-clock seconds so restarts do not
    /// immediately walk `1, 2, 3, ...` and collide with recently completed venue orders.
    fn new_time_seeded() -> Self {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1, |d| d.as_secs());
        let seed = ((secs % 3_500_000_000) as u32).max(1);
        Self {
            next_client_id: seed,
            ..Self::default()
        }
    }

    /// Reserves all active `clientId`s observed at startup so freshly allocated IDs cannot
    /// collide with pre-existing resting orders after a process restart.
    fn seed_from_open_orders(
        &mut self,
        account_id: AccountId,
        open_orders: &[BackpackOrder],
        cache_lookup: impl Fn(&VenueOrderId) -> Option<(ClientOrderId, Option<OrderAny>)>,
    ) {
        let mut max_seen = 0_u32;
        for raw in open_orders {
            if let Some(cid) = raw.client_id {
                self.reserved_client_ids.insert(cid);
                max_seen = max_seen.max(cid);
            }
            if let Ok(vid) = VenueOrderId::new_checked(&raw.id)
                && let Some((client_order_id, maybe_order)) = cache_lookup(&vid)
            {
                self.venue_to_client_order_id.insert(vid, client_order_id);
                if let Some(order) = maybe_order {
                    let cid = raw.client_id.unwrap_or(0);
                    if cid != 0 {
                        self.numeric_to_client_order_id
                            .insert(cid, (order.instrument_id(), client_order_id));
                    }
                    let mut cached_tids = AHashSet::new();
                    for tid in order.trade_ids() {
                        cached_tids.insert(*tid);
                        self.seen_fills
                            .insert((account_id, order.instrument_id(), *tid));
                    }
                    let submitted_at = order_created_at_ns(raw).unwrap_or_else(|| order.ts_init());
                    let mut delivered_filled_qty = order.filled_qty().as_decimal();
                    if let Some(ext_fills) = self.external_fills_by_venue_id.remove(&vid) {
                        if self.external_fills_by_venue_id.is_empty() {
                            self.external_fill_order_fifo.clear();
                        }
                        for (tid, qty) in ext_fills {
                            if cached_tids.insert(tid) {
                                delivered_filled_qty += qty;
                            }
                        }
                    }
                    self.by_client_order_id.insert(
                        client_order_id,
                        TrackedOrder {
                            order,
                            numeric_client_id: cid,
                            venue_order_id: Some(vid),
                            submitted_at,
                            delivered_filled_qty,
                            accepted: true,
                            terminal: raw.status.is_terminal(),
                            pending_terminal: None,
                        },
                    );
                }
            }
        }
        if max_seen >= self.next_client_id {
            self.next_client_id = max_seen.saturating_add(1).max(1);
        }
    }

    /// Registers an externally reconciled order so subsequent WS/REST cancels, expiries, and fills
    /// route directly to the reconciled local order.
    fn register_external_order(
        &mut self,
        account_id: AccountId,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        order: Option<OrderAny>,
        ts_init: UnixNanos,
    ) {
        self.venue_to_client_order_id
            .insert(venue_order_id, client_order_id);
        let prior_ext_fills = self
            .external_fills_by_venue_id
            .remove(&venue_order_id)
            .unwrap_or_default();
        if self.external_fills_by_venue_id.is_empty() {
            self.external_fill_order_fifo.clear();
        }
        if let Some(existing) = self.by_client_order_id.get_mut(&client_order_id) {
            existing.venue_order_id = Some(venue_order_id);
            if !prior_ext_fills.is_empty() {
                let mut known_tids: AHashSet<TradeId> =
                    existing.order.trade_ids().into_iter().copied().collect();
                for (tid, qty) in prior_ext_fills {
                    if known_tids.insert(tid) {
                        existing.delivered_filled_qty += qty;
                    }
                }
            }
            return;
        }
        if let Some(order) = order {
            let mut cached_tids = AHashSet::new();
            for tid in order.trade_ids() {
                cached_tids.insert(*tid);
                self.seen_fills
                    .insert((account_id, order.instrument_id(), *tid));
            }
            let mut delivered = order.filled_qty().as_decimal();
            for (tid, qty) in prior_ext_fills {
                if cached_tids.insert(tid) {
                    delivered += qty;
                }
            }
            let terminal = order.is_closed();
            self.by_client_order_id.insert(
                client_order_id,
                TrackedOrder {
                    order,
                    numeric_client_id: 0,
                    venue_order_id: Some(venue_order_id),
                    submitted_at: ts_init,
                    delivered_filled_qty: delivered,
                    accepted: true,
                    terminal,
                    pending_terminal: None,
                },
            );
        }
    }

    /// Allocates a collision-free `u32` `clientId` for a new order and records its submission time.
    fn register_submission(
        &mut self,
        order: OrderAny,
        submitted_at: UnixNanos,
    ) -> anyhow::Result<u32> {
        let mut attempts = 0_u32;
        let numeric = loop {
            let candidate = self.next_client_id;
            self.next_client_id = self.next_client_id.wrapping_add(1).max(1);
            if !self.reserved_client_ids.contains(&candidate)
                && !self.numeric_to_client_order_id.contains_key(&candidate)
            {
                break candidate;
            }
            attempts = attempts.saturating_add(1);
            anyhow::ensure!(
                attempts < 10_000,
                "exhausted Backpack numeric clientId space"
            );
        };

        let client_order_id = order.client_order_id();
        let instrument_id = order.instrument_id();
        self.reserved_client_ids.insert(numeric);
        self.numeric_to_client_order_id
            .insert(numeric, (instrument_id, client_order_id));
        self.by_client_order_id.insert(
            client_order_id,
            TrackedOrder {
                order,
                numeric_client_id: numeric,
                venue_order_id: None,
                submitted_at,
                delivered_filled_qty: Decimal::ZERO,
                accepted: false,
                terminal: false,
                pending_terminal: None,
            },
        );
        Ok(numeric)
    }

    /// Rolls back a local registration if command admission failed before dispatching the HTTP task.
    fn rollback_submission(&mut self, client_order_id: ClientOrderId) {
        if let Some(tracked) = self.by_client_order_id.remove(&client_order_id) {
            if tracked.numeric_client_id != 0 {
                self.numeric_to_client_order_id
                    .remove(&tracked.numeric_client_id);
                self.reserved_client_ids.remove(&tracked.numeric_client_id);
            }
            if let Some(vid) = tracked.venue_order_id {
                self.venue_to_client_order_id.remove(&vid);
            }
        }
    }

    /// Binds a venue order ID to a locally tracked order.
    fn bind_venue_order_id(
        &mut self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
    ) {
        self.venue_to_client_order_id
            .insert(venue_order_id, client_order_id);
        if let Some(tracked) = self.by_client_order_id.get_mut(&client_order_id) {
            tracked.venue_order_id = Some(venue_order_id);
        }
    }

    /// Resolves a verified `ClientOrderId` using `venue_order_id` first, or `(client_id, instrument_id)`
    /// verified against the tracked order's instrument, bound venue ID, and submission timestamp.
    fn resolve_client_order_id(
        &self,
        venue_order_id: Option<VenueOrderId>,
        numeric_client_id: Option<u32>,
        instrument_id: InstrumentId,
        candidate_ts: Option<UnixNanos>,
    ) -> Option<ClientOrderId> {
        if let Some(vid) = venue_order_id
            && let Some(&coid) = self.venue_to_client_order_id.get(&vid)
        {
            if let Some(tracked) = self.by_client_order_id.get(&coid)
                && tracked.order.instrument_id() != instrument_id
            {
                return None;
            }
            return Some(coid);
        }

        if let Some(cid) = numeric_client_id
            && let Some(&(tracked_inst, coid)) = self.numeric_to_client_order_id.get(&cid)
            && tracked_inst == instrument_id
            && let Some(tracked) = self.by_client_order_id.get(&coid)
        {
            if let (Some(bound_vid), Some(msg_vid)) = (tracked.venue_order_id, venue_order_id)
                && bound_vid != msg_vid
            {
                return None;
            }
            // For an unbound submission (no venue ID yet), reject stale historical records
            // created before this submission so a reused numeric clientId after restart cannot
            // misattribute old orders or fills.
            if tracked.venue_order_id.is_none()
                && let Some(ts) = candidate_ts
            {
                let floor = tracked
                    .submitted_at
                    .as_u64()
                    .saturating_sub(CLIENT_ID_TIME_SKEW_NS);
                if ts.as_u64() < floor {
                    return None;
                }
            }
            return Some(coid);
        }

        None
    }

    fn get_tracked(&self, client_order_id: &ClientOrderId) -> Option<TrackedOrder> {
        self.by_client_order_id.get(client_order_id).cloned()
    }

    fn delivered_filled_qty(&self, client_order_id: &ClientOrderId) -> Decimal {
        self.by_client_order_id
            .get(client_order_id)
            .map_or(Decimal::ZERO, |t| t.delivered_filled_qty)
    }

    fn mark_accepted(
        &mut self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
    ) -> Option<OrderAny> {
        self.venue_to_client_order_id
            .insert(venue_order_id, client_order_id);
        let tracked = self.by_client_order_id.get_mut(&client_order_id)?;
        tracked.venue_order_id = Some(venue_order_id);
        if tracked.accepted {
            return None;
        }
        tracked.accepted = true;
        Some(tracked.order.clone())
    }

    /// Marks an order terminal and returns `(order, needs_accept_first)` if it was not already
    /// terminal.
    fn mark_terminal(
        &mut self,
        client_order_id: ClientOrderId,
        venue_order_id: Option<VenueOrderId>,
    ) -> Option<(OrderAny, bool)> {
        if let Some(vid) = venue_order_id {
            self.venue_to_client_order_id.insert(vid, client_order_id);
        }
        let tracked = self.by_client_order_id.get_mut(&client_order_id)?;
        if let Some(vid) = venue_order_id {
            tracked.venue_order_id = Some(vid);
        }
        if tracked.terminal {
            return None;
        }
        let needs_accept = !tracked.accepted;
        tracked.accepted = true;
        tracked.terminal = true;
        tracked.pending_terminal = None;
        Some((tracked.order.clone(), needs_accept))
    }

    /// Records a deferred terminal status (`Cancelled` / `Expired`) waiting for authoritative fills.
    fn set_pending_terminal(
        &mut self,
        client_order_id: ClientOrderId,
        status: BackpackOrderStatus,
        required_exec_qty: Decimal,
        ts_terminal: UnixNanos,
    ) {
        if let Some(tracked) = self.by_client_order_id.get_mut(&client_order_id)
            && !tracked.terminal
        {
            tracked.pending_terminal = Some((status, required_exec_qty, ts_terminal));
        }
    }

    /// Consumes and finalizes a deferred terminal transition once cumulative delivered fills reach
    /// its required venue execution quantity.
    fn take_ready_pending_terminal(
        &mut self,
        client_order_id: ClientOrderId,
        venue_order_id: Option<VenueOrderId>,
    ) -> Option<(OrderAny, BackpackOrderStatus, UnixNanos, bool)> {
        let (status, required_qty, ts_terminal) = self
            .by_client_order_id
            .get(&client_order_id)?
            .pending_terminal?;
        if self.delivered_filled_qty(&client_order_id) < required_qty {
            return None;
        }
        let (order, needs_accept) = self.mark_terminal(client_order_id, venue_order_id)?;
        Some((order, status, ts_terminal, needs_accept))
    }

    /// Atomically claims `(account_id, instrument_id, trade_id)` before emitting a fill event and
    /// increments the tracked order's cumulative delivered fill quantity under the same lock.
    fn claim_fill(
        &mut self,
        account_id: AccountId,
        instrument_id: InstrumentId,
        trade_id: TradeId,
        client_order_id: Option<ClientOrderId>,
        fill_qty: Decimal,
    ) -> bool {
        if !self
            .seen_fills
            .insert((account_id, instrument_id, trade_id))
        {
            return false;
        }
        if let Some(coid) = client_order_id
            && let Some(tracked) = self.by_client_order_id.get_mut(&coid)
        {
            tracked.delivered_filled_qty += fill_qty;
        }
        true
    }

    fn has_seen_fill(
        &self,
        account_id: AccountId,
        instrument_id: InstrumentId,
        trade_id: TradeId,
    ) -> bool {
        self.seen_fills
            .contains(&(account_id, instrument_id, trade_id))
    }

    /// Advances a tracked order's `delivered_filled_qty` to at least the sum of unique venue fills
    /// already recorded in `seen_fills` (for example, external fills dispatched before registration
    /// whose pending-order entry was evicted under FIFO cap) without re-emitting any fill.
    fn sync_delivered_qty_from_seen_fills(
        &mut self,
        account_id: AccountId,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        venue_fills: &[(TradeId, Decimal)],
    ) {
        let mut unique_tids = AHashSet::new();
        let mut confirmed_qty = Decimal::ZERO;
        for &(tid, qty) in venue_fills {
            if unique_tids.insert(tid)
                && self.seen_fills.contains(&(account_id, instrument_id, tid))
            {
                confirmed_qty += qty;
            }
        }
        if let Some(tracked) = self.by_client_order_id.get_mut(&client_order_id)
            && confirmed_qty > tracked.delivered_filled_qty
        {
            tracked.delivered_filled_qty = confirmed_qty;
        }
    }

    /// Atomically claims an external fill prior to `register_external_order` and preserves its
    /// per-trade quantity by `venue_order_id` (bounded FIFO) so subsequent registration merges
    /// non-overlapping fills accurately without unbounded memory growth.
    fn claim_external_fill(
        &mut self,
        account_id: AccountId,
        instrument_id: InstrumentId,
        venue_order_id: VenueOrderId,
        trade_id: TradeId,
        fill_qty: Decimal,
    ) -> bool {
        if !self
            .seen_fills
            .insert((account_id, instrument_id, trade_id))
        {
            return false;
        }
        if let Some(fills) = self.external_fills_by_venue_id.get_mut(&venue_order_id) {
            fills.push((trade_id, fill_qty));
        } else {
            if self.external_fill_order_fifo.len() >= MAX_PENDING_EXTERNAL_FILL_ORDERS * 2 {
                self.external_fill_order_fifo
                    .retain(|id| self.external_fills_by_venue_id.contains_key(id));
            }
            while self.external_fills_by_venue_id.len() >= MAX_PENDING_EXTERNAL_FILL_ORDERS {
                let Some(oldest) = self.external_fill_order_fifo.pop_front() else {
                    break;
                };
                self.external_fills_by_venue_id.remove(&oldest);
            }
            self.external_fills_by_venue_id
                .insert(venue_order_id, vec![(trade_id, fill_qty)]);
            self.external_fill_order_fifo.push_back(venue_order_id);
        }
        true
    }
}

/// Live execution client for Backpack Exchange USDC perpetual futures.
#[derive(Debug)]
pub struct BackpackExecutionClient {
    core: ExecutionClientCore,
    clock: &'static AtomicTime,
    config: BackpackExecutionClientConfig,
    emitter: ExecutionEventEmitter,
    http_client: BackpackHttpClient,
    ws_client: BackpackWebSocketClient,
    tasks: TaskGroup,
    cancellation_token: CancellationToken,
    tracking: Arc<Mutex<OrderTracking>>,
    last_fill_reconcile_ms: Arc<AtomicI64>,
    collateral_refresh_tx: Option<mpsc::Sender<()>>,
}

impl BackpackExecutionClient {
    /// Creates a new [`BackpackExecutionClient`].
    ///
    /// # Errors
    ///
    /// Returns an error if configuration or Ed25519 credentials fail validation.
    pub fn new(
        core: ExecutionClientCore,
        config: BackpackExecutionClientConfig,
    ) -> anyhow::Result<Self> {
        validate_proxy_url(config.proxy_url.as_ref())?;
        let window = validate_window_ms(config.window_ms)?;
        let _ = resolve_instrument_filter(&config.instrument_provider, *BACKPACK_VENUE)?;

        let credential =
            BackpackCredential::resolve(config.api_key.as_ref(), config.api_secret.as_ref())?;

        let clock = get_atomic_clock_realtime();
        let mut emitter = ExecutionEventEmitter::new(
            clock,
            core.trader_id,
            core.account_id,
            core.account_type,
            core.base_currency,
        );
        if let Some(sender) = try_get_exec_event_sender() {
            emitter.set_sender(sender);
        }

        let proxy = config
            .proxy_url
            .as_ref()
            .map(|v| v.expose_secret().to_owned());
        let raw_http = BackpackRawHttpClient::new(
            config.environment,
            Some(config.http_url()),
            config.http_timeout_secs,
            proxy,
            Some(credential.clone()),
            window,
        )?;
        let http_client = BackpackHttpClient::from_raw(raw_http);

        let socket_factory = SocketControlFactory::new(core.client_id, Some(core.venue));
        let ws_client = BackpackWebSocketClient::new(
            config.ws_url(),
            Some(credential),
            window,
            config.transport_backend,
            config.ws_timeout_secs,
            config.proxy_url.clone(),
        )
        .with_socket_control(socket_factory.control(BACKPACK_EXEC_STREAM_ENDPOINT));

        let tasks = TaskGroup::new();
        let cancellation_token = tasks.cancellation_token();
        let now_ms = current_unix_ms();

        Ok(Self {
            core,
            clock,
            config,
            emitter,
            http_client,
            ws_client,
            tasks,
            cancellation_token,
            tracking: Arc::new(Mutex::new(OrderTracking::new_time_seeded())),
            last_fill_reconcile_ms: Arc::new(AtomicI64::new(now_ms)),
            collateral_refresh_tx: None,
        })
    }

    fn try_spawn_task<F>(&self, future: F) -> anyhow::Result<()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        self.tasks
            .spawn(future)
            .map_err(|e| anyhow::anyhow!("Backpack execution client task admission rejected: {e}"))
    }

    async fn refresh_account_state(&self) -> anyhow::Result<()> {
        let collateral = self.http_client.raw().get_collateral().await?;
        let (balances, margins) = parse_collateral_account_state(&collateral)?;
        let ts_event = self.clock.get_time_ns();
        self.emitter
            .emit_account_state(balances, margins, true, ts_event, None);
        Ok(())
    }

    fn resolve_report_client_order_id(
        &self,
        venue_order_id: Option<VenueOrderId>,
        numeric_client_id: Option<u32>,
        instrument_id: InstrumentId,
        candidate_ts: Option<UnixNanos>,
    ) -> Option<ClientOrderId> {
        if let Some(coid) = self.tracking.lock().resolve_client_order_id(
            venue_order_id,
            numeric_client_id,
            instrument_id,
            candidate_ts,
        ) {
            return Some(coid);
        }
        if let Some(vid) = venue_order_id {
            let cache = self.core.cache();
            if let Some(&coid) = cache.client_order_id(&vid) {
                return Some(coid);
            }
        }
        None
    }

    fn spawn_collateral_refresh_worker(&mut self) -> anyhow::Result<mpsc::Sender<()>> {
        let (tx, mut rx) = mpsc::channel::<()>(1);
        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let cancel = self.cancellation_token.clone();

        self.try_spawn_task(async move {
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    item = rx.recv() => {
                        if item.is_none() {
                            break;
                        }
                    }
                }

                let fetch = tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    res = http.raw().get_collateral() => res,
                };
                if cancel.is_cancelled() {
                    break;
                }

                match fetch {
                    Ok(collateral) => match parse_collateral_account_state(&collateral) {
                        Ok((balances, margins)) => {
                            emitter.emit_account_state(
                                balances,
                                margins,
                                true,
                                clock.get_time_ns(),
                                None,
                            );
                        }
                        Err(e) => {
                            log::warn!("Backpack collateral parse failed: {e}");
                        }
                    },
                    Err(e) => {
                        log::warn!("Backpack collateral refresh failed: {e}");
                    }
                }
            }
        })?;

        self.collateral_refresh_tx = Some(tx.clone());
        Ok(tx)
    }

    fn spawn_private_ws_consumer(
        &self,
        mut rx: mpsc::UnboundedReceiver<BackpackWsMessage>,
        collateral_tx: mpsc::Sender<()>,
    ) -> anyhow::Result<()> {
        let emitter = self.emitter.clone();
        let http = self.http_client.clone();
        let tracking = Arc::clone(&self.tracking);
        let last_fill_reconcile_ms = Arc::clone(&self.last_fill_reconcile_ms);
        let account_id = self.core.account_id;
        let clock = self.clock;
        let cancel = self.cancellation_token.clone();

        self.try_spawn_task(async move {
            loop {
                let msg = tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    item = rx.recv() => match item {
                        Some(m) => m,
                        None => break,
                    }
                };

                match msg {
                    BackpackWsMessage::Reconnected { epoch } => {
                        log::info!(
                            "Backpack private WS reconnected (epoch={epoch}); reconciling orders and fills"
                        );
                        reconcile_after_reconnect(
                            &http,
                            &emitter,
                            &tracking,
                            &last_fill_reconcile_ms,
                            account_id,
                            clock,
                        )
                        .await;
                        // Refresh cross-margin collateral in case balanceUpdate was missed while disconnected.
                        let _ = collateral_tx.try_send(());
                    }
                    BackpackWsMessage::OrderUpdate(update) => {
                        handle_ws_order_update(
                            &update,
                            &http,
                            &emitter,
                            &tracking,
                            account_id,
                            clock,
                        );
                    }
                    BackpackWsMessage::BalanceUpdate { .. } => {
                        // Coalesce cross-margin collateral refreshes off the private WS loop so
                        // REST latency never head-of-line blocks orderUpdate/orderFill dispatch.
                        let _ = collateral_tx.try_send(());
                    }
                    BackpackWsMessage::PositionUpdate { update, ts_event } => {
                        log::debug!(
                            "Backpack private positionUpdate: symbol={} qty={} entry={} ts={}",
                            update.s,
                            update.q,
                            update.B,
                            ts_event
                        );
                    }
                    BackpackWsMessage::Quote(_)
                    | BackpackWsMessage::Depth(_)
                    | BackpackWsMessage::Trade(_) => {}
                    BackpackWsMessage::MarkBundle { .. } => {}
                }
            }
        })
    }
}

fn current_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn build_ws_order_status_report(
    update: &BackpackWsOrderUpdate,
    account_id: AccountId,
    instrument: &InstrumentAny,
    client_order_id: Option<ClientOrderId>,
    venue_order_id: VenueOrderId,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
) -> Option<OrderStatusReport> {
    let size_precision = instrument.size_precision();
    let price_precision = instrument.price_precision();
    let qty_dec = update.q.unwrap_or(update.z);
    let quantity = quantity_from_decimal(qty_dec, size_precision).ok()?;
    let filled_qty = quantity_from_decimal(update.z, size_precision).ok()?;

    let mut report = OrderStatusReport::new(
        account_id,
        instrument.id(),
        client_order_id,
        venue_order_id,
        Some(update.S.to_nautilus()),
        update.o.to_nautilus(),
        update.f.to_nautilus(),
        update.X.to_nautilus(),
        quantity,
        filled_qty,
        ts_event,
        ts_event,
        ts_init,
        Some(UUID4::new()),
    );
    if let Some(price_dec) = update.p
        && let Ok(price) = price_from_decimal(price_dec, price_precision)
    {
        report.price = Some(price);
    }
    if update.z > Decimal::ZERO {
        report.avg_px = Some(update.Z / update.z);
    }
    report.post_only = update.y.unwrap_or(false);
    report.reduce_only = update.r;
    report.cancel_reason = update.R.clone();
    Some(report)
}

fn handle_ws_order_update(
    update: &BackpackWsOrderUpdate,
    http: &BackpackHttpClient,
    emitter: &ExecutionEventEmitter,
    tracking: &Arc<Mutex<OrderTracking>>,
    account_id: AccountId,
    clock: &'static AtomicTime,
) {
    let Some(instrument) = http.get_instrument_by_symbol(&update.s) else {
        log::debug!(
            "Ignoring Backpack orderUpdate for uncached symbol {}",
            update.s
        );
        return;
    };
    let instrument_id = instrument.id();
    let Ok(venue_order_id) = VenueOrderId::new_checked(&update.i) else {
        log::warn!("Invalid Backpack venue order id in WS update: {}", update.i);
        return;
    };
    let ts_init = clock.get_time_ns();
    let ts_event = micros_to_unix_nanos(update.T).unwrap_or(ts_init);

    // Hold the tracking mutex across ownership resolution, fill/state claiming, and non-blocking
    // unbounded channel emission so concurrent `register_external_order` / REST reconciliation
    // cannot interleave between checking ownership and recording an external fill.
    let mut guard = tracking.lock();
    let client_order_id = guard.resolve_client_order_id(
        Some(venue_order_id),
        update.c,
        instrument_id,
        Some(ts_event),
    );
    let is_tracked =
        client_order_id.is_some_and(|coid| guard.by_client_order_id.contains_key(&coid));

    let Some(coid) = client_order_id.filter(|_| is_tracked) else {
        // External or cache-only order: forward authoritative fill or status report.
        if update.e == "orderFill"
            && let (Some(trade_num), Some(last_qty_dec), Some(last_px_dec), Some(is_maker)) =
                (update.t, update.l, update.L, update.m)
            && let Ok(trade_id) = TradeId::new_checked(trade_num.to_string())
            && let (Ok(last_qty), Ok(last_px)) = (
                quantity_from_decimal(last_qty_dec, instrument.size_precision()),
                price_from_decimal(last_px_dec, instrument.price_precision()),
            )
            && !guard.has_seen_fill(account_id, instrument_id, trade_id)
        {
            let fee_currency = update
                .N
                .as_deref()
                .map_or_else(Currency::USDC, Currency::get_or_create_crypto);
            let commission = Money::from_decimal(update.n.unwrap_or(Decimal::ZERO), fee_currency)
                .unwrap_or_else(|_| Money::zero(fee_currency));
            let liq = if is_maker {
                LiquiditySide::Maker
            } else {
                LiquiditySide::Taker
            };
            let report = FillReport::new(
                account_id,
                instrument_id,
                venue_order_id,
                trade_id,
                update.S.to_nautilus(),
                last_qty,
                last_px,
                commission,
                liq,
                client_order_id,
                None,
                ts_event,
                ts_init,
                None,
            );
            match emitter.try_send_execution_report(ExecutionReport::Fill(Box::new(report))) {
                Ok(()) => {
                    guard.claim_external_fill(
                        account_id,
                        instrument_id,
                        venue_order_id,
                        trade_id,
                        last_qty_dec,
                    );
                }
                Err(e) => {
                    log::warn!(
                        "Failed to dispatch Backpack external FillReport (venue_order_id={venue_order_id}, trade_id={trade_id}); leaving fill unclaimed for recovery: {e}"
                    );
                }
            }
        } else if matches!(
            update.e.as_str(),
            "orderAccepted" | "orderCancelled" | "orderExpired" | "orderModified"
        ) && let Some(report) = build_ws_order_status_report(
            update,
            account_id,
            &instrument,
            client_order_id,
            venue_order_id,
            ts_event,
            ts_init,
        ) {
            emitter.send_order_status_report(report);
        }
        return;
    };

    match update.e.as_str() {
        "orderAccepted" => {
            if let Some(order) = guard.mark_accepted(coid, venue_order_id) {
                emitter.emit_order_accepted(&order, venue_order_id, ts_event);
            }
        }
        "orderFill" => {
            let (Some(trade_num), Some(last_qty_dec), Some(last_px_dec), Some(is_maker)) =
                (update.t, update.l, update.L, update.m)
            else {
                log::warn!(
                    "Backpack orderFill missing authoritative fill fields for venue_order_id={venue_order_id}"
                );
                return;
            };
            let Ok(trade_id) = TradeId::new_checked(trade_num.to_string()) else {
                return;
            };
            let Ok(last_qty) = quantity_from_decimal(last_qty_dec, instrument.size_precision())
            else {
                return;
            };
            let Ok(last_px) = price_from_decimal(last_px_dec, instrument.price_precision()) else {
                return;
            };
            let fee_currency = update.N.as_deref().map_or_else(
                || instrument.quote_currency(),
                Currency::get_or_create_crypto,
            );
            let commission = update
                .n
                .and_then(|fee| Money::from_decimal(fee, fee_currency).ok());
            let liquidity_side = if is_maker {
                LiquiditySide::Maker
            } else {
                LiquiditySide::Taker
            };

            if let Some(order) = guard.mark_accepted(coid, venue_order_id) {
                emitter.emit_order_accepted(&order, venue_order_id, ts_event);
            }
            if !guard.claim_fill(
                account_id,
                instrument_id,
                trade_id,
                Some(coid),
                last_qty_dec,
            ) {
                return;
            }
            if let Some(order) = guard.get_tracked(&coid).map(|t| t.order) {
                emitter.emit_order_filled(
                    &order,
                    venue_order_id,
                    None,
                    trade_id,
                    last_qty,
                    last_px,
                    instrument.quote_currency(),
                    commission,
                    liquidity_side,
                    ts_event,
                );
            }
            if update.X == BackpackOrderStatus::Filled
                && let Some(t) = guard.by_client_order_id.get_mut(&coid)
                && t.delivered_filled_qty >= update.z
            {
                t.terminal = true;
                t.pending_terminal = None;
            } else if let Some((term_order, term_status, term_ts, needs_accept)) =
                guard.take_ready_pending_terminal(coid, Some(venue_order_id))
            {
                if needs_accept {
                    emitter.emit_order_accepted(&term_order, venue_order_id, term_ts);
                }
                match term_status {
                    BackpackOrderStatus::Cancelled => {
                        emitter.emit_order_canceled(&term_order, Some(venue_order_id), term_ts);
                    }
                    BackpackOrderStatus::Expired => {
                        emitter.emit_order_expired(&term_order, Some(venue_order_id), term_ts);
                    }
                    _ => {}
                }
            }
        }
        "orderCancelled" => {
            if guard.delivered_filled_qty(&coid) >= update.z {
                if let Some((order, needs_accept)) = guard.mark_terminal(coid, Some(venue_order_id))
                {
                    if needs_accept {
                        emitter.emit_order_accepted(&order, venue_order_id, ts_event);
                    }
                    emitter.emit_order_canceled(&order, Some(venue_order_id), ts_event);
                }
            } else {
                guard.set_pending_terminal(
                    coid,
                    BackpackOrderStatus::Cancelled,
                    update.z,
                    ts_event,
                );
                if let Some(report) = build_ws_order_status_report(
                    update,
                    account_id,
                    &instrument,
                    Some(coid),
                    venue_order_id,
                    ts_event,
                    ts_init,
                ) {
                    emitter.send_order_with_fills(report, Vec::new());
                }
            }
        }
        "orderExpired" => {
            if guard.delivered_filled_qty(&coid) >= update.z {
                if let Some((order, needs_accept)) = guard.mark_terminal(coid, Some(venue_order_id))
                {
                    if needs_accept {
                        emitter.emit_order_accepted(&order, venue_order_id, ts_event);
                    }
                    emitter.emit_order_expired(&order, Some(venue_order_id), ts_event);
                }
            } else {
                guard.set_pending_terminal(coid, BackpackOrderStatus::Expired, update.z, ts_event);
                if let Some(report) = build_ws_order_status_report(
                    update,
                    account_id,
                    &instrument,
                    Some(coid),
                    venue_order_id,
                    ts_event,
                    ts_init,
                ) {
                    emitter.send_order_with_fills(report, Vec::new());
                }
            }
        }
        "orderModified" => {
            if let Some(tracked) = guard.get_tracked(&coid) {
                let qty = update
                    .q
                    .and_then(|q| quantity_from_decimal(q, instrument.size_precision()).ok())
                    .unwrap_or_else(|| tracked.order.quantity());
                let price = update
                    .p
                    .and_then(|p| price_from_decimal(p, instrument.price_precision()).ok())
                    .or_else(|| tracked.order.price());
                emitter.emit_order_updated(
                    &tracked.order,
                    venue_order_id,
                    qty,
                    price,
                    None,
                    None,
                    ts_event,
                );
            }
        }
        other => {
            log::debug!("Ignoring unhandled Backpack orderUpdate event type: {other}");
        }
    }
}

/// Checks whether a venue order unambiguously matches a locally tracked submission that does not
/// yet have a bound `venue_order_id`.
fn matches_tracked_order_candidate(
    raw: &BackpackOrder,
    tracked: &TrackedOrder,
    symbol: &str,
) -> bool {
    if tracked.numeric_client_id == 0 || raw.symbol != symbol {
        return false;
    }
    if raw.client_id != Some(tracked.numeric_client_id) {
        return false;
    }
    if raw.side.to_nautilus() != tracked.order.order_side()
        || raw.order_type.to_nautilus() != tracked.order.order_type()
    {
        return false;
    }
    if let Some(raw_qty) = raw.quantity
        && raw_qty != tracked.order.quantity().as_decimal()
    {
        return false;
    }
    let Some(created_ns) = order_created_at_ns(raw) else {
        return false;
    };
    let floor = tracked
        .submitted_at
        .as_u64()
        .saturating_sub(CLIENT_ID_TIME_SKEW_NS);
    created_ns.as_u64() >= floor
}

/// Returns `Some(order)` only when exactly one order matches `tracked` unambiguously.
fn find_unambiguous_candidate(
    orders: &[BackpackOrder],
    tracked: &TrackedOrder,
    symbol: &str,
) -> Option<BackpackOrder> {
    let mut matched: Option<&BackpackOrder> = None;
    for raw in orders {
        if matches_tracked_order_candidate(raw, tracked, symbol) {
            if matched.is_some() {
                // Ambiguous duplicate clientId match; refuse to guess.
                return None;
            }
            matched = Some(raw);
        }
    }
    matched.cloned()
}

/// Shared REST order lookup used by `query_order`, `generate_order_status_report`, and reconnect
/// reconciliation. Probes resting orders first, then falls back to verified order history on 404.
async fn lookup_order_on_venue(
    http: &BackpackHttpClient,
    symbol: &str,
    venue_order_id: Option<VenueOrderId>,
    tracked: Option<&TrackedOrder>,
) -> Result<Option<BackpackOrder>, BackpackHttpError> {
    let numeric_cid = tracked.map(|t| t.numeric_client_id).filter(|&id| id != 0);

    let target = if let Some(vid) = venue_order_id {
        BackpackOrderTargetParams::by_order_id(symbol, vid.to_string())
    } else if let Some(cid) = numeric_cid {
        BackpackOrderTargetParams::by_client_id(symbol, cid)
    } else {
        return Ok(None);
    };

    match http.raw().get_open_order(&target).await {
        Ok(order) => {
            if venue_order_id.is_some()
                || tracked.is_some_and(|t| matches_tracked_order_candidate(&order, t, symbol))
            {
                Ok(Some(order))
            } else {
                Ok(None)
            }
        }
        Err(e) if e.is_not_found() => {
            let vid_str = venue_order_id.map(|v| v.to_string());
            let (history, _) = http
                .raw()
                .get_order_history(Some(symbol), vid_str.as_deref())
                .await?;
            if let Some(vid) = venue_order_id {
                Ok(history.into_iter().find(|o| o.id == vid.as_str()))
            } else if let Some(t) = tracked {
                Ok(find_unambiguous_candidate(&history, t, symbol))
            } else {
                Ok(None)
            }
        }
        Err(e) => Err(e),
    }
}

/// Recovers any missing authoritative fills for a REST order snapshot by targeted `orderId`
/// query before emitting dependent `Canceled` / `Expired` transitions or marking the order
/// terminal. Honors `requires_authoritative_fills() == true`.
async fn reconcile_rest_order_state(
    raw: &BackpackOrder,
    coid: ClientOrderId,
    http: &BackpackHttpClient,
    emitter: &ExecutionEventEmitter,
    tracking: &Arc<Mutex<OrderTracking>>,
    account_id: AccountId,
    clock: &'static AtomicTime,
) {
    let Ok(vid) = VenueOrderId::new_checked(&raw.id) else {
        log::error!("Invalid Backpack venue order ID in REST order: {}", raw.id);
        return;
    };
    let Some(inst) = http.get_instrument_by_symbol(&raw.symbol) else {
        return;
    };
    let ts_init = clock.get_time_ns();
    let ts_accept = order_created_at_ns(raw).unwrap_or(ts_init);

    {
        let mut guard = tracking.lock();
        guard.bind_venue_order_id(coid, vid);
        if let Some(order) = guard.mark_accepted(coid, vid) {
            emitter.emit_order_accepted(&order, vid, ts_accept);
        }
    }

    let venue_exec_qty = raw.executed_quantity.unwrap_or(Decimal::ZERO);
    let delivered_before = tracking.lock().delivered_filled_qty(&coid);
    if venue_exec_qty > delivered_before {
        match http
            .raw()
            .get_fill_history(Some(&raw.symbol), Some(&raw.id), None, None)
            .await
        {
            Ok((fills, _)) => {
                let mut venue_fills = Vec::new();
                // Venue returns descending order; replay chronologically.
                for fill in fills.into_iter().rev().filter(|f| f.order_id == raw.id) {
                    let Some(raw_tid) = fill.trade_id else {
                        continue;
                    };
                    let Ok(trade_id) = TradeId::new_checked(raw_tid.to_string()) else {
                        continue;
                    };
                    venue_fills.push((trade_id, fill.quantity));
                    let Ok(last_qty) = quantity_from_decimal(fill.quantity, inst.size_precision())
                    else {
                        continue;
                    };
                    let Ok(last_px) = price_from_decimal(fill.price, inst.price_precision()) else {
                        continue;
                    };
                    let fee_ccy = Currency::get_or_create_crypto(&fill.fee_symbol);
                    let comm = Money::from_decimal(fill.fee, fee_ccy).ok();
                    let liq = if fill.is_maker {
                        LiquiditySide::Maker
                    } else {
                        LiquiditySide::Taker
                    };
                    let fill_ts =
                        parse_utc_datetime_to_unix_nanos(&fill.timestamp).unwrap_or(ts_init);

                    let mut guard = tracking.lock();
                    if !guard.claim_fill(account_id, inst.id(), trade_id, Some(coid), fill.quantity)
                    {
                        continue;
                    }
                    if let Some(order) = guard.get_tracked(&coid).map(|t| t.order) {
                        emitter.emit_order_filled(
                            &order,
                            vid,
                            None,
                            trade_id,
                            last_qty,
                            last_px,
                            inst.quote_currency(),
                            comm,
                            liq,
                            fill_ts,
                        );
                    }
                    if let Some((term_order, term_status, term_ts, needs_accept)) =
                        guard.take_ready_pending_terminal(coid, Some(vid))
                    {
                        if needs_accept {
                            emitter.emit_order_accepted(&term_order, vid, ts_accept);
                        }
                        match term_status {
                            BackpackOrderStatus::Cancelled => {
                                emitter.emit_order_canceled(&term_order, Some(vid), term_ts);
                            }
                            BackpackOrderStatus::Expired => {
                                emitter.emit_order_expired(&term_order, Some(vid), term_ts);
                            }
                            _ => {}
                        }
                    }
                }
                // Reconcile delivered_filled_qty against already-seen fills (e.g. external fills
                // evicted from pending tracking before registration) without re-emitting any fill.
                if !venue_fills.is_empty() {
                    let mut guard = tracking.lock();
                    guard.sync_delivered_qty_from_seen_fills(
                        account_id,
                        inst.id(),
                        coid,
                        &venue_fills,
                    );
                    if let Some((term_order, term_status, term_ts, needs_accept)) =
                        guard.take_ready_pending_terminal(coid, Some(vid))
                    {
                        if needs_accept {
                            emitter.emit_order_accepted(&term_order, vid, ts_accept);
                        }
                        match term_status {
                            BackpackOrderStatus::Cancelled => {
                                emitter.emit_order_canceled(&term_order, Some(vid), term_ts);
                            }
                            BackpackOrderStatus::Expired => {
                                emitter.emit_order_expired(&term_order, Some(vid), term_ts);
                            }
                            _ => {}
                        }
                    }
                }
            }
            Err(e) => {
                log::warn!(
                    "Backpack targeted fill lookup failed for order {}: {e}",
                    raw.id
                );
            }
        }
    }

    // Use REST observation time (`ts_init`) for terminal cancel/expiry events because Backpack's
    // order DTO carries only creation time (`createdAt`), never closing time.
    let ts_terminal = clock.get_time_ns();
    let mut deferred_report_needed = false;
    {
        let mut guard = tracking.lock();
        let delivered_after = guard.delivered_filled_qty(&coid);
        let fills_reconciled = delivered_after >= venue_exec_qty;

        match raw.status {
            BackpackOrderStatus::Filled => {
                if fills_reconciled && venue_exec_qty > Decimal::ZERO {
                    let _ = guard.mark_terminal(coid, Some(vid));
                } else {
                    log::warn!(
                        "Deferring Filled terminal tracking for {coid} (venue_id={vid}): delivered {delivered_after} < venue executed {venue_exec_qty}"
                    );
                }
            }
            BackpackOrderStatus::Cancelled => {
                if fills_reconciled {
                    if let Some((order, needs_accept)) = guard.mark_terminal(coid, Some(vid)) {
                        if needs_accept {
                            emitter.emit_order_accepted(&order, vid, ts_accept);
                        }
                        emitter.emit_order_canceled(&order, Some(vid), ts_terminal);
                    }
                } else {
                    guard.set_pending_terminal(
                        coid,
                        BackpackOrderStatus::Cancelled,
                        venue_exec_qty,
                        ts_terminal,
                    );
                    deferred_report_needed = true;
                }
            }
            BackpackOrderStatus::Expired => {
                if fills_reconciled {
                    if let Some((order, needs_accept)) = guard.mark_terminal(coid, Some(vid)) {
                        if needs_accept {
                            emitter.emit_order_accepted(&order, vid, ts_accept);
                        }
                        emitter.emit_order_expired(&order, Some(vid), ts_terminal);
                    }
                } else {
                    guard.set_pending_terminal(
                        coid,
                        BackpackOrderStatus::Expired,
                        venue_exec_qty,
                        ts_terminal,
                    );
                    deferred_report_needed = true;
                }
            }
            _ => {}
        }
    }

    if deferred_report_needed
        && let Ok(report) =
            parse_order_status_report(raw, account_id, &inst, Some(coid), ts_terminal)
    {
        log::warn!(
            "Deferring REST {:?} for {coid} (venue_id={vid}) until missing authoritative fills arrive",
            raw.status
        );
        emitter.send_order_with_fills(report, Vec::new());
    }
}

/// Reconciles missed fills and terminal transitions after a private WS reconnect.
///
/// Resolves unbound submissions against verified venue orders first, then sweeps authoritative
/// fills (including external fills) from the last completed watermark minus overlap, and finally
/// reconciles all active bound orders (including partially filled resting orders).
async fn reconcile_after_reconnect(
    http: &BackpackHttpClient,
    emitter: &ExecutionEventEmitter,
    tracking: &Arc<Mutex<OrderTracking>>,
    last_fill_reconcile_ms: &Arc<AtomicI64>,
    account_id: AccountId,
    clock: &'static AtomicTime,
) {
    let sweep_started_ms = current_unix_ms();
    let open_orders = match http.raw().get_open_orders(None).await {
        Ok(orders) => Some(orders),
        Err(e) => {
            log::warn!("Backpack post-reconnect open orders check failed: {e}");
            None
        }
    };

    // 1. Resolve unbound submissions first (matching symbol, clientId, side, type, qty, timestamp)
    // so subsequent fill sweep attributes fills by verified venue_order_id.
    let unbound_orders: Vec<TrackedOrder> = tracking
        .lock()
        .by_client_order_id
        .values()
        .filter(|t| !t.terminal && t.venue_order_id.is_none())
        .cloned()
        .collect();
    for tracked in unbound_orders {
        let coid = tracked.order.client_order_id();
        let Ok(symbol) = instrument_id_to_symbol(tracked.order.instrument_id()) else {
            continue;
        };
        if let Some(ref open) = open_orders
            && let Some(open_match) = find_unambiguous_candidate(open, &tracked, &symbol)
        {
            if let Ok(vid) = VenueOrderId::new_checked(&open_match.id) {
                let ts = order_created_at_ns(&open_match).unwrap_or_else(|| clock.get_time_ns());
                let mut guard = tracking.lock();
                if let Some(order) = guard.mark_accepted(coid, vid) {
                    emitter.emit_order_accepted(&order, vid, ts);
                }
            }
            continue;
        }
        match lookup_order_on_venue(http, &symbol, None, Some(&tracked)).await {
            Ok(Some(raw)) => {
                reconcile_rest_order_state(&raw, coid, http, emitter, tracking, account_id, clock)
                    .await;
            }
            Ok(None) => {}
            Err(e) => {
                log::warn!(
                    "Backpack post-reconnect unbound order lookup failed for {coid} ({symbol}): {e}"
                );
            }
        }
    }

    // 2. Recover any missed fills (tracked and external) since the last completed watermark.
    let watermark = last_fill_reconcile_ms.load(Ordering::Acquire);
    let from_ms = watermark
        .saturating_sub(RECONNECT_RECONCILE_OVERLAP_MS)
        .max(0);
    match http
        .raw()
        .get_fill_history(None, None, Some(from_ms), None)
        .await
    {
        Ok((fills, complete)) => {
            for fill in fills.into_iter().rev() {
                let Some(inst) = http.get_instrument_by_symbol(&fill.symbol) else {
                    continue;
                };
                let instrument_id = inst.id();
                let Some(raw_tid) = fill.trade_id else {
                    continue;
                };
                let Ok(trade_id) = TradeId::new_checked(raw_tid.to_string()) else {
                    continue;
                };
                let Ok(vid) = VenueOrderId::new_checked(&fill.order_id) else {
                    continue;
                };
                let ts_init = clock.get_time_ns();
                let ts_event = parse_utc_datetime_to_unix_nanos(&fill.timestamp).unwrap_or(ts_init);
                let Ok(last_qty) = quantity_from_decimal(fill.quantity, inst.size_precision())
                else {
                    continue;
                };
                let Ok(last_px) = price_from_decimal(fill.price, inst.price_precision()) else {
                    continue;
                };
                let fee_ccy = Currency::get_or_create_crypto(&fill.fee_symbol);
                let comm = Money::from_decimal(fill.fee, fee_ccy).ok();
                let liq = if fill.is_maker {
                    LiquiditySide::Maker
                } else {
                    LiquiditySide::Taker
                };

                let mut guard = tracking.lock();
                let mut coid = guard.resolve_client_order_id(
                    Some(vid),
                    fill.client_id,
                    instrument_id,
                    Some(ts_event),
                );
                // Guard unbound clientId matches on order side as well.
                if let Some(id) = coid
                    && let Some(t) = guard.by_client_order_id.get(&id)
                    && t.venue_order_id.is_none()
                    && t.order.order_side() != fill.side.to_nautilus()
                {
                    coid = None;
                }

                if let Some(coid) = coid {
                    if !guard.claim_fill(
                        account_id,
                        instrument_id,
                        trade_id,
                        Some(coid),
                        fill.quantity,
                    ) {
                        continue;
                    }
                    if let Some(acc) = guard.mark_accepted(coid, vid) {
                        emitter.emit_order_accepted(&acc, vid, ts_event);
                    }
                    if let Some(order) = guard.get_tracked(&coid).map(|t| t.order) {
                        emitter.emit_order_filled(
                            &order,
                            vid,
                            None,
                            trade_id,
                            last_qty,
                            last_px,
                            inst.quote_currency(),
                            comm,
                            liq,
                            ts_event,
                        );
                    }
                    if let Some((term_order, term_status, term_ts, needs_accept)) =
                        guard.take_ready_pending_terminal(coid, Some(vid))
                    {
                        if needs_accept {
                            emitter.emit_order_accepted(&term_order, vid, term_ts);
                        }
                        match term_status {
                            BackpackOrderStatus::Cancelled => {
                                emitter.emit_order_canceled(&term_order, Some(vid), term_ts);
                            }
                            BackpackOrderStatus::Expired => {
                                emitter.emit_order_expired(&term_order, Some(vid), term_ts);
                            }
                            _ => {}
                        }
                    }
                } else if guard.claim_external_fill(
                    account_id,
                    instrument_id,
                    vid,
                    trade_id,
                    fill.quantity,
                ) {
                    // Forward authoritative external fills that occurred during disconnect.
                    let report = FillReport::new(
                        account_id,
                        instrument_id,
                        vid,
                        trade_id,
                        fill.side.to_nautilus(),
                        last_qty,
                        last_px,
                        comm.unwrap_or_else(|| Money::zero(fee_ccy)),
                        liq,
                        None,
                        None,
                        ts_event,
                        ts_init,
                        None,
                    );
                    emitter.send_fill_report(report);
                }
            }
            if complete {
                last_fill_reconcile_ms.store(sweep_started_ms, Ordering::Release);
            } else {
                log::warn!(
                    "Backpack post-reconnect fill sweep hit pagination cap; retaining prior watermark"
                );
            }
        }
        Err(e) => {
            log::warn!("Backpack post-reconnect fill reconciliation failed: {e}");
        }
    }

    // 3. Reconcile all remaining locally non-terminal bound orders (including partially filled
    // resting orders whose cumulative executed quantity exceeds locally delivered fills).
    let Some(open_orders) = open_orders else {
        return;
    };
    let open_by_id: AHashMap<&str, &BackpackOrder> =
        open_orders.iter().map(|o| (o.id.as_str(), o)).collect();

    let active_orders: Vec<TrackedOrder> = tracking
        .lock()
        .by_client_order_id
        .values()
        .filter(|t| !t.terminal)
        .cloned()
        .collect();

    for tracked in active_orders {
        let coid = tracked.order.client_order_id();
        let Some(vid) = tracked.venue_order_id else {
            continue;
        };
        let Ok(symbol) = instrument_id_to_symbol(tracked.order.instrument_id()) else {
            continue;
        };

        if let Some(open_raw) = open_by_id.get(vid.as_str()) {
            let venue_exec = open_raw.executed_quantity.unwrap_or(Decimal::ZERO);
            let delivered = tracking.lock().delivered_filled_qty(&coid);
            if venue_exec > delivered {
                reconcile_rest_order_state(
                    open_raw, coid, http, emitter, tracking, account_id, clock,
                )
                .await;
            }
            continue;
        }

        match lookup_order_on_venue(http, &symbol, Some(vid), Some(&tracked)).await {
            Ok(Some(raw)) => {
                reconcile_rest_order_state(&raw, coid, http, emitter, tracking, account_id, clock)
                    .await;
            }
            Ok(None) => {}
            Err(e) => {
                log::warn!(
                    "Backpack post-reconnect order lookup failed for {coid} (venue_id={vid}): {e}"
                );
            }
        }
    }
}

fn validate_and_build_order_params(
    order: &OrderAny,
    client_id: u32,
) -> Result<BackpackExecuteOrderParams, String> {
    if order.is_quote_quantity() {
        return Err("Backpack adapter does not support quote-denominated order quantities".into());
    }
    let symbol = instrument_id_to_symbol(order.instrument_id())
        .map_err(|e| format!("unsupported Backpack instrument: {e}"))?;
    let side = BackpackSide::from_nautilus(order.order_side())
        .ok_or_else(|| format!("unsupported order side: {:?}", order.order_side()))?;
    let order_type = BackpackOrderType::from_nautilus(order.order_type())
        .ok_or_else(|| format!("unsupported Backpack order type: {:?}", order.order_type()))?;
    let tif = BackpackTimeInForce::from_nautilus(order.time_in_force()).ok_or_else(|| {
        format!(
            "unsupported Backpack time_in_force: {:?}",
            order.time_in_force()
        )
    })?;

    let price = match order_type {
        BackpackOrderType::Limit => {
            let p = order
                .price()
                .ok_or_else(|| "limit order missing price".to_string())?;
            Some(p.as_decimal())
        }
        BackpackOrderType::Market => {
            if order.is_post_only() {
                return Err("market orders cannot set post_only=true on Backpack".into());
            }
            None
        }
    };

    let post_only = match order_type {
        BackpackOrderType::Limit => Some(order.is_post_only()),
        BackpackOrderType::Market => None,
    };

    Ok(BackpackExecuteOrderParams {
        symbol,
        side,
        order_type,
        time_in_force: match order_type {
            BackpackOrderType::Limit => Some(tif),
            BackpackOrderType::Market => match tif {
                // Nautilus default MarketOrder uses GTC; omit for venue default IOC,
                // while preserving explicit IOC / FOK constraints.
                BackpackTimeInForce::Gtc => None,
                BackpackTimeInForce::Ioc | BackpackTimeInForce::Fok => Some(tif),
            },
        },
        quantity: order.quantity().as_decimal(),
        price,
        client_id: Some(client_id),
        post_only,
        reduce_only: order.is_reduce_only(),
    })
}

fn order_created_at_ns(order: &BackpackOrder) -> Option<UnixNanos> {
    match &order.created_at {
        crate::http::models::BackpackOrderCreatedAt::Millis(ms) => {
            signed_millis_to_unix_nanos(*ms).ok()
        }
        crate::http::models::BackpackOrderCreatedAt::IsoString(raw) => {
            parse_utc_datetime_to_unix_nanos(raw).ok()
        }
    }
}

#[async_trait(?Send)]
impl ExecutionClient for BackpackExecutionClient {
    fn is_connected(&self) -> bool {
        self.core.is_connected()
    }

    fn client_id(&self) -> ClientId {
        self.core.client_id
    }

    fn account_id(&self) -> AccountId {
        self.core.account_id
    }

    fn venue(&self) -> Venue {
        self.core.venue
    }

    fn oms_type(&self) -> OmsType {
        self.core.oms_type
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.core
            .cache()
            .account(&self.core.account_id)
            .map(|a| a.clone())
    }

    fn retain_unresolved_submissions(&self) -> bool {
        true
    }

    fn requires_authoritative_fills(&self) -> bool {
        true
    }

    fn supports_order_status_query(&self, instrument_id: InstrumentId) -> bool {
        self.provides_bulk_position_coverage(instrument_id)
    }

    fn provides_bulk_position_coverage(&self, instrument_id: InstrumentId) -> bool {
        instrument_id.venue == self.core.venue
            && self.http_client.get_instrument(&instrument_id).is_some()
    }

    fn register_external_order(
        &self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        _instrument_id: InstrumentId,
        _strategy_id: StrategyId,
        ts_init: UnixNanos,
    ) {
        let cached_order = self.core.cache().order(&client_order_id).map(|o| o.clone());
        self.tracking.lock().register_external_order(
            self.core.account_id,
            client_order_id,
            venue_order_id,
            cached_order,
            ts_init,
        );
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        self.emitter
            .try_emit_account_state(balances, margins, reported, ts_event, info)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        if self.core.is_started() {
            return Ok(());
        }
        self.emitter.set_sender(get_exec_event_sender());
        self.core.set_started();
        log::info!("Started Backpack execution client: {}", self.core.client_id);
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        if self.core.is_stopped() {
            return Ok(());
        }
        self.tasks.begin_shutdown();
        self.collateral_refresh_tx = None;
        self.ws_client.request_shutdown();
        self.core.set_stopped();
        self.core.set_disconnected();
        log::info!("Stopped Backpack execution client: {}", self.core.client_id);
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.tasks.begin_shutdown();
        self.collateral_refresh_tx = None;
        self.ws_client.request_shutdown();
        *self.tracking.lock() = OrderTracking::new_time_seeded();
        self.core.set_disconnected();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.tasks.abort();
        self.collateral_refresh_tx = None;
        self.ws_client.request_shutdown();
        self.core.set_disconnected();
        Ok(())
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.core.is_connected() {
            return Ok(());
        }

        if !self.emitter.is_initialized()
            && let Some(sender) = try_get_exec_event_sender()
        {
            self.emitter.set_sender(sender);
        }

        if !self.tasks.is_open() {
            self.ws_client.disconnect().await;
            if let Err(e) = self
                .tasks
                .finish_shutdown(BACKPACK_DISCONNECT_TIMEOUT, BACKPACK_DISCONNECT_TIMEOUT)
                .await
            {
                log::warn!("Backpack execution client prior shutdown drain ended with error: {e}");
            }
            self.tasks.start_generation().map_err(|e| {
                anyhow::anyhow!("failed to reopen Backpack execution task group: {e}")
            })?;
        }
        self.cancellation_token = self.tasks.cancellation_token();

        let instruments = self
            .http_client
            .request_instruments(&self.config.instrument_provider)
            .await?;
        let empty_intervals = dashmap::DashMap::new();
        self.ws_client
            .cache_instruments(&instruments, &empty_intervals);
        self.core.set_instruments_initialized();

        // Seed numeric clientId collision guard from active venue open orders before any new submit.
        let open_orders = self.http_client.raw().get_open_orders(None).await?;
        {
            let cache = self.core.cache();
            self.tracking
                .lock()
                .seed_from_open_orders(self.core.account_id, &open_orders, |vid| {
                    let coid = *cache.client_order_id(vid)?;
                    let order = cache.order(&coid).map(|o| o.clone());
                    Some((coid, order))
                });
        }

        self.refresh_account_state().await?;

        self.ws_client
            .connect(self.cancellation_token.clone())
            .await?;
        let topics: Vec<String> = PRIVATE_STREAMS.iter().map(|s| (*s).to_string()).collect();
        // Awaits Backpack's control ACK before declaring execution client ready.
        if let Err(e) = self.ws_client.subscribe(topics).await {
            self.ws_client.disconnect().await;
            anyhow::bail!("failed to subscribe Backpack private streams: {e}");
        }

        if let Some(rx) = self.ws_client.take_receiver() {
            let collateral_tx = self.spawn_collateral_refresh_worker()?;
            self.spawn_private_ws_consumer(rx, collateral_tx)?;
        }

        self.last_fill_reconcile_ms
            .store(current_unix_ms(), Ordering::Release);
        self.core.set_connected();
        log::info!(
            "Connected Backpack execution client: {} ({} instruments, {} open orders)",
            self.core.client_id,
            instruments.len(),
            open_orders.len(),
        );
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        if !self.core.is_connected() && !self.ws_client.is_active() && self.tasks.is_empty() {
            return Ok(());
        }
        self.tasks.begin_shutdown();
        self.collateral_refresh_tx = None;
        self.ws_client.disconnect().await;
        if let Err(e) = self
            .tasks
            .finish_shutdown(BACKPACK_DISCONNECT_TIMEOUT, BACKPACK_DISCONNECT_TIMEOUT)
            .await
        {
            log::warn!("Backpack execution client task shutdown finished with error: {e}");
        }
        self.core.set_disconnected();
        log::info!(
            "Disconnected Backpack execution client: {}",
            self.core.client_id
        );
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        if order.is_closed() {
            log::warn!(
                "Cannot submit already closed order {}",
                order.client_order_id()
            );
            return Ok(());
        }

        // Require the instrument to be loaded and in-scope so fills and positions are guaranteed
        // to be processed by this execution client.
        if self
            .http_client
            .get_instrument(&order.instrument_id())
            .is_none()
        {
            let reason = format!(
                "Backpack execution client does not have loaded instrument {}",
                order.instrument_id()
            );
            self.emitter.emit_order_denied(&order, &reason);
            return Ok(());
        }

        // Validate locally before allocating a numeric clientId or touching the network.
        if let Err(reason) = validate_and_build_order_params(&order, 1) {
            self.emitter.emit_order_denied(&order, &reason);
            return Ok(());
        }

        let submitted_at = self.clock.get_time_ns();
        let coid = order.client_order_id();
        let numeric_client_id = self
            .tracking
            .lock()
            .register_submission(order.clone(), submitted_at)?;
        let params = match validate_and_build_order_params(&order, numeric_client_id) {
            Ok(p) => p,
            Err(reason) => {
                self.tracking.lock().rollback_submission(coid);
                self.emitter.emit_order_denied(&order, &reason);
                return Ok(());
            }
        };

        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let tracking = Arc::clone(&self.tracking);
        let account_id = self.core.account_id;
        let clock = self.clock;
        let order_for_task = order.clone();

        // Admit the async HTTP task BEFORE emitting OrderSubmitted so a closed TaskGroup never
        // publishes a ghost Submitted event without dispatching the request.
        let (go_tx, go_rx) = oneshot::channel::<()>();
        if let Err(e) = self.try_spawn_task(async move {
            if go_rx.await.is_err() {
                return;
            }
            match http.raw().execute_order(&params).await {
                Ok(ack) => {
                    reconcile_rest_order_state(
                        &ack,
                        coid,
                        &http,
                        &emitter,
                        &tracking,
                        account_id,
                        clock,
                    )
                    .await;
                }
                Err(err) => {
                    if err.is_definitive_rejection() {
                        let _ = tracking.lock().mark_terminal(coid, None);
                        emitter.emit_order_rejected(
                            &order_for_task,
                            &err.to_string(),
                            clock.get_time_ns(),
                            err.is_post_only_rejection(),
                        );
                    } else {
                        log::warn!(
                            "Backpack submit_order outcome ambiguous for {coid}: {err} (retaining submission for reconciliation)",
                        );
                    }
                }
            }
        }) {
            self.tracking.lock().rollback_submission(coid);
            return Err(e);
        }

        if let Err(e) = self.emitter.try_emit_order_submitted(&order) {
            self.tracking.lock().rollback_submission(coid);
            return Err(e);
        }
        let _ = go_tx.send(());
        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        let reason = "Backpack Exchange perpetuals do not support atomic in-place order modify";
        let ts_event = self.clock.get_time_ns();
        if let Ok(order) = self.core.get_order(&cmd.client_order_id) {
            self.emitter
                .emit_order_modify_denied(&order, reason, ts_event, Some(cmd.command_id));
        } else {
            self.emitter.emit_order_modify_denied_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                cmd.venue_order_id,
                reason,
                ts_event,
                Some(cmd.command_id),
            );
        }
        Ok(())
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let symbol = instrument_id_to_symbol(cmd.instrument_id)?;
        let tracked = self.tracking.lock().get_tracked(&cmd.client_order_id);
        let cached_order = self.core.get_order(&cmd.client_order_id).ok();

        let venue_order_id = cmd
            .venue_order_id
            .or_else(|| tracked.as_ref().and_then(|t| t.venue_order_id))
            .or_else(|| cached_order.as_ref().and_then(Order::venue_order_id));

        // Backpack requires EXCLUSIVELY orderId OR clientId (never both).
        let target = if let Some(vid) = venue_order_id {
            BackpackOrderTargetParams::by_order_id(symbol, vid.to_string())
        } else if let Some(cid) = tracked
            .as_ref()
            .map(|t| t.numeric_client_id)
            .filter(|&id| id != 0)
        {
            BackpackOrderTargetParams::by_client_id(symbol, cid)
        } else {
            self.emitter.emit_order_cancel_rejected_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                None,
                "cannot cancel Backpack order without venue_order_id or tracked clientId",
                self.clock.get_time_ns(),
                Some(cmd.command_id),
            );
            return Ok(());
        };

        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let tracking = Arc::clone(&self.tracking);
        let account_id = self.core.account_id;
        let clock = self.clock;

        self.try_spawn_task(async move {
            match http.raw().cancel_order(&target).await {
                Ok(BackpackCancelOutcome::Cancelled(order_dto)) => {
                    if tracking.lock().get_tracked(&cmd.client_order_id).is_none()
                        && let Some(order) = cached_order
                        && let Ok(vid) = VenueOrderId::new_checked(&order_dto.id)
                    {
                        tracking.lock().register_external_order(
                            account_id,
                            cmd.client_order_id,
                            vid,
                            Some(order),
                            clock.get_time_ns(),
                        );
                    }
                    if tracking.lock().get_tracked(&cmd.client_order_id).is_some() {
                        reconcile_rest_order_state(
                            &order_dto,
                            cmd.client_order_id,
                            &http,
                            &emitter,
                            &tracking,
                            account_id,
                            clock,
                        )
                        .await;
                    } else if let Some(inst) = http.get_instrument_by_symbol(&order_dto.symbol)
                        && let Ok(report) = parse_order_status_report(
                            &order_dto,
                            account_id,
                            &inst,
                            Some(cmd.client_order_id),
                            clock.get_time_ns(),
                        )
                    {
                        emitter.send_order_status_report(report);
                    }
                }
                Ok(BackpackCancelOutcome::Pending) => {
                    log::debug!(
                        "Backpack cancel_order accepted asynchronously (202) for {}",
                        cmd.client_order_id
                    );
                }
                Err(err) => {
                    if err.is_definitive_rejection() {
                        emitter.emit_order_cancel_rejected_event(
                            cmd.strategy_id,
                            cmd.instrument_id,
                            cmd.client_order_id,
                            venue_order_id,
                            &err.to_string(),
                            clock.get_time_ns(),
                            Some(cmd.command_id),
                        );
                    } else {
                        log::warn!(
                            "Backpack cancel_order outcome ambiguous for {}: {err}",
                            cmd.client_order_id
                        );
                    }
                }
            }
        })
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let symbol = instrument_id_to_symbol(cmd.instrument_id)?;
        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let tracking = Arc::clone(&self.tracking);
        let account_id = self.core.account_id;
        let clock = self.clock;
        let side_filter = cmd.order_side;

        self.try_spawn_task(async move {
            if let Some(target_side) = side_filter {
                // Backpack DELETE /api/v1/orders cannot filter by side; cancel matching orders individually.
                match http.raw().get_open_orders(Some(&symbol)).await {
                    Ok(open) => {
                        let matching: Vec<_> = open
                            .into_iter()
                            .filter(|o| o.side.to_nautilus() == target_side)
                            .collect();
                        stream::iter(matching)
                            .for_each_concurrent(SIDE_FILTERED_CANCEL_CONCURRENCY, |ord| {
                                let symbol = symbol.clone();
                                let http = http.clone();
                                let tracking = Arc::clone(&tracking);
                                let emitter = emitter.clone();
                                async move {
                                    let target =
                                        BackpackOrderTargetParams::by_order_id(&symbol, &ord.id);
                                    match http.raw().cancel_order(&target).await {
                                        Ok(BackpackCancelOutcome::Cancelled(cancelled)) => {
                                            reconcile_cancelled_order(
                                                &cancelled,
                                                cmd.instrument_id,
                                                &http,
                                                &tracking,
                                                &emitter,
                                                account_id,
                                                clock,
                                            )
                                            .await;
                                        }
                                        Ok(BackpackCancelOutcome::Pending) => {}
                                        Err(e) => {
                                            log::warn!(
                                                "Backpack side-filtered cancel failed for order {}: {e}",
                                                ord.id
                                            );
                                        }
                                    }
                                }
                            })
                            .await;
                    }
                    Err(e) => {
                        log::error!(
                            "Backpack cancel_all_orders (side={target_side}) failed to query open orders: {e}"
                        );
                    }
                }
            } else {
                match http.raw().cancel_all_orders(&symbol).await {
                    Ok(BackpackCancelAllOutcome::Cancelled(cancelled)) => {
                        for ord in &cancelled {
                            reconcile_cancelled_order(
                                ord,
                                cmd.instrument_id,
                                &http,
                                &tracking,
                                &emitter,
                                account_id,
                                clock,
                            )
                            .await;
                        }
                    }
                    Ok(BackpackCancelAllOutcome::Pending) => {
                        log::debug!("Backpack cancel_all_orders accepted asynchronously (202) for {symbol}");
                    }
                    Err(e) => {
                        log::error!("Backpack cancel_all_orders failed for {symbol}: {e}");
                    }
                }
            }
        })
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        for cancel in cmd.cancels {
            self.cancel_order(cancel)?;
        }
        Ok(())
    }

    fn query_account(&self, _cmd: QueryAccount) -> anyhow::Result<()> {
        if let Some(ref tx) = self.collateral_refresh_tx {
            match tx.try_send(()) {
                Ok(()) | Err(mpsc::error::TrySendError::Full(())) => return Ok(()),
                Err(mpsc::error::TrySendError::Closed(())) => {}
            }
        }
        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let cancel = self.cancellation_token.clone();
        self.try_spawn_task(async move {
            let fetch = tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                res = http.raw().get_collateral() => res,
            };
            if cancel.is_cancelled() {
                return;
            }
            match fetch {
                Ok(collateral) => match parse_collateral_account_state(&collateral) {
                    Ok((balances, margins)) => {
                        emitter.emit_account_state(
                            balances,
                            margins,
                            true,
                            clock.get_time_ns(),
                            None,
                        );
                    }
                    Err(e) => log::error!("Backpack query_account parse failed: {e}"),
                },
                Err(e) => log::error!("Backpack query_account failed: {e}"),
            }
        })
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        let symbol = instrument_id_to_symbol(cmd.instrument_id)?;
        let tracked = self.tracking.lock().get_tracked(&cmd.client_order_id);
        let venue_order_id = cmd
            .venue_order_id
            .or_else(|| tracked.as_ref().and_then(|t| t.venue_order_id));

        if venue_order_id.is_none() && tracked.as_ref().is_none_or(|t| t.numeric_client_id == 0) {
            return Ok(());
        }

        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let tracking = Arc::clone(&self.tracking);
        let account_id = self.core.account_id;
        let clock = self.clock;

        self.try_spawn_task(async move {
            let Some(inst) = http.get_instrument(&cmd.instrument_id) else {
                return;
            };
            match lookup_order_on_venue(&http, &symbol, venue_order_id, tracked.as_ref()).await {
                Ok(Some(raw)) => {
                    if let Ok(vid) = VenueOrderId::new_checked(&raw.id) {
                        tracking
                            .lock()
                            .bind_venue_order_id(cmd.client_order_id, vid);
                    }
                    let ts_init = clock.get_time_ns();
                    let Ok(report) = parse_order_status_report(
                        &raw,
                        account_id,
                        &inst,
                        Some(cmd.client_order_id),
                        ts_init,
                    ) else {
                        return;
                    };

                    if raw.executed_quantity.is_some_and(|q| q > Decimal::ZERO) {
                        let mut fill_reports = Vec::new();
                        if let Ok((fills, _)) = http
                            .raw()
                            .get_fill_history(Some(&symbol), Some(&raw.id), None, None)
                            .await
                        {
                            for fill in fills.into_iter().rev().filter(|f| f.order_id == raw.id) {
                                if let Ok(fr) = parse_fill_report(
                                    &fill,
                                    account_id,
                                    &inst,
                                    Some(cmd.client_order_id),
                                    ts_init,
                                ) {
                                    fill_reports.push(fr);
                                }
                            }
                        }
                        emitter.send_order_with_fills(report, fill_reports);
                    } else {
                        emitter.send_order_status_report(report);
                    }
                }
                Ok(None) => {}
                Err(e) => log::warn!("Backpack query_order failed: {e}"),
            }
        })
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let Some(instrument_id) = cmd.instrument_id else {
            anyhow::bail!("Backpack generate_order_status_report requires instrument_id");
        };
        let symbol = instrument_id_to_symbol(instrument_id)?;
        let Some(instrument) = self.http_client.get_instrument(&instrument_id) else {
            return Ok(None);
        };

        let tracked = cmd
            .client_order_id
            .and_then(|coid| self.tracking.lock().get_tracked(&coid));
        let venue_order_id = cmd
            .venue_order_id
            .or_else(|| tracked.as_ref().and_then(|t| t.venue_order_id));

        let Some(raw) =
            lookup_order_on_venue(&self.http_client, &symbol, venue_order_id, tracked.as_ref())
                .await?
        else {
            return Ok(None);
        };

        let vid = VenueOrderId::new_checked(&raw.id).ok();
        let created_ns = order_created_at_ns(&raw);
        let coid = cmd.client_order_id.or_else(|| {
            self.resolve_report_client_order_id(vid, raw.client_id, instrument_id, created_ns)
        });
        if let (Some(coid), Some(vid)) = (coid, vid) {
            self.tracking.lock().bind_venue_order_id(coid, vid);
        }
        let report = parse_order_status_report(
            &raw,
            self.core.account_id,
            &instrument,
            coid,
            self.clock.get_time_ns(),
        )?;
        Ok(Some(report))
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let symbol = cmd.instrument_id.map(instrument_id_to_symbol).transpose()?;
        let start_ns = cmd.start;
        let end_ns = cmd.end;

        let open_orders = self
            .http_client
            .raw()
            .get_open_orders(symbol.as_deref())
            .await?;

        let ts_init = self.clock.get_time_ns();
        let mut seen_ids = AHashSet::with_capacity(open_orders.len());
        let mut reports = Vec::new();

        // Active open orders always take precedence and are preserved regardless of lookback.
        for raw in &open_orders {
            let Some(inst) = self.http_client.get_instrument_by_symbol(&raw.symbol) else {
                continue;
            };
            let vid = VenueOrderId::new_checked(&raw.id)?;
            seen_ids.insert(raw.id.clone());
            let created_ns = order_created_at_ns(raw);
            let coid = self.resolve_report_client_order_id(
                Some(vid),
                raw.client_id,
                inst.id(),
                created_ns,
            );
            reports.push(parse_order_status_report(
                raw,
                self.core.account_id,
                &inst,
                coid,
                ts_init,
            )?);
        }

        if !cmd.open_only {
            let (history, _complete) = self
                .http_client
                .raw()
                .get_order_history(symbol.as_deref(), None)
                .await?;
            for raw in &history {
                if seen_ids.contains(&raw.id) {
                    continue;
                }
                let Some(inst) = self.http_client.get_instrument_by_symbol(&raw.symbol) else {
                    continue;
                };
                let created_ns = order_created_at_ns(raw);
                if let Some(ts) = created_ns
                    && (start_ns.is_some_and(|s| ts < s) || end_ns.is_some_and(|e| ts > e))
                {
                    continue;
                }
                let vid = VenueOrderId::new_checked(&raw.id)?;
                seen_ids.insert(raw.id.clone());
                let coid = self.resolve_report_client_order_id(
                    Some(vid),
                    raw.client_id,
                    inst.id(),
                    created_ns,
                );
                reports.push(parse_order_status_report(
                    raw,
                    self.core.account_id,
                    &inst,
                    coid,
                    ts_init,
                )?);
            }
        }

        Ok(reports)
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        let symbol = cmd.instrument_id.map(instrument_id_to_symbol).transpose()?;
        let order_id = cmd.venue_order_id.as_ref().map(VenueOrderId::as_str);
        let from_ms = cmd.start.map(|t| (t.as_u64() / 1_000_000) as i64);
        // Backpack's `to` is exclusive in milliseconds while Nautilus `cmd.end` is inclusive.
        let to_ms = cmd
            .end
            .map(|t| ((t.as_u64() / 1_000_000) as i64).saturating_add(1));

        let (fills, complete) = self
            .http_client
            .raw()
            .get_fill_history(symbol.as_deref(), order_id, from_ms, to_ms)
            .await?;
        anyhow::ensure!(
            complete,
            "Backpack fill history query hit pagination cap ({} fills); narrow time range or specify venue_order_id",
            fills.len()
        );

        let ts_init = self.clock.get_time_ns();
        let mut reports = Vec::with_capacity(fills.len());
        for fill in &fills {
            if let Some(filter_vid) = cmd.venue_order_id
                && fill.order_id != filter_vid.as_str()
            {
                continue;
            }
            let Some(inst) = self.http_client.get_instrument_by_symbol(&fill.symbol) else {
                continue;
            };
            let vid = VenueOrderId::new_checked(&fill.order_id).ok();
            let fill_ts = parse_utc_datetime_to_unix_nanos(&fill.timestamp)?;
            if cmd.start.is_some_and(|s| fill_ts < s) || cmd.end.is_some_and(|e| fill_ts > e) {
                continue;
            }
            let coid =
                self.resolve_report_client_order_id(vid, fill.client_id, inst.id(), Some(fill_ts));
            reports.push(parse_fill_report(
                fill,
                self.core.account_id,
                &inst,
                coid,
                ts_init,
            )?);
        }

        Ok(reports)
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let symbol = cmd.instrument_id.map(instrument_id_to_symbol).transpose()?;
        let positions = self
            .http_client
            .raw()
            .get_positions(symbol.as_deref())
            .await?;

        let ts_init = self.clock.get_time_ns();
        let mut reports = Vec::with_capacity(positions.len());
        for pos in &positions {
            let Some(inst) = self.http_client.get_instrument_by_symbol(&pos.symbol) else {
                continue;
            };
            reports.push(parse_position_status_report(
                pos,
                self.core.account_id,
                &inst,
                ts_init,
            )?);
        }

        Ok(reports)
    }

    async fn generate_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let ts_init = self.clock.get_time_ns();
        let lookback_start = lookback_mins.map(|mins| {
            let lookback_ns = mins.saturating_mul(60).saturating_mul(1_000_000_000);
            UnixNanos::from(ts_init.as_u64().saturating_sub(lookback_ns))
        });
        let from_ms = lookback_start.map(|ns| (ns.as_u64() / 1_000_000) as i64);

        let open_orders = self.http_client.raw().get_open_orders(None).await?;
        let (order_history, orders_complete) =
            self.http_client.raw().get_order_history(None, None).await?;
        let (fill_history, fills_complete) = self
            .http_client
            .raw()
            .get_fill_history(None, None, from_ms, None)
            .await?;
        let positions = self.http_client.raw().get_positions(None).await?;

        let mut seen_order_ids = AHashSet::with_capacity(open_orders.len());
        let mut order_reports = Vec::new();
        for raw in &open_orders {
            let Some(inst) = self.http_client.get_instrument_by_symbol(&raw.symbol) else {
                continue;
            };
            let vid = VenueOrderId::new_checked(&raw.id)?;
            seen_order_ids.insert(raw.id.clone());
            let created_ns = order_created_at_ns(raw);
            let coid = self.resolve_report_client_order_id(
                Some(vid),
                raw.client_id,
                inst.id(),
                created_ns,
            );
            order_reports.push(parse_order_status_report(
                raw,
                self.core.account_id,
                &inst,
                coid,
                ts_init,
            )?);
        }
        for raw in &order_history {
            if seen_order_ids.contains(&raw.id) {
                continue;
            }
            let created_ns = order_created_at_ns(raw);
            if let (Some(start), Some(created)) = (lookback_start, created_ns)
                && created < start
            {
                continue;
            }
            let Some(inst) = self.http_client.get_instrument_by_symbol(&raw.symbol) else {
                continue;
            };
            let vid = VenueOrderId::new_checked(&raw.id)?;
            seen_order_ids.insert(raw.id.clone());
            let coid = self.resolve_report_client_order_id(
                Some(vid),
                raw.client_id,
                inst.id(),
                created_ns,
            );
            order_reports.push(parse_order_status_report(
                raw,
                self.core.account_id,
                &inst,
                coid,
                ts_init,
            )?);
        }

        let mut fill_reports = Vec::with_capacity(fill_history.len());
        for fill in &fill_history {
            let Some(inst) = self.http_client.get_instrument_by_symbol(&fill.symbol) else {
                continue;
            };
            let fill_ts = parse_utc_datetime_to_unix_nanos(&fill.timestamp)?;
            if lookback_start.is_some_and(|start| fill_ts < start) {
                continue;
            }
            let vid = VenueOrderId::new_checked(&fill.order_id).ok();
            let coid =
                self.resolve_report_client_order_id(vid, fill.client_id, inst.id(), Some(fill_ts));
            fill_reports.push(parse_fill_report(
                fill,
                self.core.account_id,
                &inst,
                coid,
                ts_init,
            )?);
        }

        let mut position_reports = Vec::with_capacity(positions.len());
        for pos in &positions {
            let Some(inst) = self.http_client.get_instrument_by_symbol(&pos.symbol) else {
                continue;
            };
            position_reports.push(parse_position_status_report(
                pos,
                self.core.account_id,
                &inst,
                ts_init,
            )?);
        }

        let reports_complete = orders_complete && fills_complete;
        let mut mass_status = ExecutionMassStatus::new(
            self.core.client_id,
            self.core.account_id,
            self.core.venue,
            ts_init,
            None,
        );
        mass_status.set_report_window(lookback_start, reports_complete);
        mass_status.add_order_reports(order_reports);
        mass_status.add_fill_reports(fill_reports);
        mass_status.add_position_reports(position_reports);

        Ok(Some(mass_status))
    }
}

async fn reconcile_cancelled_order(
    cancelled: &BackpackOrder,
    instrument_id: InstrumentId,
    http: &BackpackHttpClient,
    tracking: &Arc<Mutex<OrderTracking>>,
    emitter: &ExecutionEventEmitter,
    account_id: AccountId,
    clock: &'static AtomicTime,
) {
    let Ok(vid) = VenueOrderId::new_checked(&cancelled.id) else {
        return;
    };
    let created_ns = order_created_at_ns(cancelled);
    let coid = tracking.lock().resolve_client_order_id(
        Some(vid),
        cancelled.client_id,
        instrument_id,
        created_ns,
    );
    if let Some(coid) = coid {
        reconcile_rest_order_state(cancelled, coid, http, emitter, tracking, account_id, clock)
            .await;
    } else if let Some(inst) = http.get_instrument_by_symbol(&cancelled.symbol)
        && let Ok(report) =
            parse_order_status_report(cancelled, account_id, &inst, None, clock.get_time_ns())
    {
        emitter.send_order_status_report(report);
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::{OrderSide, OrderType, TimeInForce},
        identifiers::{StrategyId, TraderId},
        orders::OrderTestBuilder,
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;

    fn test_limit_order(coid: &str, inst: &str, quote_qty: bool) -> OrderAny {
        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        builder
            .trader_id(TraderId::from("TRADER-001"))
            .strategy_id(StrategyId::from("STRAT-001"))
            .instrument_id(InstrumentId::from(inst))
            .client_order_id(ClientOrderId::from(coid))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .price(Price::from("100.00"))
            .time_in_force(TimeInForce::Gtc)
            .post_only(true)
            .quote_quantity(quote_qty);
        builder.build()
    }

    #[rstest]
    fn test_quote_quantity_order_denied_locally() {
        let order = test_limit_order("O-Q1", "SOL_USDC_PERP.BACKPACK", true);
        let err = validate_and_build_order_params(&order, 1).unwrap_err();
        assert!(err.contains("quote-denominated"));
    }

    #[rstest]
    fn test_rwa_single_dot_order_params_accepted() {
        let order = test_limit_order("O-RWA-1", "NVDA.US_USDC_PERP.BACKPACK", false);
        let params = validate_and_build_order_params(&order, 42).unwrap();
        assert_eq!(params.symbol, "NVDA.US_USDC_PERP");
        assert_eq!(params.client_id, Some(42));
        assert_eq!(params.post_only, Some(true));
    }

    #[rstest]
    fn test_client_id_seeding_prevents_restart_collision() {
        let mut tracking = OrderTracking::default();
        let existing: BackpackOrder = serde_json::from_str(
            r#"{"id":"999","clientId":5,"createdAt":1700000000000,"orderType":"Limit","postOnly":true,"price":"100","quantity":"1","reduceOnly":false,"side":"Bid","status":"New","symbol":"SOL_USDC_PERP","timeInForce":"GTC"}"#,
        )
        .unwrap();
        tracking.seed_from_open_orders(AccountId::from("BACKPACK-001"), &[existing], |_| None);

        let fresh_order = test_limit_order("O-FRESH", "SOL_USDC_PERP.BACKPACK", false);
        let assigned = tracking
            .register_submission(fresh_order, UnixNanos::from(1_790_000_000_000_000_000))
            .unwrap();
        assert!(assigned > 5);
    }

    #[rstest]
    fn test_reused_client_id_rejects_stale_historical_candidate() {
        let mut tracking = OrderTracking::default();
        let submitted_at = UnixNanos::from(1_790_000_000_000_000_000);
        let fresh_order = test_limit_order("O-NEW", "SOL_USDC_PERP.BACKPACK", false);
        let cid = tracking
            .register_submission(fresh_order, submitted_at)
            .unwrap();
        let tracked = tracking.get_tracked(&ClientOrderId::from("O-NEW")).unwrap();

        // Historical order from 1 hour earlier with the same numeric clientId must be rejected.
        let stale_ts = UnixNanos::from(submitted_at.as_u64() - 3_600_000_000_000);
        assert_eq!(
            tracking.resolve_client_order_id(
                Some(VenueOrderId::from("old-vid")),
                Some(cid),
                InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
                Some(stale_ts),
            ),
            None
        );

        let stale_order: BackpackOrder = serde_json::from_str(&format!(
            r#"{{"id":"old-vid","clientId":{cid},"createdAt":1789996400000,"orderType":"Limit","postOnly":true,"price":"100.00","quantity":"0.10","reduceOnly":false,"side":"Bid","status":"Filled","symbol":"SOL_USDC_PERP","timeInForce":"GTC"}}"#
        ))
        .unwrap();
        let fresh_venue_order: BackpackOrder = serde_json::from_str(&format!(
            r#"{{"id":"new-vid","clientId":{cid},"createdAt":1790000000500,"orderType":"Limit","postOnly":true,"price":"100.00","quantity":"0.10","reduceOnly":false,"side":"Bid","status":"Expired","symbol":"SOL_USDC_PERP","timeInForce":"GTC"}}"#
        ))
        .unwrap();

        let matched = find_unambiguous_candidate(
            &[stale_order, fresh_venue_order],
            &tracked,
            "SOL_USDC_PERP",
        )
        .unwrap();
        assert_eq!(matched.id, "new-vid");
    }

    #[rstest]
    fn test_fill_dedup_atomic_claim_is_scoped_per_market() {
        let mut tracking = OrderTracking::default();
        let acc = AccountId::from("BACKPACK-001");
        let btc = InstrumentId::from("BTC_USDC_PERP.BACKPACK");
        let sol = InstrumentId::from("SOL_USDC_PERP.BACKPACK");
        let tid = TradeId::from("1001");

        assert!(tracking.claim_fill(acc, btc, tid, None, Decimal::ONE));
        assert!(!tracking.claim_fill(acc, btc, tid, None, Decimal::ONE));
        assert!(tracking.claim_fill(acc, sol, tid, None, Decimal::ONE));
    }

    #[rstest]
    fn test_register_external_order_tracks_and_resolves() {
        let mut tracking = OrderTracking::default();
        let ext = test_limit_order("O-EXT-1", "SOL_USDC_PERP.BACKPACK", false);
        let vid = VenueOrderId::from("venue-ext-99");
        let coid = ClientOrderId::from("O-EXT-1");

        tracking.register_external_order(
            AccountId::from("BACKPACK-001"),
            coid,
            vid,
            Some(ext),
            UnixNanos::from(100),
        );
        assert_eq!(
            tracking.resolve_client_order_id(
                Some(vid),
                None,
                InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
                None,
            ),
            Some(coid)
        );
        let (_, needs_accept) = tracking.mark_terminal(coid, Some(vid)).unwrap();
        assert!(!needs_accept);
    }

    #[rstest]
    fn test_market_fok_preserves_time_in_force_and_pending_terminal_replays() {
        let mut builder = OrderTestBuilder::new(OrderType::Market);
        builder
            .trader_id(TraderId::from("TRADER-001"))
            .strategy_id(StrategyId::from("STRAT-001"))
            .instrument_id(InstrumentId::from("SOL_USDC_PERP.BACKPACK"))
            .client_order_id(ClientOrderId::from("O-MKT-FOK"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("0.50"))
            .time_in_force(TimeInForce::Fok);
        let mkt_fok = builder.build();
        let params = validate_and_build_order_params(&mkt_fok, 9).unwrap();
        assert_eq!(params.time_in_force, Some(BackpackTimeInForce::Fok));

        // Verify deferred pending terminal transitions become ready once fills satisfy required qty.
        let mut tracking = OrderTracking::default();
        let acc = AccountId::from("BACKPACK-001");
        let inst = InstrumentId::from("SOL_USDC_PERP.BACKPACK");
        let order = test_limit_order("O-DEFER", "SOL_USDC_PERP.BACKPACK", false);
        let coid = order.client_order_id();
        let vid = VenueOrderId::from("bp-defer-1");
        tracking
            .register_submission(order, UnixNanos::from(10))
            .unwrap();
        tracking.bind_venue_order_id(coid, vid);
        tracking.set_pending_terminal(
            coid,
            BackpackOrderStatus::Cancelled,
            Decimal::new(5, 2), // 0.05
            UnixNanos::from(200),
        );
        assert!(
            tracking
                .take_ready_pending_terminal(coid, Some(vid))
                .is_none()
        );
        assert!(tracking.claim_fill(
            acc,
            inst,
            TradeId::from("t-1"),
            Some(coid),
            Decimal::new(5, 2)
        ));
        let (_, status, ts, _) = tracking
            .take_ready_pending_terminal(coid, Some(vid))
            .unwrap();
        assert_eq!(status, BackpackOrderStatus::Cancelled);
        assert_eq!(ts, UnixNanos::from(200));
    }

    #[rstest]
    #[case(Some(true), true)]
    #[case(Some(false), false)]
    #[case(None, false)]
    fn test_ws_order_status_report_preserves_post_only_flag(
        #[case] wire_y: Option<bool>,
        #[case] expected_post_only: bool,
    ) {
        let mkt_json = r#"{"baseSymbol":"SOL","filters":{"price":{"maxPrice":"10000","minPrice":"0.01","tickSize":"0.01"},"quantity":{"maxQuantity":null,"minQuantity":"0.01","stepSize":"0.01"}},"fundingInterval":3600000,"marketType":"PERP","orderBookState":"Open","quoteSymbol":"USDC","symbol":"SOL_USDC_PERP","visible":true}"#;
        let market: crate::http::models::BackpackMarket = serde_json::from_str(mkt_json).unwrap();
        let inst =
            crate::http::parse::parse_perp_instrument(&market, *BACKPACK_VENUE, UnixNanos::from(1))
                .unwrap();

        let y_field = match wire_y {
            Some(v) => format!(r#","y":{v}"#),
            None => String::new(),
        };
        let raw = format!(
            r#"{{"e":"orderAccepted","E":1797158483000000,"T":1797158483000000,"s":"SOL_USDC_PERP","S":"Bid","o":"Limit","f":"GTC","q":"0.11","p":"46.00","r":false,"X":"New","i":"87292372541","z":"0","Z":"0"{y_field}}}"#
        );
        let update: BackpackWsOrderUpdate = serde_json::from_str(&raw).unwrap();
        let report = build_ws_order_status_report(
            &update,
            AccountId::from("BACKPACK-001"),
            &inst,
            None,
            VenueOrderId::from("87292372541"),
            UnixNanos::from(100),
            UnixNanos::from(200),
        )
        .unwrap();
        assert_eq!(report.post_only, expected_post_only);
    }

    #[rstest]
    fn test_external_fill_before_register_merges_disjoint_and_bounds_fifo() {
        let mut tracking = OrderTracking::default();
        let acc = AccountId::from("BACKPACK-001");
        let inst = InstrumentId::from("SOL_USDC_PERP.BACKPACK");
        let vid = VenueOrderId::from("bp-ext-partial");
        let tid1 = TradeId::from("88628858");
        let tid2 = TradeId::from("88628859");

        // External partial fill arrives before register_external_order.
        assert!(tracking.claim_external_fill(acc, inst, vid, tid1, Decimal::new(9, 2)));
        // Duplicate of same external trade_id is rejected.
        assert!(!tracking.claim_external_fill(acc, inst, vid, tid1, Decimal::new(9, 2)));

        // Subsequent registration with stale cached order (filled_qty == 0) inherits delivered qty.
        let ext = test_limit_order("O-EXT-RACE", "SOL_USDC_PERP.BACKPACK", false);
        let coid = ext.client_order_id();
        tracking.register_external_order(acc, coid, vid, Some(ext), UnixNanos::from(100));
        assert_eq!(tracking.delivered_filled_qty(&coid), Decimal::new(9, 2));
        assert!(tracking.external_fill_order_fifo.is_empty());

        // Deferred terminal matching delivered qty resolves immediately without stalling.
        tracking.set_pending_terminal(
            coid,
            BackpackOrderStatus::Cancelled,
            Decimal::new(9, 2),
            UnixNanos::from(300),
        );
        let (_, status, _, _) = tracking
            .take_ready_pending_terminal(coid, Some(vid))
            .unwrap();
        assert_eq!(status, BackpackOrderStatus::Cancelled);

        // Disjoint merge + overlap dedup: cached order already has tid1 (0.04) while pre-register
        // WS claimed both tid1 (overlap) and tid2 (0.03 distinct) -> merged total must be 0.07.
        let mut tracking_merge = OrderTracking::default();
        let vid_m = VenueOrderId::from("bp-ext-merge");
        assert!(tracking_merge.claim_external_fill(acc, inst, vid_m, tid1, Decimal::new(4, 2)));
        assert!(tracking_merge.claim_external_fill(acc, inst, vid_m, tid2, Decimal::new(3, 2)));
        let mut cached_ord = test_limit_order("O-EXT-MERGE", "SOL_USDC_PERP.BACKPACK", false);
        let coid_m = cached_ord.client_order_id();
        cached_ord
            .apply(nautilus_model::events::OrderEventAny::Submitted(
                nautilus_model::events::OrderSubmitted::new(
                    cached_ord.trader_id(),
                    cached_ord.strategy_id(),
                    inst,
                    coid_m,
                    acc,
                    UUID4::new(),
                    UnixNanos::from(30),
                    UnixNanos::from(30),
                ),
            ))
            .unwrap();
        cached_ord
            .apply(nautilus_model::events::OrderEventAny::Accepted(
                nautilus_model::events::OrderAccepted::new(
                    cached_ord.trader_id(),
                    cached_ord.strategy_id(),
                    inst,
                    coid_m,
                    vid_m,
                    acc,
                    UUID4::new(),
                    UnixNanos::from(40),
                    UnixNanos::from(40),
                    false,
                ),
            ))
            .unwrap();
        let filled_ev = nautilus_model::events::OrderFilled::new(
            cached_ord.trader_id(),
            cached_ord.strategy_id(),
            inst,
            coid_m,
            vid_m,
            acc,
            tid1,
            cached_ord.order_side(),
            cached_ord.order_type(),
            Quantity::from("0.04"),
            Price::from("57.58"),
            Currency::USDC(),
            LiquiditySide::Maker,
            UUID4::new(),
            UnixNanos::from(50),
            UnixNanos::from(50),
            false,
            None,
            None,
            None,
        );
        cached_ord
            .apply(nautilus_model::events::OrderEventAny::Filled(filled_ev))
            .unwrap();
        tracking_merge.register_external_order(
            acc,
            coid_m,
            vid_m,
            Some(cached_ord),
            UnixNanos::from(100),
        );
        assert_eq!(
            tracking_merge.delivered_filled_qty(&coid_m),
            Decimal::new(7, 2)
        );

        // Unregistered external fill tracking stays strictly bounded by FIFO eviction.
        let mut tracking_cap = OrderTracking::default();
        for idx in 0..(MAX_PENDING_EXTERNAL_FILL_ORDERS + 25) {
            let v = VenueOrderId::from(format!("bp-cap-{idx}").as_str());
            let t = TradeId::from(format!("t-cap-{idx}").as_str());
            assert!(tracking_cap.claim_external_fill(acc, inst, v, t, Decimal::ONE));
        }
        assert_eq!(
            tracking_cap.external_fills_by_venue_id.len(),
            MAX_PENDING_EXTERNAL_FILL_ORDERS
        );
        assert!(
            !tracking_cap
                .external_fills_by_venue_id
                .contains_key(&VenueOrderId::from("bp-cap-0"))
        );
        assert!(
            tracking_cap
                .external_fills_by_venue_id
                .contains_key(&VenueOrderId::from(
                    format!("bp-cap-{}", MAX_PENDING_EXTERNAL_FILL_ORDERS + 24).as_str()
                ))
        );

        // Registration after FIFO eviction: delivered qty recovers cleanly from seen_fills via
        // targeted REST fill history without re-emitting the already-delivered fill.
        let evicted_vid = VenueOrderId::from("bp-cap-0");
        let evicted_tid = TradeId::from("t-cap-0");
        let evicted_ord = test_limit_order("O-EXT-EVICTED", "SOL_USDC_PERP.BACKPACK", false);
        let evicted_coid = evicted_ord.client_order_id();
        tracking_cap.register_external_order(
            acc,
            evicted_coid,
            evicted_vid,
            Some(evicted_ord),
            UnixNanos::from(200),
        );
        assert_eq!(
            tracking_cap.delivered_filled_qty(&evicted_coid),
            Decimal::ZERO
        );
        // Replaying the already-delivered trade does not re-emit a duplicate fill.
        assert!(!tracking_cap.claim_fill(acc, inst, evicted_tid, Some(evicted_coid), Decimal::ONE));
        // Pending terminal waits until seen-fill reconciliation reconstructs delivered qty.
        tracking_cap.set_pending_terminal(
            evicted_coid,
            BackpackOrderStatus::Cancelled,
            Decimal::ONE,
            UnixNanos::from(300),
        );
        assert!(
            tracking_cap
                .take_ready_pending_terminal(evicted_coid, Some(evicted_vid))
                .is_none()
        );
        tracking_cap.sync_delivered_qty_from_seen_fills(
            acc,
            inst,
            evicted_coid,
            &[(evicted_tid, Decimal::ONE), (evicted_tid, Decimal::ONE)],
        );
        assert_eq!(
            tracking_cap.delivered_filled_qty(&evicted_coid),
            Decimal::ONE
        );
        let (_, status, _, _) = tracking_cap
            .take_ready_pending_terminal(evicted_coid, Some(evicted_vid))
            .unwrap();
        assert_eq!(status, BackpackOrderStatus::Cancelled);
    }

    #[rstest]
    fn test_external_fill_dispatch_failure_leaves_fill_unclaimed() {
        let mkt_json = r#"{"baseSymbol":"SOL","filters":{"price":{"maxPrice":"10000","minPrice":"0.01","tickSize":"0.01"},"quantity":{"maxQuantity":null,"minQuantity":"0.01","stepSize":"0.01"}},"fundingInterval":3600000,"marketType":"PERP","orderBookState":"Open","quoteSymbol":"USDC","symbol":"SOL_USDC_PERP","visible":true}"#;
        let market: crate::http::models::BackpackMarket = serde_json::from_str(mkt_json).unwrap();
        let inst =
            crate::http::parse::parse_perp_instrument(&market, *BACKPACK_VENUE, UnixNanos::from(1))
                .unwrap();
        let raw_http = BackpackRawHttpClient::new(
            crate::common::enums::BackpackEnvironment::Mainnet,
            None,
            10,
            None,
            None,
            crate::signing::BackpackReceiveWindow::default(),
        )
        .unwrap();
        let http = BackpackHttpClient::from_raw(raw_http);
        http.cache_instrument(inst);

        let clock = get_atomic_clock_realtime();
        let acc = AccountId::from("BACKPACK-001");
        let mut emitter = ExecutionEventEmitter::new(
            clock,
            TraderId::from("TRADER-001"),
            acc,
            nautilus_model::enums::AccountType::Margin,
            None,
        );
        // Bind a closed receiver so try_send_execution_report returns Err.
        let (tx, rx) = mpsc::unbounded_channel();
        drop(rx);
        emitter.set_sender(tx);

        let tracking = Arc::new(Mutex::new(OrderTracking::default()));
        let raw = r#"{"e":"orderFill","E":1797158483000000,"T":1797158483000000,"s":"SOL_USDC_PERP","S":"Bid","o":"Limit","f":"GTC","q":"0.11","p":"57.58","r":false,"X":"PartiallyFilled","i":"bp-ext-fail","t":991122,"l":"0.05","L":"57.58","z":"0.05","Z":"2.879","n":"0.001","N":"USDC","m":true}"#;
        let update: BackpackWsOrderUpdate = serde_json::from_str(raw).unwrap();

        handle_ws_order_update(&update, &http, &emitter, &tracking, acc, clock);

        let guard = tracking.lock();
        assert!(!guard.has_seen_fill(
            acc,
            InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
            TradeId::from("991122"),
        ));
        assert!(guard.external_fills_by_venue_id.is_empty());
        assert!(guard.external_fill_order_fifo.is_empty());
    }
}
