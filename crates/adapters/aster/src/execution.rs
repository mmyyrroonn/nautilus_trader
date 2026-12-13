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

//! Live execution client for Aster Futures V3 (EIP-712 signed REST + User Data Stream).

use std::{
    sync::{
        Arc, Once,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use ahash::{AHashMap, AHashSet};
use anyhow::Context;
use async_trait::async_trait;
use futures_util::stream::{self, StreamExt};
use nautilus_common::{
    clients::ExecutionClient,
    live::runner::{get_exec_event_sender, try_get_exec_event_sender},
    messages::execution::{
        BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
        GenerateFillReportsBuilder, GenerateOrderStatusReport, GenerateOrderStatusReports,
        GenerateOrderStatusReportsBuilder, GeneratePositionStatusReports,
        GeneratePositionStatusReportsBuilder, ModifyOrder, QueryAccount, QueryOrder, SubmitOrder,
        SubmitOrderList,
    },
};
use nautilus_core::{
    Params, UUID4, UnixNanos,
    nanos::DurationNanos,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_live::{ExecutionClientCore, ExecutionEventEmitter};
use nautilus_model::{
    accounts::AccountAny,
    enums::{AccountType, OmsType, OrderSide, OrderType, PositionSide, TimeInForce},
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, Venue, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Quantity},
};
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use tokio_util::sync::CancellationToken;
use ustr::Ustr;

use crate::{
    common::{
        consts::ASTER_LISTEN_KEY_RENEWAL_SECS,
        credential::AsterCredential,
        currency::resolve_currency,
        enums::{AsterExecutionType, AsterOrderStatus, AsterPositionSide, AsterTimeInForce},
        parse::{AsterInstrumentSelector, millis_to_nanos, parse_decimal},
        symbol::format_aster_symbol,
    },
    config::AsterExecutionClientConfig,
    data::fetch_filtered_instruments,
    http::{
        AsterHttpClient,
        client::{ASTER_HISTORY_MAX_INTERVAL_MS, ASTER_HISTORY_PAGE_LIMIT},
        models::{AsterBalance, AsterOrder, AsterPositionRisk},
        query::AsterParams,
    },
    websocket::{
        AsterUserStreamClient,
        messages::{AsterUserWsMessage, AsterWsBalanceUpdate},
        parse::{
            is_immediate_gtx_expiry_update, mark_report_post_only_rejected,
            order_update_tx_time_ms, parse_order_update_to_fill_report,
            parse_order_update_to_status_report,
        },
    },
};

const MAX_CLIENT_ORDER_ID_LEN: usize = 36;
const DEFAULT_REPORT_LOOKBACK_MS: i64 = 24 * 60 * 60 * 1_000;
const MAX_HISTORY_PAGES_PER_SYMBOL: usize = 20;
const RECONCILE_MAX_CONCURRENCY: usize = 4;
const MAX_TRACKED_GTX_ORDERS: usize = 1024;
const GTX_TRACKING_RETENTION_MS: i64 = 60_000;
const MAX_UNKNOWN_ORDER_RECONCILE_MISSES: u8 = 2;
const BALANCE_STALE_MAX_RETRIES: u32 = 4;
const BALANCE_STALE_RETRY_INITIAL_MS: u64 = 150;
const RECONNECT_BACKOFF_INITIAL_SECS: u64 = 1;
const RECONNECT_BACKOFF_MAX_SECS: u64 = 30;
const RECONNECT_TRADE_OVERLAP_MS: i64 = 5_000;

static FREE_ABOVE_TOTAL_WARNED: Once = Once::new();

#[derive(Clone, Copy, Debug)]
struct SymbolContext {
    instrument_id: InstrumentId,
    price_precision: u8,
    size_precision: u8,
    settlement_currency: Currency,
}

#[derive(Debug, Default)]
struct InstrumentIndex {
    by_id: AHashMap<InstrumentId, InstrumentAny>,
    by_symbol: AHashMap<Ustr, InstrumentAny>,
}

impl InstrumentIndex {
    fn replace(&mut self, instruments: Vec<InstrumentAny>) {
        self.by_id.clear();
        self.by_symbol.clear();
        for inst in instruments {
            self.by_symbol
                .insert(inst.raw_symbol().inner(), inst.clone());
            self.by_id.insert(inst.id(), inst);
        }
    }

    fn insert(&mut self, inst: InstrumentAny) {
        self.by_symbol
            .insert(inst.raw_symbol().inner(), inst.clone());
        self.by_id.insert(inst.id(), inst);
    }

    fn contains_id(&self, id: &InstrumentId) -> bool {
        self.by_id.contains_key(id)
    }

    fn context_by_id(&self, id: &InstrumentId) -> Option<(String, SymbolContext)> {
        let inst = self.by_id.get(id)?;
        Some((inst.raw_symbol().to_string(), Self::to_context(inst)))
    }

    fn context_by_symbol(&self, symbol: &Ustr) -> Option<SymbolContext> {
        self.by_symbol.get(symbol).map(Self::to_context)
    }

    fn all(&self) -> Vec<InstrumentAny> {
        self.by_id.values().cloned().collect()
    }

    fn symbols(&self) -> Vec<String> {
        self.by_symbol.keys().map(|s| s.to_string()).collect()
    }

    fn to_context(inst: &InstrumentAny) -> SymbolContext {
        SymbolContext {
            instrument_id: inst.id(),
            price_precision: inst.price_precision(),
            size_precision: inst.size_precision(),
            settlement_currency: inst.settlement_currency(),
        }
    }
}

/// Aster wire payload for `POST /fapi/v3/order`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AsterOrderRequest {
    /// Venue symbol.
    pub symbol: String,
    /// `BUY` or `SELL`.
    pub side: &'static str,
    /// `LIMIT` or `MARKET`.
    pub order_type: &'static str,
    /// Base-asset order quantity.
    pub quantity: String,
    /// Optional limit price.
    pub price: Option<String>,
    /// `GTC`, `IOC`, `FOK`, or `GTX` (post-only).
    pub time_in_force: Option<&'static str>,
    /// Whether the order may only reduce an open position.
    pub reduce_only: bool,
    /// Client order ID echoed as `newClientOrderId`.
    pub client_order_id: String,
}

impl AsterOrderRequest {
    /// Converts this order request into insertion-ordered V3 parameters.
    #[must_use]
    pub fn to_params(&self) -> AsterParams {
        AsterParams::new()
            .with("symbol", &self.symbol)
            .with("side", self.side)
            .with("type", self.order_type)
            .with("quantity", &self.quantity)
            .with_opt("price", self.price.as_deref())
            .with_opt("timeInForce", self.time_in_force)
            .with_opt("reduceOnly", self.reduce_only.then_some("true"))
            .with("newClientOrderId", &self.client_order_id)
    }
}

/// Returns whether `value` satisfies Aster's `^[.A-Z:/a-z0-9_-]{1,36}$` client-order-ID rule.
#[must_use]
pub fn is_valid_client_order_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_CLIENT_ORDER_ID_LEN
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b':' | b'/' | b'_' | b'-'))
}

/// Converts a Nautilus [`OrderAny`] into a validated [`AsterOrderRequest`].
///
/// # Errors
///
/// Returns an error if the order is quote-denominated, carries an invalid client order ID, or
/// uses an unsupported order type / time in force.
pub fn build_order_request(order: &OrderAny, symbol: String) -> anyhow::Result<AsterOrderRequest> {
    anyhow::ensure!(
        !order.is_quote_quantity(),
        "Aster order quantities are denominated in the base asset; quote-denominated \
         quantities (`quote_quantity`) are not supported"
    );

    let client_order_id = order.client_order_id().to_string();
    anyhow::ensure!(
        is_valid_client_order_id(&client_order_id),
        "Client order ID '{client_order_id}' is not accepted by Aster: must match \
         ^[.A-Z:/a-z0-9_-]{{1,36}}$"
    );

    let side = match order.order_side() {
        OrderSide::Buy => "BUY",
        OrderSide::Sell => "SELL",
    };
    let quantity = order.quantity().to_string();

    match order.order_type() {
        OrderType::Market => {
            anyhow::ensure!(
                matches!(order.time_in_force(), TimeInForce::Gtc | TimeInForce::Ioc),
                "Aster supports GTC and IOC for MARKET orders, received {:?}",
                order.time_in_force(),
            );
            Ok(AsterOrderRequest {
                symbol,
                side,
                order_type: "MARKET",
                quantity,
                price: None,
                time_in_force: None,
                reduce_only: order.is_reduce_only(),
                client_order_id,
            })
        }
        OrderType::Limit => {
            let price = order
                .price()
                .ok_or_else(|| anyhow::anyhow!("LIMIT order requires a price"))?;
            let time_in_force = if order.is_post_only() {
                anyhow::ensure!(
                    order.time_in_force() == TimeInForce::Gtc,
                    "Aster post-only (GTX) orders require TimeInForce::Gtc, received {:?}",
                    order.time_in_force(),
                );
                "GTX"
            } else {
                match order.time_in_force() {
                    TimeInForce::Gtc => "GTC",
                    TimeInForce::Ioc => "IOC",
                    TimeInForce::Fok => "FOK",
                    other => anyhow::bail!(
                        "Aster supports GTC, IOC, and FOK for LIMIT orders, received {other:?}"
                    ),
                }
            };

            Ok(AsterOrderRequest {
                symbol,
                side,
                order_type: "LIMIT",
                quantity,
                price: Some(price.to_string()),
                time_in_force: Some(time_in_force),
                reduce_only: order.is_reduce_only(),
                client_order_id,
            })
        }
        other => anyhow::bail!(
            "Aster execution supports LIMIT and MARKET orders only, received {other:?}"
        ),
    }
}

fn parse_account_balances_with_timestamps(balances: &[AsterBalance]) -> Vec<(AccountBalance, i64)> {
    let mut parsed = Vec::with_capacity(balances.len());

    for balance in balances {
        let currency = resolve_currency(balance.asset.as_str());
        let (Ok(total), Ok(available)) = (balance.total(), balance.available()) else {
            log::warn!("Skipping Aster balance for {currency}: unparsable amounts");
            continue;
        };
        let Some(free) = available else {
            log::warn!("Skipping Aster balance for {currency}: availableBalance omitted by venue");
            continue;
        };
        if free > total {
            FREE_ABOVE_TOTAL_WARNED.call_once(|| {
                log::warn!(
                    "Aster reports availableBalance {free} above walletBalance {total} for \
                     {currency}; clamping free to total"
                );
            });
        }
        let update_ms = balance.update_time.unwrap_or(0).max(0);
        match AccountBalance::from_total_and_free(total, free, currency) {
            Ok(account_balance) => parsed.push((account_balance, update_ms)),
            Err(e) => log::warn!("Skipping Aster balance for {currency}: {e}"),
        }
    }

    parsed
}

/// Converts Aster REST balance rows into Nautilus [`AccountBalance`] entries.
///
/// Preserves explicit zero rows so drained assets clear cached balances, registers unknown venue
/// asset codes dynamically, skips rows missing `availableBalance` (never fabricating `free = total`),
/// and clamps cross-margin `availableBalance > walletBalance` to `total`.
#[must_use]
pub fn parse_account_balances(balances: &[AsterBalance]) -> Vec<AccountBalance> {
    parse_account_balances_with_timestamps(balances)
        .into_iter()
        .map(|(balance, _)| balance)
        .collect()
}

struct ParsedPositions {
    reports: Vec<PositionStatusReport>,
    clean: bool,
}

fn parse_position_snapshot(
    positions: &[AsterPositionRisk],
    scope: &[InstrumentAny],
    account_id: AccountId,
    ts_now: UnixNanos,
    infer_flat: bool,
) -> ParsedPositions {
    let mut reports = Vec::new();
    let mut seen = AHashSet::new();
    let mut clean = true;

    for pos in positions {
        if !seen.insert(pos.symbol) {
            log::error!("Duplicate Aster positionRisk symbol '{}'", pos.symbol);
            clean = false;
            continue;
        }
        if pos
            .position_side
            .is_some_and(|side| side != AsterPositionSide::Both)
        {
            log::error!(
                "Aster positionRisk for '{}' is not one-way (positionSide={:?})",
                pos.symbol,
                pos.position_side
            );
            clean = false;
            continue;
        }
        let signed = match pos.signed_quantity() {
            Ok(v) => v,
            Err(e) => {
                log::error!(
                    "Failed to parse Aster positionAmt for '{}': {e}",
                    pos.symbol
                );
                clean = false;
                continue;
            }
        };
        let side = if signed > Decimal::ZERO {
            PositionSide::Long
        } else if signed < Decimal::ZERO {
            PositionSide::Short
        } else {
            PositionSide::Flat
        };
        let avg_px = match parse_decimal(&pos.entry_price, "entryPrice") {
            Ok(px) => Some(px),
            Err(_) if side == PositionSide::Flat => None,
            Err(e) => {
                log::error!("Failed to parse Aster entryPrice for '{}': {e}", pos.symbol);
                clean = false;
                continue;
            }
        };

        let Some(instrument) = scope.iter().find(|i| i.raw_symbol().inner() == pos.symbol) else {
            continue;
        };

        match Quantity::from_decimal_dp(signed.abs(), instrument.size_precision()) {
            Ok(quantity) => reports.push(PositionStatusReport::new(
                account_id,
                instrument.id(),
                side,
                quantity,
                pos.update_time.map_or(ts_now, millis_to_nanos),
                ts_now,
                Some(UUID4::new()),
                None,
                avg_px,
            )),
            Err(e) => {
                log::error!(
                    "Failed to convert Aster position qty for '{}': {e}",
                    pos.symbol
                );
                clean = false;
            }
        }
    }

    if infer_flat && clean {
        for instrument in scope {
            if seen.contains(&instrument.raw_symbol().inner()) {
                continue;
            }
            if let Ok(quantity) =
                Quantity::from_decimal_dp(Decimal::ZERO, instrument.size_precision())
            {
                reports.push(PositionStatusReport::new(
                    account_id,
                    instrument.id(),
                    PositionSide::Flat,
                    quantity,
                    ts_now,
                    ts_now,
                    Some(UUID4::new()),
                    None,
                    None,
                ));
            }
        }
    }

    ParsedPositions { reports, clean }
}

fn aster_order_rank(order: &AsterOrder) -> anyhow::Result<(u8, Decimal, i64)> {
    let stage = match order.status {
        s if s.is_terminal() => 2,
        AsterOrderStatus::PartiallyFilled => 1,
        _ => 0,
    };
    let filled = parse_decimal(&order.executed_qty, "executedQty")?;
    let ts = order.update_time.or(order.time).unwrap_or(0);
    Ok((stage, filled, ts))
}

/// Merges `incoming` into `orders` keyed by `(symbol, order_id)` so a stale working snapshot from
/// `openOrders` can never overwrite a newer terminal or more-filled snapshot from `allOrders` or a
/// targeted lookup, and symbols with colliding numeric order IDs remain isolated.
///
/// Propagates parsing errors if `incoming.executed_qty` is malformed rather than silently ranking
/// a corrupt row below an older valid snapshot.
fn merge_aster_order(
    orders: &mut AHashMap<(Ustr, i64), AsterOrder>,
    incoming: AsterOrder,
) -> anyhow::Result<()> {
    let incoming_rank = aster_order_rank(&incoming)?;
    let key = (incoming.symbol, incoming.order_id);
    match orders.entry(key) {
        std::collections::hash_map::Entry::Vacant(entry) => {
            entry.insert(incoming);
        }
        std::collections::hash_map::Entry::Occupied(mut entry) => {
            let existing_rank = aster_order_rank(entry.get())?;
            if incoming_rank >= existing_rank {
                entry.insert(incoming);
            }
        }
    }
    Ok(())
}

fn track_order_open_state(
    known_open_orders: &Mutex<AHashMap<(Ustr, i64), u8>>,
    symbol: Ustr,
    order_id: i64,
    status: AsterOrderStatus,
) {
    let key = (symbol, order_id);
    if matches!(
        status,
        AsterOrderStatus::New | AsterOrderStatus::PartiallyFilled
    ) {
        known_open_orders.lock().insert(key, 0);
    } else if status.is_terminal() {
        known_open_orders.lock().remove(&key);
    }
}

fn record_recent_gtx_new(
    recent_gtx_new: &mut AHashMap<(Ustr, i64), i64>,
    key: (Ustr, i64),
    tx_time_ms: i64,
) {
    if tx_time_ms <= 0 {
        return;
    }
    if recent_gtx_new.len() >= MAX_TRACKED_GTX_ORDERS {
        let cutoff = tx_time_ms.saturating_sub(GTX_TRACKING_RETENTION_MS);
        recent_gtx_new.retain(|_, ts| *ts >= cutoff);
        if recent_gtx_new.len() >= MAX_TRACKED_GTX_ORDERS
            && let Some(oldest_key) = recent_gtx_new
                .iter()
                .min_by_key(|(_, ts)| **ts)
                .map(|(k, _)| *k)
        {
            recent_gtx_new.remove(&oldest_key);
        }
    }
    recent_gtx_new.insert(key, tx_time_ms);
}

#[derive(Debug, Default)]
struct BalancePublishState {
    asset_event_ms: AHashMap<Currency, i64>,
    /// Per-currency minimum `updateTime` (ms) expected from a triggered REST refresh following a
    /// non-zero WS `ACCOUNT_UPDATE`.
    pending_rest_ms: AHashMap<Currency, i64>,
}

/// Coordinates REST balance refreshes with live WS `ACCOUNT_UPDATE` events.
///
/// Each WS `ACCOUNT_UPDATE` bumps `seq`. Both WS zero-wallet emissions and REST publications
/// serialize their generation check, per-asset venue timestamp watermarks, and emission under
/// `publish_state` (never held across `.await`), preventing both stale REST responses and
/// delayed WS zero-wallet frames from overwriting newer balances.
#[derive(Debug, Default)]
struct BalanceRefreshCoordinator {
    seq: AtomicU64,
    in_flight: AtomicBool,
    publish_state: Mutex<BalancePublishState>,
}

impl BalanceRefreshCoordinator {
    fn invalidate(&self) {
        let _guard = self.publish_state.lock();
        self.seq.fetch_add(1, Ordering::AcqRel);
    }

    fn reset(&self) {
        let mut state = self.publish_state.lock();
        self.seq.fetch_add(1, Ordering::AcqRel);
        state.asset_event_ms.clear();
        state.pending_rest_ms.clear();
    }

    fn filter_and_record_rest_balances(
        state: &mut BalancePublishState,
        parsed: Vec<(AccountBalance, i64)>,
    ) -> (Vec<AccountBalance>, bool) {
        let mut fresh = Vec::with_capacity(parsed.len());
        let mut saw_stale_pending = false;
        for (balance, update_ms) in parsed {
            let prev_ms = state
                .asset_event_ms
                .get(&balance.currency)
                .copied()
                .unwrap_or(0);
            if prev_ms > 0 && update_ms < prev_ms {
                if state
                    .pending_rest_ms
                    .get(&balance.currency)
                    .is_some_and(|&target| update_ms < target)
                {
                    saw_stale_pending = true;
                }
                continue;
            }
            if update_ms > prev_ms {
                state.asset_event_ms.insert(balance.currency, update_ms);
            }
            if state
                .pending_rest_ms
                .get(&balance.currency)
                .is_some_and(|&target| update_ms >= target)
            {
                state.pending_rest_ms.remove(&balance.currency);
            }
            fresh.push(balance);
        }
        (fresh, saw_stale_pending)
    }

    /// Processes a live WS `ACCOUNT_UPDATE` balance batch under `publish_state`.
    ///
    /// Emits zero-wallet updates directly only when the venue timestamp is strictly newer than
    /// the last observed timestamp for that currency; returns `true` when an authoritative REST
    /// balance refresh is required.
    fn handle_ws_account_update(
        &self,
        balances: &[AsterWsBalanceUpdate],
        ws_ts_ms: i64,
        ts_event: UnixNanos,
        emitter: &ExecutionEventEmitter,
    ) -> bool {
        let mut fresh_zeros = Vec::new();
        let mut needs_rest_refresh = false;

        let mut state = self.publish_state.lock();
        for b in balances {
            let currency = resolve_currency(b.asset.as_str());
            let prev_ms = state.asset_event_ms.get(&currency).copied().unwrap_or(0);
            match b.parsed_wallet_balance() {
                Ok(wb) if wb.is_zero() => {
                    if ws_ts_ms > 0 && ws_ts_ms > prev_ms {
                        if let Ok(bal) = AccountBalance::from_total_and_free(
                            Decimal::ZERO,
                            Decimal::ZERO,
                            currency,
                        ) {
                            state.asset_event_ms.insert(currency, ws_ts_ms);
                            state.pending_rest_ms.remove(&currency);
                            fresh_zeros.push(bal);
                        }
                    } else {
                        // Missing, equal, or older timestamp cannot prove a zero-wallet WS row is
                        // newer than the cached balance; fall back to authoritative REST refresh.
                        needs_rest_refresh = true;
                    }
                }
                Ok(_) | Err(_) => {
                    if ws_ts_ms > prev_ms {
                        state.asset_event_ms.insert(currency, ws_ts_ms);
                    }
                    if ws_ts_ms > 0 {
                        let entry = state.pending_rest_ms.entry(currency).or_insert(0);
                        *entry = (*entry).max(ws_ts_ms);
                    }
                    needs_rest_refresh = true;
                }
            }
        }

        if !fresh_zeros.is_empty() {
            self.seq.fetch_add(1, Ordering::AcqRel);
            emitter.emit_account_state(fresh_zeros, Vec::new(), true, ts_event, None);
        } else if needs_rest_refresh {
            self.seq.fetch_add(1, Ordering::AcqRel);
        }

        needs_rest_refresh
    }

    async fn fetch_and_publish(
        &self,
        http: &AsterHttpClient,
        emitter: &ExecutionEventEmitter,
        clock: &'static AtomicTime,
        require_emission: bool,
    ) -> anyhow::Result<bool> {
        let observed = self.seq.load(Ordering::Acquire);
        let raw = http
            .query_balances()
            .await
            .map_err(|e| anyhow::anyhow!("Aster balance query failed: {e}"))?;
        let parsed = parse_account_balances_with_timestamps(&raw);
        let ts_event = clock.get_time_ns();

        let mut state = self.publish_state.lock();
        if self.seq.load(Ordering::Acquire) != observed {
            return Ok(false);
        }
        let (fresh, _) = Self::filter_and_record_rest_balances(&mut state, parsed);
        if fresh.is_empty() {
            if require_emission {
                anyhow::bail!("Aster initial balance response contained no usable account rows");
            }
            return Ok(false);
        }
        emitter.emit_account_state(fresh, Vec::new(), true, ts_event, None);
        Ok(true)
    }

    fn trigger(
        self: &Arc<Self>,
        http: AsterHttpClient,
        emitter: ExecutionEventEmitter,
        clock: &'static AtomicTime,
        cancel: CancellationToken,
    ) {
        self.seq.fetch_add(1, Ordering::AcqRel);
        if self
            .in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        let coordinator = Arc::clone(self);
        tokio::spawn(async move {
            let mut stale_retries: u32 = 0;
            loop {
                if cancel.is_cancelled() {
                    coordinator.in_flight.store(false, Ordering::Release);
                    return;
                }
                let observed = coordinator.seq.load(Ordering::Acquire);
                let mut retry_stale = false;
                match http.query_balances().await {
                    Ok(raw) => {
                        let parsed = parse_account_balances_with_timestamps(&raw);
                        let ts_event = clock.get_time_ns();
                        let (superseded, saw_stale_pending) = {
                            let mut state = coordinator.publish_state.lock();
                            if cancel.is_cancelled() {
                                coordinator.in_flight.store(false, Ordering::Release);
                                return;
                            }
                            if coordinator.seq.load(Ordering::Acquire) == observed {
                                let (fresh, stale_pending) =
                                    Self::filter_and_record_rest_balances(&mut state, parsed);
                                if !fresh.is_empty() {
                                    emitter.emit_account_state(
                                        fresh,
                                        Vec::new(),
                                        true,
                                        ts_event,
                                        None,
                                    );
                                }
                                (false, stale_pending)
                            } else {
                                (true, false)
                            }
                        };
                        if superseded {
                            stale_retries = 0;
                            continue;
                        }
                        if saw_stale_pending {
                            if stale_retries < BALANCE_STALE_MAX_RETRIES {
                                retry_stale = true;
                            } else {
                                log::warn!(
                                    "Aster REST balance refresh remained behind WS watermark after \
                                     {BALANCE_STALE_MAX_RETRIES} retries; awaiting next event"
                                );
                                coordinator.publish_state.lock().pending_rest_ms.clear();
                            }
                        } else {
                            stale_retries = 0;
                        }
                    }
                    Err(e) => {
                        log::warn!("Aster balance refresh after ACCOUNT_UPDATE failed: {e}");
                    }
                }

                if retry_stale {
                    let delay_ms = BALANCE_STALE_RETRY_INITIAL_MS
                        .saturating_mul(1_u64 << stale_retries.min(6));
                    stale_retries += 1;
                    tokio::select! {
                        () = cancel.cancelled() => {
                            coordinator.in_flight.store(false, Ordering::Release);
                            return;
                        }
                        () = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                    }
                    continue;
                }

                coordinator.in_flight.store(false, Ordering::Release);
                if !cancel.is_cancelled()
                    && coordinator.seq.load(Ordering::Acquire) != observed
                    && coordinator
                        .in_flight
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    stale_retries = 0;
                    continue;
                }
                break;
            }
        });
    }
}

/// Live execution client for Aster Futures V3.
#[derive(Debug)]
pub struct AsterExecutionClient {
    core: ExecutionClientCore,
    clock: &'static AtomicTime,
    venue: Venue,
    config: AsterExecutionClientConfig,
    selector: AsterInstrumentSelector,
    http_client: AsterHttpClient,
    emitter: ExecutionEventEmitter,
    instruments: Arc<RwLock<InstrumentIndex>>,
    balance_refresh: Arc<BalanceRefreshCoordinator>,
    known_open_orders: Arc<Mutex<AHashMap<(Ustr, i64), u8>>>,
    cancellation_token: CancellationToken,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl AsterExecutionClient {
    /// Creates a new [`AsterExecutionClient`].
    ///
    /// # Errors
    ///
    /// Returns an error if config validation, credential resolution, or HTTP client setup fails.
    pub fn new(
        core: ExecutionClientCore,
        config: AsterExecutionClientConfig,
    ) -> anyhow::Result<Self> {
        let venue = config.resolved_venue();
        let selector = AsterInstrumentSelector::new(&config.instrument_provider, venue)?;
        let credential = AsterCredential::resolve(
            config
                .signer_private_key
                .as_ref()
                .map(nautilus_core::string::secret::SecretString::expose_secret),
            config.signer_address.as_deref(),
            config.user_address.as_deref(),
            config.environment,
        )?;
        let proxy_url = config
            .proxy_url
            .as_ref()
            .map(|s| s.expose_secret().to_owned());

        let http_client = AsterHttpClient::new(
            &config.resolved_http_url(),
            Some(credential),
            Some(config.http_timeout_secs),
            proxy_url,
        )
        .context("failed to build Aster execution HTTP client")?;

        let clock = get_atomic_clock_realtime();
        let mut emitter = ExecutionEventEmitter::new(
            clock,
            core.trader_id,
            core.account_id,
            AccountType::Margin,
            None,
        );
        if let Some(sender) = try_get_exec_event_sender() {
            emitter.set_sender(sender);
        }

        Ok(Self {
            core,
            clock,
            venue,
            config,
            selector,
            http_client,
            emitter,
            instruments: Arc::new(RwLock::new(InstrumentIndex::default())),
            balance_refresh: Arc::new(BalanceRefreshCoordinator::default()),
            known_open_orders: Arc::new(Mutex::new(AHashMap::new())),
            cancellation_token: CancellationToken::new(),
            tasks: Mutex::new(Vec::new()),
        })
    }

    /// Returns a clone of the underlying signed HTTP client.
    #[must_use]
    pub fn http_client(&self) -> AsterHttpClient {
        self.http_client.clone()
    }

    fn spawn_task<F>(&self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let handle = tokio::spawn(fut);
        let mut guard = self.tasks.lock();
        guard.retain(|h| !h.is_finished());
        guard.push(handle);
    }

    async fn load_instruments(&self) -> anyhow::Result<()> {
        if !self.selector.should_fetch_exchange_info() {
            log::warn!(
                "AsterExecutionClient has load_all=false and no load_ids; skipping exchangeInfo \
                 fetch on connect"
            );
            return Ok(());
        }

        let loaded = fetch_filtered_instruments(
            &self.http_client,
            &self.selector,
            self.venue,
            self.config.instrument_provider.log_warnings,
            self.clock.get_time_ns(),
        )
        .await?;

        let loaded_ids: AHashSet<InstrumentId> = loaded.iter().map(Instrument::id).collect();
        let missing: Vec<String> = self
            .selector
            .load_ids()
            .iter()
            .filter(|id| !loaded_ids.contains(id))
            .map(ToString::to_string)
            .collect();
        anyhow::ensure!(
            missing.is_empty(),
            "Requested Aster execution instruments could not be loaded from exchangeInfo: {}",
            missing.join(", ")
        );

        self.instruments.write().replace(loaded);
        Ok(())
    }

    async fn fetch_and_emit_account_state(&self) -> anyhow::Result<()> {
        let _ = self
            .balance_refresh
            .fetch_and_publish(&self.http_client, &self.emitter, self.clock, true)
            .await?;
        Ok(())
    }

    async fn build_order_status_reports_with_completeness(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<(Vec<OrderStatusReport>, bool)> {
        let ts_init = self.clock.get_time_ns();
        let now_ms = (ts_init.as_u64() / 1_000_000) as i64;
        let start_ms = cmd.start.map_or(now_ms - DEFAULT_REPORT_LOOKBACK_MS, |ts| {
            (ts.as_u64() / 1_000_000) as i64
        });
        let end_ms = cmd
            .end
            .map_or(now_ms, |ts| (ts.as_u64() / 1_000_000) as i64);

        let target_symbols: Vec<String> = match cmd.instrument_id {
            Some(id) => {
                let Some((symbol, _)) = self.instruments.read().context_by_id(&id) else {
                    anyhow::bail!("Aster instrument {id} is not loaded");
                };
                vec![symbol]
            }
            None => self.instruments.read().symbols(),
        };

        let mut complete = true;
        let mut by_order_id: AHashMap<(Ustr, i64), AsterOrder> = AHashMap::new();
        let allowed_symbols: AHashSet<Ustr> =
            target_symbols.iter().map(|s| Ustr::from(s)).collect();

        if cmd.open_only {
            let symbol = cmd.instrument_id.map(|_| target_symbols[0].as_str());
            let open_orders = self
                .http_client
                .query_open_orders(symbol)
                .await
                .map_err(|e| anyhow::anyhow!("Aster openOrders query failed: {e}"))?;
            for order in open_orders {
                if !allowed_symbols.contains(&order.symbol) {
                    continue;
                }
                merge_aster_order(&mut by_order_id, order)?;
            }
        } else {
            let http = &self.http_client;
            let all_orders_fut = async {
                let mut results = stream::iter(target_symbols.iter().cloned())
                    .map(|symbol| async move {
                        fetch_all_orders_window(http, &symbol, start_ms, end_ms).await
                    })
                    .buffer_unordered(RECONCILE_MAX_CONCURRENCY);
                let mut collected = Vec::new();
                let mut all_complete = true;
                while let Some(res) = results.next().await {
                    let (batch, sym_complete) = res?;
                    all_complete &= sym_complete;
                    collected.extend(batch);
                }
                Ok::<_, anyhow::Error>((collected, all_complete))
            };
            // Always merge currently open orders so older resting GTC orders placed before
            // `start_ms` are never invisible during startup or bounded history reconciliation.
            let open_symbol = cmd.instrument_id.map(|_| target_symbols[0].as_str());
            let open_orders_fut = async {
                self.http_client
                    .query_open_orders(open_symbol)
                    .await
                    .map_err(|e| anyhow::anyhow!("Aster openOrders query failed: {e}"))
            };

            let ((all_orders, all_complete), open_orders) =
                futures_util::try_join!(all_orders_fut, open_orders_fut)?;
            complete &= all_complete;
            for order in all_orders {
                if !allowed_symbols.contains(&order.symbol) {
                    continue;
                }
                merge_aster_order(&mut by_order_id, order)?;
            }
            for order in open_orders {
                if !allowed_symbols.contains(&order.symbol) {
                    continue;
                }
                merge_aster_order(&mut by_order_id, order)?;
            }
        }

        let mut reports = Vec::with_capacity(by_order_id.len());
        for order in by_order_id.values() {
            let Some(ctx) = self.instruments.read().context_by_symbol(&order.symbol) else {
                continue;
            };
            let report = order.to_order_status_report(
                self.core.account_id,
                ctx.instrument_id,
                ctx.price_precision,
                ctx.size_precision,
                self.config.treat_expired_as_canceled,
                ts_init,
            )?;
            track_order_open_state(
                &self.known_open_orders,
                order.symbol,
                order.order_id,
                order.status,
            );
            reports.push(report);
        }

        Ok((reports, complete))
    }

    async fn build_fill_reports_with_completeness(
        &self,
        cmd: &GenerateFillReports,
    ) -> anyhow::Result<(Vec<FillReport>, bool)> {
        let ts_init = self.clock.get_time_ns();
        let now_ms = (ts_init.as_u64() / 1_000_000) as i64;
        let start_ms = cmd.start.map_or(now_ms - DEFAULT_REPORT_LOOKBACK_MS, |ts| {
            (ts.as_u64() / 1_000_000) as i64
        });
        let end_ms = cmd
            .end
            .map_or(now_ms, |ts| (ts.as_u64() / 1_000_000) as i64);

        let symbols = match cmd.instrument_id {
            Some(id) => {
                let Some((symbol, _)) = self.instruments.read().context_by_id(&id) else {
                    anyhow::bail!("Aster instrument {id} is not loaded");
                };
                vec![symbol]
            }
            None => self.instruments.read().symbols(),
        };

        let symbol_contexts: Vec<(String, SymbolContext)> = {
            let guard = self.instruments.read();
            symbols
                .into_iter()
                .filter_map(|symbol| {
                    let ctx = guard.context_by_symbol(&Ustr::from(&symbol))?;
                    Some((symbol, ctx))
                })
                .collect()
        };

        let http = &self.http_client;
        let mut results = stream::iter(symbol_contexts)
            .map(|(symbol, ctx)| async move {
                let (trades, sym_complete) =
                    fetch_user_trades_window(http, &symbol, start_ms, end_ms).await?;
                Ok::<_, anyhow::Error>((ctx, trades, sym_complete))
            })
            .buffer_unordered(RECONCILE_MAX_CONCURRENCY);

        let mut raw_fills: Vec<(i64, i64, FillReport)> = Vec::new();
        let mut complete = true;
        while let Some(res) = results.next().await {
            let (ctx, trades, sym_complete) = res?;
            complete &= sym_complete;

            for trade in &trades {
                if let Some(filter_vid) = cmd.venue_order_id
                    && filter_vid.as_str() != trade.order_id.to_string()
                {
                    continue;
                }
                let report = trade.to_fill_report(
                    self.core.account_id,
                    ctx.instrument_id,
                    ctx.price_precision,
                    ctx.size_precision,
                    ctx.settlement_currency,
                    ts_init,
                )?;
                raw_fills.push((trade.time, trade.id, report));
            }
        }

        raw_fills.sort_by_key(|(time, trade_id, _)| (*time, *trade_id));
        let reports = raw_fills.into_iter().map(|(_, _, r)| r).collect();

        Ok((reports, complete))
    }

    async fn build_position_status_reports_with_completeness(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<ParsedPositions> {
        let scope: Vec<InstrumentAny> = match cmd.instrument_id {
            Some(id) => {
                let Some(inst) = self.instruments.read().by_id.get(&id).cloned() else {
                    anyhow::bail!("Aster instrument {id} is not loaded");
                };
                vec![inst]
            }
            None => self.instruments.read().all(),
        };
        if scope.is_empty() {
            return Ok(ParsedPositions {
                reports: Vec::new(),
                clean: true,
            });
        }

        let symbol = cmd.instrument_id.map(|id| format_aster_symbol(&id));
        let raw = self
            .http_client
            .query_position_risk(symbol.as_deref())
            .await
            .map_err(|e| anyhow::anyhow!("Aster positionRisk query failed: {e}"))?;

        let parsed = parse_position_snapshot(
            &raw,
            &scope,
            self.core.account_id,
            self.clock.get_time_ns(),
            true,
        );
        anyhow::ensure!(
            parsed.clean,
            "Aster positionRisk returned unparseable in-scope position rows; refusing partial \
             snapshot that could trigger synthetic flat closures"
        );
        Ok(parsed)
    }
}

#[async_trait(?Send)]
impl ExecutionClient for AsterExecutionClient {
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
        self.venue
    }

    fn oms_type(&self) -> OmsType {
        self.core.oms_type
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.core.cache().account_owned(&self.core.account_id)
    }

    fn requires_authoritative_fills(&self) -> bool {
        true
    }

    fn retain_unresolved_submissions(&self) -> bool {
        true
    }

    fn provides_bulk_position_coverage(&self, instrument_id: InstrumentId) -> bool {
        self.instruments.read().contains_id(&instrument_id)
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
            .emit_account_state(balances, margins, reported, ts_event, info);
        Ok(())
    }

    fn start(&mut self) -> anyhow::Result<()> {
        if self.core.is_started() {
            return Ok(());
        }
        self.emitter.set_sender(get_exec_event_sender());
        self.core.set_started();
        log::info!(
            "Started Aster execution client: client_id={}, account_id={}, venue={}, environment={}",
            self.core.client_id,
            self.core.account_id,
            self.venue,
            self.config.environment,
        );
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        if self.core.is_stopped() {
            return Ok(());
        }
        log::info!("Stopping Aster execution client {}", self.core.client_id);
        self.cancellation_token.cancel();
        self.balance_refresh.reset();
        self.known_open_orders.lock().clear();
        for handle in self.tasks.lock().drain(..) {
            handle.abort();
        }
        self.core.set_stopped();
        self.core.set_disconnected();
        Ok(())
    }

    fn on_instrument(&mut self, instrument: InstrumentAny) {
        if instrument.id().venue == self.venue {
            self.instruments.write().insert(instrument);
        }
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.core.is_connected() {
            return Ok(());
        }

        self.cancellation_token = CancellationToken::new();
        self.balance_refresh.reset();
        self.known_open_orders.lock().clear();
        self.load_instruments().await?;

        // Fail fast if Aster explicitly reports hedge (dual-side) mode, which is incompatible with
        // one-way netting orders and `reduceOnly`.
        match self.http_client.query_position_mode().await {
            Ok(mode) if mode.dual_side_position => {
                anyhow::bail!(
                    "Aster account {} is configured in hedge (dual-side) position mode; \
                     switch to one-way mode before trading with this netting execution client",
                    self.core.account_id
                );
            }
            Ok(_) => {}
            Err(e) => {
                log::warn!("Aster positionSide/dual query did not confirm position mode: {e}");
            }
        }

        self.fetch_and_emit_account_state().await?;

        // Establish the initial User Data Stream session BEFORE marking connected so orders
        // placed immediately after connect cannot miss execution events.
        let mut stream_client = AsterUserStreamClient::new(
            self.http_client.clone(),
            &self.config.resolved_ws_url(),
            self.config
                .proxy_url
                .as_ref()
                .map(|s| s.expose_secret().to_owned()),
            self.config.ws_heartbeat_secs,
            self.config.ws_connect_timeout_secs,
            self.config.transport_backend,
        );
        let initial_session = stream_client
            .open_session()
            .await
            .context("failed to open initial Aster user data stream")?;

        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let instruments = Arc::clone(&self.instruments);
        let balance_refresh = Arc::clone(&self.balance_refresh);
        let known_open_orders = Arc::clone(&self.known_open_orders);
        let account_id = self.core.account_id;
        let treat_expired_as_canceled = self.config.treat_expired_as_canceled;
        let ws_heartbeat_secs = self.config.ws_heartbeat_secs;
        let clock = self.clock;
        let cancel = self.cancellation_token.clone();

        self.spawn_task(async move {
            run_user_stream_loop(
                stream_client,
                initial_session,
                http,
                emitter,
                instruments,
                balance_refresh,
                known_open_orders,
                account_id,
                treat_expired_as_canceled,
                ws_heartbeat_secs,
                clock,
                cancel,
            )
            .await;
        });

        self.core.set_connected();
        log::info!("Aster execution client connected: {}", self.core.client_id);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        let was_connected = self.core.is_connected();
        if was_connected {
            log::info!(
                "Disconnecting Aster execution client {}",
                self.core.client_id
            );
        }
        self.cancellation_token.cancel();
        self.balance_refresh.reset();
        self.known_open_orders.lock().clear();
        let handles: Vec<_> = self.tasks.lock().drain(..).collect();
        let had_tasks = !handles.is_empty();
        for handle in handles {
            handle.abort();
            let _ = handle.await;
        }

        if (was_connected || had_tasks)
            && let Err(e) = self.http_client.close_listen_key().await
        {
            log::debug!("Aster listen key close failed during disconnect: {e}");
        }

        self.core.set_disconnected();
        if was_connected {
            log::info!(
                "Aster execution client disconnected: {}",
                self.core.client_id
            );
        }
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let order = self.core.cache().try_order_owned(&cmd.client_order_id)?;
        if order.is_closed() {
            log::warn!("Cannot submit closed order {}", order.client_order_id());
            return Ok(());
        }

        let symbol = match self
            .instruments
            .read()
            .context_by_id(&order.instrument_id())
        {
            Some((symbol, _)) => symbol,
            None => {
                self.emitter.emit_order_denied(
                    &order,
                    &format!("Aster instrument {} is not loaded", order.instrument_id()),
                );
                return Ok(());
            }
        };

        let request = match build_order_request(&order, symbol) {
            Ok(req) => req,
            Err(e) => {
                self.emitter.emit_order_denied(&order, &e.to_string());
                return Ok(());
            }
        };

        self.emitter.emit_order_submitted(&order);

        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let client_order_id = order.client_order_id();
        let is_post_only = order.is_post_only();

        self.spawn_task(async move {
            match http.submit_order(request.to_params()).await {
                Ok(resp) => {
                    log::debug!(
                        "Aster order submitted: client_order_id={client_order_id}, venue_order_id={}",
                        resp.order_id,
                    );
                }
                Err(e) if e.is_ambiguous_execution() => {
                    log::error!(
                        "Ambiguous Aster submit outcome for {client_order_id} ({e}); \
                         retaining order in flight for reconciliation"
                    );
                }
                Err(e) => {
                    let due_post_only = is_post_only && e.is_post_only_code();
                    log::warn!("Aster rejected order {client_order_id}: {e}");
                    emitter.emit_order_rejected(
                        &order,
                        &format!("submit-order-error: {e}"),
                        clock.get_time_ns(),
                        due_post_only,
                    );
                }
            }
        });

        Ok(())
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let reason = "Aster Futures V3 execution does not support contingent order lists";
        for init in cmd.order_inits {
            if let Ok(order) = self.core.cache().try_order_owned(&init.client_order_id) {
                self.emitter.emit_order_denied(&order, reason);
            } else if let Ok(order) =
                OrderAny::from_events(vec![nautilus_model::events::OrderEventAny::Initialized(
                    init,
                )])
            {
                self.emitter.emit_order_denied(&order, reason);
            }
        }
        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        let reason = "Aster Futures V3 does not support order modification; cancel and resubmit";
        log::warn!("{reason} (client_order_id={})", cmd.client_order_id);

        if let Ok(order) = self.core.cache().try_order_owned(&cmd.client_order_id) {
            self.emitter.emit_order_modify_denied(
                &order,
                reason,
                self.clock.get_time_ns(),
                Some(cmd.command_id),
            );
        } else {
            self.emitter.emit_order_modify_denied_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                cmd.venue_order_id,
                reason,
                self.clock.get_time_ns(),
                Some(cmd.command_id),
            );
        }
        Ok(())
    }

    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        for modify in cmd.modifies {
            self.modify_order(modify)?;
        }
        Ok(())
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let symbol = match self.instruments.read().context_by_id(&cmd.instrument_id) {
            Some((symbol, _)) => symbol,
            None => {
                self.emitter.emit_order_cancel_denied_event(
                    cmd.strategy_id,
                    cmd.instrument_id,
                    cmd.client_order_id,
                    cmd.venue_order_id,
                    &format!("Aster instrument {} is not loaded", cmd.instrument_id),
                    self.clock.get_time_ns(),
                    Some(cmd.command_id),
                );
                return Ok(());
            }
        };

        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let strategy_id = cmd.strategy_id;
        let instrument_id = cmd.instrument_id;
        let client_order_id = cmd.client_order_id;
        let venue_order_id = cmd.venue_order_id;
        let causation_id = Some(cmd.command_id);
        let venue_order_id_i64 = venue_order_id
            .as_ref()
            .and_then(|id| id.as_str().parse::<i64>().ok());

        self.spawn_task(async move {
            let result = match venue_order_id_i64 {
                Some(order_id) => http.cancel_order(&symbol, Some(order_id), None).await,
                None => {
                    http.cancel_order(&symbol, None, Some(client_order_id.as_str()))
                        .await
                }
            };

            match result {
                Ok(resp) => log::debug!(
                    "Aster cancel accepted: client_order_id={client_order_id}, status={:?}",
                    resp.status,
                ),
                Err(e) if e.is_local_failure() => {
                    log::warn!("Aster cancel failed locally for {client_order_id}: {e}");
                    emitter.emit_order_cancel_denied_event(
                        strategy_id,
                        instrument_id,
                        client_order_id,
                        venue_order_id,
                        &format!("cancel-order-error: {e}"),
                        clock.get_time_ns(),
                        causation_id,
                    );
                }
                Err(e) if e.is_venue_rejection() => {
                    log::warn!("Aster rejected cancel for {client_order_id}: {e}");
                    emitter.emit_order_cancel_rejected_event(
                        strategy_id,
                        instrument_id,
                        client_order_id,
                        venue_order_id,
                        &format!("cancel-order-error: {e}"),
                        clock.get_time_ns(),
                        causation_id,
                    );
                }
                Err(e) => {
                    log::warn!(
                        "Ambiguous Aster cancel failure for {client_order_id}; awaiting \
                         reconciliation: {e}"
                    );
                }
            }
        });

        Ok(())
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        for cancel in cmd.cancels {
            self.cancel_order(cancel)?;
        }
        Ok(())
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let symbol = self
            .instruments
            .read()
            .context_by_id(&cmd.instrument_id)
            .map_or_else(|| format_aster_symbol(&cmd.instrument_id), |(s, _)| s);
        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let clock = self.clock;
        let strategy_id = cmd.strategy_id;
        let instrument_id = cmd.instrument_id;
        let causation_id = Some(cmd.command_id);

        let Some(order_side) = cmd.order_side else {
            self.spawn_task(async move {
                match http.cancel_all_orders(&symbol).await {
                    Ok(resp) if resp.is_success() => {
                        log::debug!("Aster cancelled all open orders for {symbol}");
                    }
                    Ok(resp) => {
                        log::error!(
                            "Aster cancel-all for {symbol} returned {}: {}",
                            resp.code,
                            resp.msg
                        );
                    }
                    Err(e) => log::error!("Aster cancel-all failed for {symbol}: {e}"),
                }
            });
            return Ok(());
        };

        // Aster's `allOpenOrders` takes no side filter; cancel matching side orders individually
        // so resting orders on the opposite side are never disturbed.
        self.spawn_task(async move {
            let open_orders = match http.query_open_orders(Some(&symbol)).await {
                Ok(orders) => orders,
                Err(e) => {
                    log::error!("Aster openOrders query failed for side-filtered cancel-all: {e}");
                    return;
                }
            };

            for order in open_orders
                .iter()
                .filter(|o| OrderSide::from(o.side) == order_side)
            {
                match http.cancel_order(&symbol, Some(order.order_id), None).await {
                    Ok(_) => {}
                    Err(e) if e.is_unknown_order() => {}
                    Err(e) if e.is_venue_rejection() || e.is_local_failure() => {
                        if !order.client_order_id.is_empty()
                            && let Ok(coid) = ClientOrderId::new_checked(&order.client_order_id)
                        {
                            emitter.emit_order_cancel_rejected_event(
                                strategy_id,
                                instrument_id,
                                coid,
                                Some(VenueOrderId::new(order.order_id.to_string())),
                                &format!("cancel-order-error: {e}"),
                                clock.get_time_ns(),
                                causation_id,
                            );
                        }
                    }
                    Err(e) => {
                        log::warn!(
                            "Ambiguous Aster cancel failure for {} on {symbol}: {e}",
                            order.order_id
                        );
                    }
                }
            }
        });

        Ok(())
    }

    fn query_account(&self, _cmd: QueryAccount) -> anyhow::Result<()> {
        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let balance_refresh = Arc::clone(&self.balance_refresh);
        let clock = self.clock;

        self.spawn_task(async move {
            if let Err(e) = balance_refresh
                .fetch_and_publish(&http, &emitter, clock, false)
                .await
            {
                log::error!("Aster query_account failed: {e}");
            }
        });

        Ok(())
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        let Some((symbol, ctx)) = self.instruments.read().context_by_id(&cmd.instrument_id) else {
            anyhow::bail!("Aster instrument {} is not loaded", cmd.instrument_id);
        };

        let http = self.http_client.clone();
        let emitter = self.emitter.clone();
        let known_open_orders = Arc::clone(&self.known_open_orders);
        let clock = self.clock;
        let account_id = self.core.account_id;
        let treat_expired_as_canceled = self.config.treat_expired_as_canceled;
        let client_order_id = cmd.client_order_id;
        let venue_order_id_i64 = cmd
            .venue_order_id
            .as_ref()
            .and_then(|id| id.as_str().parse::<i64>().ok());

        self.spawn_task(async move {
            let result = match venue_order_id_i64 {
                Some(order_id) => http.query_order(&symbol, Some(order_id), None).await,
                None => {
                    http.query_order(&symbol, None, Some(client_order_id.as_str()))
                        .await
                }
            };

            match result {
                Ok(order) => match order.to_order_status_report(
                    account_id,
                    ctx.instrument_id,
                    ctx.price_precision,
                    ctx.size_precision,
                    treat_expired_as_canceled,
                    clock.get_time_ns(),
                ) {
                    Ok(report) => {
                        track_order_open_state(
                            &known_open_orders,
                            order.symbol,
                            order.order_id,
                            order.status,
                        );
                        emitter.send_order_status_report(report);
                    }
                    Err(e) => log::error!("Failed to build Aster OrderStatusReport: {e}"),
                },
                Err(e) => log::warn!("Aster query_order failed for {client_order_id}: {e}"),
            }
        });

        Ok(())
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let instrument_id = cmd.instrument_id.ok_or_else(|| {
            anyhow::anyhow!("Aster generate_order_status_report requires an instrument_id")
        })?;
        let Some((symbol, ctx)) = self.instruments.read().context_by_id(&instrument_id) else {
            anyhow::bail!("Aster instrument {instrument_id} is not loaded");
        };

        let venue_order_id = cmd
            .venue_order_id
            .as_ref()
            .and_then(|id| id.as_str().parse::<i64>().ok());
        let client_order_id = cmd.client_order_id.map(|id| id.to_string());
        anyhow::ensure!(
            venue_order_id.is_some() || client_order_id.is_some(),
            "Aster generate_order_status_report requires venue_order_id or client_order_id"
        );

        let order = match self
            .http_client
            .query_order(&symbol, venue_order_id, client_order_id.as_deref())
            .await
        {
            Ok(order) => order,
            Err(e) if e.is_unknown_order() => {
                if let Some(order_id) = venue_order_id {
                    self.known_open_orders
                        .lock()
                        .remove(&(Ustr::from(&symbol), order_id));
                }
                return Ok(None);
            }
            Err(e) => return Err(anyhow::anyhow!("Aster query_order failed: {e}")),
        };

        let report = order.to_order_status_report(
            self.core.account_id,
            ctx.instrument_id,
            ctx.price_precision,
            ctx.size_precision,
            self.config.treat_expired_as_canceled,
            self.clock.get_time_ns(),
        )?;
        track_order_open_state(
            &self.known_open_orders,
            order.symbol,
            order.order_id,
            order.status,
        );
        Ok(Some(report))
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let (reports, _) = self
            .build_order_status_reports_with_completeness(cmd)
            .await?;
        Ok(reports)
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        let (reports, _) = self.build_fill_reports_with_completeness(&cmd).await?;
        Ok(reports)
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        Ok(self
            .build_position_status_reports_with_completeness(cmd)
            .await?
            .reports)
    }

    async fn generate_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let ts_init = self.clock.get_time_ns();
        let effective_start = match lookback_mins {
            Some(mins) => ts_init.saturating_sub(DurationNanos::try_from_mins(mins)?),
            None => ts_init.saturating_sub(DurationNanos::from_millis(
                DEFAULT_REPORT_LOOKBACK_MS as u64,
            )),
        };

        let order_cmd = GenerateOrderStatusReportsBuilder::default()
            .ts_init(ts_init)
            .open_only(false)
            .start(Some(effective_start))
            .build()?;
        let fill_cmd = GenerateFillReportsBuilder::default()
            .ts_init(ts_init)
            .start(Some(effective_start))
            .build()?;
        let position_cmd = GeneratePositionStatusReportsBuilder::default()
            .ts_init(ts_init)
            .start(Some(effective_start))
            .build()?;

        let (
            (mut order_reports, orders_complete),
            (fill_reports, fills_complete),
            parsed_positions,
        ) = futures_util::try_join!(
            self.build_order_status_reports_with_completeness(&order_cmd),
            self.build_fill_reports_with_completeness(&fill_cmd),
            self.build_position_status_reports_with_completeness(&position_cmd),
        )?;

        let position_reports = parsed_positions.reports;
        let mut reports_complete = orders_complete && fills_complete && parsed_positions.clean;

        // A GTC order placed before `effective_start` can fill inside `[effective_start, now]`.
        // Fetch missing parent orders referenced by `fill_reports` so the execution manager never
        // drops them as orphans.
        let mut present_order_ids: AHashSet<(InstrumentId, VenueOrderId)> = order_reports
            .iter()
            .map(|r| (r.instrument_id, r.venue_order_id))
            .collect();
        let mut missing_parents: Vec<(InstrumentId, VenueOrderId)> = Vec::new();
        for fill in &fill_reports {
            if present_order_ids.insert((fill.instrument_id, fill.venue_order_id)) {
                missing_parents.push((fill.instrument_id, fill.venue_order_id));
            }
        }

        let mut parent_lookups = Vec::with_capacity(missing_parents.len());
        for (instrument_id, venue_order_id) in missing_parents {
            let Some((symbol, ctx)) = self.instruments.read().context_by_id(&instrument_id) else {
                reports_complete = false;
                continue;
            };
            let Some(order_id) = venue_order_id.as_str().parse::<i64>().ok() else {
                reports_complete = false;
                continue;
            };
            parent_lookups.push((symbol, ctx, order_id));
        }

        let http = &self.http_client;
        let mut parent_results = stream::iter(parent_lookups)
            .map(|(symbol, ctx, order_id)| async move {
                (
                    ctx,
                    order_id,
                    http.query_order(&symbol, Some(order_id), None).await,
                )
            })
            .buffer_unordered(RECONCILE_MAX_CONCURRENCY);

        while let Some((ctx, order_id, res)) = parent_results.next().await {
            match res {
                Ok(order) => match order.to_order_status_report(
                    self.core.account_id,
                    ctx.instrument_id,
                    ctx.price_precision,
                    ctx.size_precision,
                    self.config.treat_expired_as_canceled,
                    ts_init,
                ) {
                    Ok(report) => {
                        track_order_open_state(
                            &self.known_open_orders,
                            order.symbol,
                            order.order_id,
                            order.status,
                        );
                        order_reports.push(report);
                    }
                    Err(e) => {
                        log::warn!("Failed to parse parent Aster order {order_id}: {e}");
                        reports_complete = false;
                    }
                },
                Err(e) => {
                    log::warn!("Failed to fetch parent Aster order {order_id} for fill: {e}");
                    reports_complete = false;
                }
            }
        }

        let mut mass_status = ExecutionMassStatus::new(
            self.core.client_id,
            self.core.account_id,
            self.venue,
            ts_init,
            None,
        );
        mass_status.add_order_reports(order_reports);
        mass_status.add_fill_reports(fill_reports);
        mass_status.add_position_reports(position_reports);
        mass_status.set_report_window(Some(effective_start), reports_complete);

        Ok(Some(mass_status))
    }
}

fn build_initial_time_windows(start_ms: i64, end_ms: i64) -> Vec<(i64, i64)> {
    let mut windows = Vec::new();
    let mut cursor = start_ms;
    while cursor <= end_ms {
        let win_end = cursor
            .saturating_add(ASTER_HISTORY_MAX_INTERVAL_MS)
            .min(end_ms);
        windows.push((cursor, win_end));
        if win_end >= end_ms {
            break;
        }
        cursor = win_end.saturating_add(1);
    }
    // Reverse so popping from the stack walks chronologically from oldest to newest.
    windows.reverse();
    windows
}

/// Fetches Aster order history across `[start_ms, end_ms]` using bounded time-window bisection.
///
/// Bisecting any full page (`len >= limit`) works regardless of whether the venue orders rows
/// ascending or newest-first, deduplicates by `order_id`, and returns `complete = false` if a
/// single millisecond exceeds `limit` or the page cap is reached.
async fn fetch_all_orders_window(
    http: &AsterHttpClient,
    symbol: &str,
    start_ms: i64,
    end_ms: i64,
) -> anyhow::Result<(Vec<AsterOrder>, bool)> {
    let mut by_id: AHashMap<i64, AsterOrder> = AHashMap::new();
    let mut stack = build_initial_time_windows(start_ms, end_ms);
    let mut complete = true;
    let mut pages = 0_usize;

    while let Some((win_start, win_end)) = stack.pop() {
        if pages >= MAX_HISTORY_PAGES_PER_SYMBOL {
            complete = false;
            break;
        }
        pages += 1;

        let batch = http
            .query_all_orders(
                symbol,
                Some(win_start),
                Some(win_end),
                None,
                Some(ASTER_HISTORY_PAGE_LIMIT),
            )
            .await
            .map_err(|e| anyhow::anyhow!("Aster allOrders failed for {symbol}: {e}"))?;

        let full_page = batch.len() >= ASTER_HISTORY_PAGE_LIMIT as usize;
        for order in batch {
            by_id.insert(order.order_id, order);
        }

        if full_page {
            if win_end > win_start {
                let mid = win_start + (win_end - win_start) / 2;
                stack.push((mid.saturating_add(1), win_end));
                stack.push((win_start, mid));
            } else {
                complete = false;
            }
        }
    }

    Ok((by_id.into_values().collect(), complete))
}

/// Fetches Aster user trade history across `[start_ms, end_ms]` using bounded window bisection.
async fn fetch_user_trades_window(
    http: &AsterHttpClient,
    symbol: &str,
    start_ms: i64,
    end_ms: i64,
) -> anyhow::Result<(Vec<crate::http::models::AsterUserTrade>, bool)> {
    let mut by_id: AHashMap<i64, crate::http::models::AsterUserTrade> = AHashMap::new();
    let mut stack = build_initial_time_windows(start_ms, end_ms);
    let mut complete = true;
    let mut pages = 0_usize;

    while let Some((win_start, win_end)) = stack.pop() {
        if pages >= MAX_HISTORY_PAGES_PER_SYMBOL {
            complete = false;
            break;
        }
        pages += 1;

        let batch = http
            .query_user_trades(
                symbol,
                Some(win_start),
                Some(win_end),
                None,
                Some(ASTER_HISTORY_PAGE_LIMIT),
            )
            .await
            .map_err(|e| anyhow::anyhow!("Aster userTrades failed for {symbol}: {e}"))?;

        let full_page = batch.len() >= ASTER_HISTORY_PAGE_LIMIT as usize;
        for trade in batch {
            by_id.insert(trade.id, trade);
        }

        if full_page {
            if win_end > win_start {
                let mid = win_start + (win_end - win_start) / 2;
                stack.push((mid.saturating_add(1), win_end));
                stack.push((win_start, mid));
            } else {
                complete = false;
            }
        }
    }

    Ok((by_id.into_values().collect(), complete))
}

#[expect(clippy::too_many_arguments)]
async fn run_user_stream_loop(
    mut stream_client: AsterUserStreamClient,
    initial_session: crate::websocket::user_stream::AsterUserStreamSession,
    http: AsterHttpClient,
    emitter: ExecutionEventEmitter,
    instruments: Arc<RwLock<InstrumentIndex>>,
    balance_refresh: Arc<BalanceRefreshCoordinator>,
    known_open_orders: Arc<Mutex<AHashMap<(Ustr, i64), u8>>>,
    account_id: AccountId,
    treat_expired_as_canceled: bool,
    ws_heartbeat_secs: u64,
    clock: &'static AtomicTime,
    cancel: CancellationToken,
) {
    // Cover the full silent-TCP-blackhole detection interval (`3 * ws_heartbeat_secs`) plus
    // overlap so fills occurring before heartbeat timeout fires are never missed.
    let silent_drop_window_ms = (ws_heartbeat_secs.saturating_mul(3) as i64)
        .saturating_mul(1_000)
        .saturating_add(RECONNECT_TRADE_OVERLAP_MS);

    let mut session = Some(initial_session);
    let mut backoff_secs = RECONNECT_BACKOFF_INITIAL_SECS;
    let mut pending_reconcile_since_ms: Option<i64> = None;
    let mut reconcile_retry_delay_secs = RECONNECT_BACKOFF_INITIAL_SECS;
    let mut reconcile_retry_at: Option<tokio::time::Instant> = None;
    let mut recent_gtx_new: AHashMap<(Ustr, i64), i64> = AHashMap::new();

    loop {
        let Some(mut active_session) = session.take() else {
            if cancel.is_cancelled() {
                break;
            }
            let now_ms = (clock.get_time_ns().as_u64() / 1_000_000) as i64;
            let since_ms = *pending_reconcile_since_ms
                .get_or_insert_with(|| now_ms.saturating_sub(silent_drop_window_ms));

            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
            }

            match stream_client.open_session().await {
                Ok(new_session) => {
                    log::info!("Aster user data stream reconnected; running gap reconciliation");
                    backoff_secs = RECONNECT_BACKOFF_INITIAL_SECS;
                    balance_refresh.invalidate();
                    if reconcile_after_reconnect(
                        &http,
                        &emitter,
                        &instruments,
                        &balance_refresh,
                        &known_open_orders,
                        account_id,
                        treat_expired_as_canceled,
                        since_ms,
                        clock,
                    )
                    .await
                    {
                        pending_reconcile_since_ms = None;
                        reconcile_retry_delay_secs = RECONNECT_BACKOFF_INITIAL_SECS;
                        reconcile_retry_at = None;
                    } else {
                        log::warn!(
                            "Aster reconnect gap reconciliation incomplete; retaining window from \
                             {since_ms}ms for retry"
                        );
                        reconcile_retry_at = Some(
                            tokio::time::Instant::now()
                                + Duration::from_secs(reconcile_retry_delay_secs),
                        );
                    }
                    session = Some(new_session);
                }
                Err(e) => {
                    log::warn!(
                        "Aster user data stream reconnect failed (retrying in {backoff_secs}s): {e}"
                    );
                    backoff_secs = (backoff_secs * 2).min(RECONNECT_BACKOFF_MAX_SECS);
                }
            }
            continue;
        };

        let mut keepalive =
            tokio::time::interval(Duration::from_secs(ASTER_LISTEN_KEY_RENEWAL_SECS));
        keepalive.tick().await;

        loop {
            let retry_sleep = async {
                match reconcile_retry_at {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            };

            tokio::select! {
                () = cancel.cancelled() => {
                    active_session.close().await;
                    stream_client.release_listen_key().await;
                    return;
                }
                () = retry_sleep => {
                    if let Some(since_ms) = pending_reconcile_since_ms {
                        if reconcile_after_reconnect(
                            &http,
                            &emitter,
                            &instruments,
                            &balance_refresh,
                            &known_open_orders,
                            account_id,
                            treat_expired_as_canceled,
                            since_ms,
                            clock,
                        )
                        .await
                        {
                            pending_reconcile_since_ms = None;
                            reconcile_retry_delay_secs = RECONNECT_BACKOFF_INITIAL_SECS;
                            reconcile_retry_at = None;
                        } else {
                            reconcile_retry_delay_secs =
                                (reconcile_retry_delay_secs * 2).min(RECONNECT_BACKOFF_MAX_SECS);
                            reconcile_retry_at = Some(
                                tokio::time::Instant::now()
                                    + Duration::from_secs(reconcile_retry_delay_secs),
                            );
                        }
                    } else {
                        reconcile_retry_at = None;
                    }
                }
                _ = keepalive.tick() => {
                    if let Err(e) = stream_client.keepalive().await {
                        log::warn!("Aster listenKey keepalive failed: {e}");
                    }
                }
                maybe_msg = active_session.next_message() => {
                    match maybe_msg {
                        Some(AsterUserWsMessage::OrderUpdate(msg)) => {
                            let Some(ctx) = instruments.read().context_by_symbol(&msg.order.symbol) else {
                                log::debug!(
                                    "Ignoring Aster ORDER_TRADE_UPDATE for unloaded symbol {}",
                                    msg.order.symbol
                                );
                                continue;
                            };
                            let ts_init = clock.get_time_ns();
                            let mut status = match parse_order_update_to_status_report(
                                &msg,
                                account_id,
                                ctx.instrument_id,
                                ctx.price_precision,
                                ctx.size_precision,
                                treat_expired_as_canceled,
                                ts_init,
                            ) {
                                Ok(report) => report,
                                Err(e) => {
                                    log::error!("Failed to parse Aster ORDER_TRADE_UPDATE status: {e}");
                                    continue;
                                }
                            };

                            track_order_open_state(
                                &known_open_orders,
                                msg.order.symbol,
                                msg.order.order_id,
                                msg.order.order_status,
                            );

                            let gtx_key = (msg.order.symbol, msg.order.order_id);
                            if msg.order.time_in_force == AsterTimeInForce::Gtx
                                && msg.order.execution_type == AsterExecutionType::New
                                && msg.order.order_status == AsterOrderStatus::New
                                && msg.order.trade_id == 0
                            {
                                record_recent_gtx_new(
                                    &mut recent_gtx_new,
                                    gtx_key,
                                    order_update_tx_time_ms(&msg),
                                );
                            } else if msg.order.order_status.is_terminal()
                                || msg.order.trade_id != 0
                            {
                                // Keep the bounded correlation entry when an immediate crossed-GTX
                                // expiry matches so duplicate WS replays stay idempotently
                                // classified as Rejected; drop it for all other terminal/fill paths.
                                if let Some(&new_tx_time) = recent_gtx_new.get(&gtx_key)
                                    && is_immediate_gtx_expiry_update(&msg, new_tx_time)
                                {
                                    mark_report_post_only_rejected(&mut status);
                                } else {
                                    recent_gtx_new.remove(&gtx_key);
                                }
                            }

                            match parse_order_update_to_fill_report(
                                &msg,
                                account_id,
                                ctx.instrument_id,
                                ctx.price_precision,
                                ctx.size_precision,
                                ctx.settlement_currency,
                                ts_init,
                            ) {
                                Ok(Some(fill)) => emitter.send_order_with_fills(status, vec![fill]),
                                Ok(None) => emitter.send_order_status_report(status),
                                Err(e) => {
                                    log::error!("Failed to parse Aster ORDER_TRADE_UPDATE fill: {e}");
                                    emitter.send_order_status_report(status);
                                }
                            }
                        }
                        Some(AsterUserWsMessage::AccountUpdate(msg)) => {
                            let ts_init = clock.get_time_ns();
                            let ts_event = if msg.event_time > 0 {
                                millis_to_nanos(msg.event_time)
                            } else {
                                ts_init
                            };
                            let ws_ts_ms = if msg.transaction_time > 0 {
                                msg.transaction_time
                            } else {
                                msg.event_time
                            };
                            if balance_refresh.handle_ws_account_update(
                                &msg.account.balances,
                                ws_ts_ms,
                                ts_event,
                                &emitter,
                            ) {
                                // ACCOUNT_UPDATE omits availableBalance (`cw` is cross wallet
                                // balance, not free margin) or carried a non-fresh zero row;
                                // fetch authoritative REST balances via the coordinator.
                                balance_refresh.trigger(
                                    http.clone(),
                                    emitter.clone(),
                                    clock,
                                    cancel.clone(),
                                );
                            }
                        }
                        Some(AsterUserWsMessage::MarginCall(msg)) => {
                            log::warn!(
                                "Aster margin call: cross_wallet_balance={}, positions={}",
                                msg.cross_wallet_balance,
                                msg.positions.len(),
                            );
                        }
                        Some(AsterUserWsMessage::AccountConfigUpdate) => {}
                        Some(AsterUserWsMessage::ListenKeyExpired) => {
                            log::warn!("Aster user data listenKeyExpired; reconnecting with fresh key");
                            reconcile_retry_at = None;
                            pending_reconcile_since_ms.get_or_insert_with(|| {
                                let now_ms = (clock.get_time_ns().as_u64() / 1_000_000) as i64;
                                now_ms.saturating_sub(silent_drop_window_ms)
                            });
                            break;
                        }
                        Some(AsterUserWsMessage::Error { code, msg }) => {
                            log::error!("Aster user data stream error {code}: {msg}");
                        }
                        None => {
                            log::warn!("Aster user data stream closed; reconnecting");
                            reconcile_retry_at = None;
                            pending_reconcile_since_ms.get_or_insert_with(|| {
                                let now_ms = (clock.get_time_ns().as_u64() / 1_000_000) as i64;
                                now_ms.saturating_sub(silent_drop_window_ms)
                            });
                            break;
                        }
                    }
                }
            }
        }

        active_session.close().await;
        if cancel.is_cancelled() {
            stream_client.release_listen_key().await;
            break;
        }
    }
}

/// Runs post-reconnect gap recovery and returns `true` only when every source completed cleanly.
#[expect(clippy::too_many_arguments)]
async fn reconcile_after_reconnect(
    http: &AsterHttpClient,
    emitter: &ExecutionEventEmitter,
    instruments: &Arc<RwLock<InstrumentIndex>>,
    balance_refresh: &BalanceRefreshCoordinator,
    known_open_orders: &Mutex<AHashMap<(Ustr, i64), u8>>,
    account_id: AccountId,
    treat_expired_as_canceled: bool,
    since_ms: i64,
    clock: &'static AtomicTime,
) -> bool {
    let ts_init = clock.get_time_ns();
    let now_ms = (ts_init.as_u64() / 1_000_000) as i64;
    let mut all_clean = true;

    let symbol_contexts: Vec<(String, SymbolContext)> = {
        let guard = instruments.read();
        guard
            .symbols()
            .into_iter()
            .filter_map(|symbol| {
                let ctx = guard.context_by_symbol(&Ustr::from(&symbol))?;
                Some((symbol, ctx))
            })
            .collect()
    };
    let symbols: Vec<String> = symbol_contexts.iter().map(|(s, _)| s.clone()).collect();
    let loaded_symbols: AHashSet<Ustr> = symbols.iter().map(|s| Ustr::from(s)).collect();

    let balance_fut = balance_refresh.fetch_and_publish(http, emitter, clock, false);
    let all_orders_fut = stream::iter(symbols.iter().cloned())
        .map(|symbol| async move {
            let res = fetch_all_orders_window(http, &symbol, since_ms, now_ms).await;
            (symbol, res)
        })
        .buffer_unordered(RECONCILE_MAX_CONCURRENCY)
        .collect::<Vec<_>>();
    let open_orders_fut = http.query_open_orders(None);
    let user_trades_fut = stream::iter(symbol_contexts)
        .map(|(symbol, ctx)| async move {
            let res = fetch_user_trades_window(http, &symbol, since_ms, now_ms).await;
            (symbol, ctx, res)
        })
        .buffer_unordered(RECONCILE_MAX_CONCURRENCY)
        .collect::<Vec<_>>();

    // Non-fail-fast join so a transient error on one endpoint still lets the remaining sources
    // recover orders and fills while retaining `all_clean = false` for scheduled retry.
    let (balance_res, all_orders_results, open_orders_res, user_trades_results) = tokio::join!(
        balance_fut,
        all_orders_fut,
        open_orders_fut,
        user_trades_fut
    );

    if let Err(e) = balance_res {
        log::warn!("Aster reconnect balance refresh failed: {e}");
        all_clean = false;
    }

    let mut orders_by_key: AHashMap<(Ustr, i64), AsterOrder> = AHashMap::new();
    for (symbol, res) in all_orders_results {
        match res {
            Ok((orders, complete)) => {
                all_clean &= complete;
                for order in orders {
                    if !loaded_symbols.contains(&order.symbol) {
                        continue;
                    }
                    let order_id = order.order_id;
                    if let Err(e) = merge_aster_order(&mut orders_by_key, order) {
                        log::warn!("Failed to merge Aster reconnect order {order_id}: {e}");
                        all_clean = false;
                    }
                }
            }
            Err(e) => {
                log::warn!("Aster reconnect allOrders sweep failed for {symbol}: {e}");
                all_clean = false;
            }
        }
    }

    let open_orders_ok = match open_orders_res {
        Ok(open_orders) => {
            for order in open_orders {
                if !loaded_symbols.contains(&order.symbol) {
                    continue;
                }
                let order_id = order.order_id;
                if let Err(e) = merge_aster_order(&mut orders_by_key, order) {
                    log::warn!("Failed to merge Aster reconnect open order {order_id}: {e}");
                    all_clean = false;
                }
            }
            true
        }
        Err(e) => {
            log::warn!("Aster reconnect openOrders sweep failed: {e}");
            all_clean = false;
            false
        }
    };

    // Collect fills with raw `(trade.time, trade.id)` for deterministic chronological replay, and
    // queue targeted lookups for any fill parent absent from the merged order map.
    let mut recovered_fills: Vec<(i64, i64, (Ustr, i64), FillReport)> = Vec::new();
    let mut targeted_lookups: AHashMap<(Ustr, i64), bool> = AHashMap::new();
    for (symbol, ctx, res) in user_trades_results {
        let symbol_ustr = Ustr::from(&symbol);
        match res {
            Ok((trades, complete)) => {
                all_clean &= complete;
                for trade in &trades {
                    match trade.to_fill_report(
                        account_id,
                        ctx.instrument_id,
                        ctx.price_precision,
                        ctx.size_precision,
                        ctx.settlement_currency,
                        ts_init,
                    ) {
                        Ok(fill) => {
                            let key = (symbol_ustr, trade.order_id);
                            if !orders_by_key.contains_key(&key) {
                                targeted_lookups.insert(key, true);
                            }
                            recovered_fills.push((trade.time, trade.id, key, fill));
                        }
                        Err(e) => {
                            log::warn!("Failed to parse Aster reconnect fill {}: {e}", trade.id);
                            all_clean = false;
                        }
                    }
                }
            }
            Err(e) => {
                log::warn!("Aster reconnect userTrades sweep failed for {symbol}: {e}");
                all_clean = false;
            }
        }
    }

    // If `openOrders` succeeded, any previously-open resting order absent from `orders_by_key`
    // transitioned to a terminal state outside the `allOrders` window (e.g. an older GTC order
    // canceled during the WS drop); fetch its exact terminal status via targeted `GET /order`.
    if open_orders_ok {
        let tracked = known_open_orders.lock();
        for &key in tracked.keys() {
            if !orders_by_key.contains_key(&key) && loaded_symbols.contains(&key.0) {
                targeted_lookups.entry(key).or_insert(false);
            }
        }
    }

    let lookup_results = stream::iter(targeted_lookups)
        .map(|(key, is_fill_parent)| async move {
            let symbol = key.0.as_str();
            let res = http.query_order(symbol, Some(key.1), None).await;
            (key, is_fill_parent, res)
        })
        .buffer_unordered(RECONCILE_MAX_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;

    for (key, is_fill_parent, res) in lookup_results {
        let (symbol, order_id) = key;
        match res {
            Ok(order) => {
                if let Err(e) = merge_aster_order(&mut orders_by_key, order) {
                    log::warn!("Failed to merge Aster reconnect lookup order {order_id}: {e}");
                    all_clean = false;
                }
            }
            Err(e) if e.is_unknown_order() => {
                let misses = {
                    let mut tracked = known_open_orders.lock();
                    if let Some(count) = tracked.get_mut(&key) {
                        *count = count.saturating_add(1);
                        let current = *count;
                        if current >= MAX_UNKNOWN_ORDER_RECONCILE_MISSES {
                            tracked.remove(&key);
                        }
                        current
                    } else {
                        MAX_UNKNOWN_ORDER_RECONCILE_MISSES
                    }
                };
                if misses < MAX_UNKNOWN_ORDER_RECONCILE_MISSES {
                    log::warn!(
                        "Aster reconnect order lookup returned unknown order {order_id} on \
                         {symbol} (attempt {misses}/{MAX_UNKNOWN_ORDER_RECONCILE_MISSES}); \
                         retaining for confirmation retry: {e}"
                    );
                    all_clean = false;
                } else {
                    log::error!(
                        "Aster reconnect order lookup returned unknown order {order_id} on \
                         {symbol} {misses} times consecutively; pruning unresolved tracking \
                         entry: {e}"
                    );
                    if is_fill_parent {
                        all_clean = false;
                    }
                }
            }
            Err(e) => {
                log::warn!("Aster reconnect order lookup failed for {order_id} on {symbol}: {e}");
                all_clean = false;
            }
        }
    }

    let mut parsed_orders: AHashMap<(Ustr, i64), OrderStatusReport> = AHashMap::new();
    for (key, order) in &orders_by_key {
        let Some(ctx) = instruments.read().context_by_symbol(&order.symbol) else {
            continue;
        };
        match order.to_order_status_report(
            account_id,
            ctx.instrument_id,
            ctx.price_precision,
            ctx.size_precision,
            treat_expired_as_canceled,
            ts_init,
        ) {
            Ok(report) => {
                parsed_orders.insert(*key, report);
            }
            Err(e) => {
                log::warn!("Failed to parse Aster reconnect order {}: {e}", key.1);
                all_clean = false;
            }
        }
    }

    // Replay recovered fills in strict chronological order `(trade_time, trade_id)` paired with
    // their parent OrderStatusReport so position PnL and client_order_id attribution remain exact.
    recovered_fills.sort_by_key(|(time, trade_id, _, _)| (*time, *trade_id));
    let mut emitted_orders: AHashSet<(Ustr, i64)> = AHashSet::new();
    for (_, _, key, fill) in recovered_fills {
        if let Some(parent_report) = parsed_orders.get(&key).cloned() {
            emitted_orders.insert(key);
            emitter.send_order_with_fills(parent_report, vec![fill]);
        } else {
            // Retain window for retry rather than emitting an unattributed standalone fill.
            all_clean = false;
        }
    }

    // Emit remaining orders that had no recovered fills in deterministic chronological order.
    let mut remaining_orders: Vec<((Ustr, i64), OrderStatusReport)> = parsed_orders
        .into_iter()
        .filter(|(key, _)| !emitted_orders.contains(key))
        .collect();
    remaining_orders.sort_by_key(|(key, report)| (report.ts_last, key.1, key.0));
    for (key, report) in remaining_orders {
        emitted_orders.insert(key);
        emitter.send_order_status_report(report);
    }

    // Update tracked open orders ONLY after each order's report has been successfully parsed and
    // routed so a malformed terminal lookup stays tracked across retries.
    for key in emitted_orders {
        if let Some(order) = orders_by_key.get(&key) {
            track_order_open_state(
                known_open_orders,
                order.symbol,
                order.order_id,
                order.status,
            );
        }
    }

    let scope = instruments.read().all();
    if !scope.is_empty() {
        match http.query_position_risk(None).await {
            Ok(positions) => {
                let parsed = parse_position_snapshot(&positions, &scope, account_id, ts_init, true);
                if parsed.clean {
                    for report in parsed.reports {
                        emitter.send_position_report(report);
                    }
                } else {
                    log::warn!(
                        "Skipping Aster reconnect position publication due to unparseable \
                         in-scope rows"
                    );
                    all_clean = false;
                }
            }
            Err(e) => {
                log::warn!("Aster reconnect positionRisk sweep failed: {e}");
                all_clean = false;
            }
        }
    }

    all_clean
}

#[cfg(test)]
mod tests {
    use nautilus_model::{orders::OrderTestBuilder, types::Price};
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("O-20260101-000000-001-001-1", true)]
    #[case("abc._:/-123", true)]
    #[case("", false)]
    #[case("has space", false)]
    #[case("0123456789012345678901234567890123456", false)]
    fn test_client_order_id_validation(#[case] value: &str, #[case] expected: bool) {
        assert_eq!(is_valid_client_order_id(value), expected);
    }

    #[rstest]
    fn test_build_post_only_limit_order_uses_gtx() {
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(InstrumentId::from("BTCUSDT-PERP.ASTER"))
            .side(OrderSide::Buy)
            .price(Price::from("50000.00"))
            .quantity(Quantity::from("0.010"))
            .post_only(true)
            .build();
        let req = build_order_request(&order, "BTCUSDT".to_string()).unwrap();
        assert_eq!(req.order_type, "LIMIT");
        assert_eq!(req.time_in_force, Some("GTX"));
        assert_eq!(req.price.as_deref(), Some("50000.00"));
        assert!(!req.reduce_only);
    }

    #[rstest]
    fn test_build_order_market_and_rejects_quote_quantity() {
        let order = OrderTestBuilder::new(OrderType::Market)
            .instrument_id(InstrumentId::from("BTCUSDT-PERP.ASTER"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("0.010"))
            .build();
        let req = build_order_request(&order, "BTCUSDT".to_string()).unwrap();
        assert_eq!(req.order_type, "MARKET");
        assert_eq!(req.time_in_force, None);

        let quote_order = OrderTestBuilder::new(OrderType::Market)
            .instrument_id(InstrumentId::from("BTCUSDT-PERP.ASTER"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("100"))
            .quote_quantity(true)
            .build();
        let err = build_order_request(&quote_order, "BTCUSDT".to_string()).unwrap_err();
        assert!(err.to_string().contains("quote_quantity"), "{err}");
    }

    #[rstest]
    fn test_parse_account_balances_preserves_zero_and_clamps_cross_margin() {
        let raw: Vec<AsterBalance> = serde_json::from_str(
            r#"[
                {"asset":"USDT","balance":"1000.0","availableBalance":"1590.98"},
                {"asset":"AFEE","balance":"0.0","availableBalance":"0.0"},
                {"asset":"MISSING","balance":"5.0"}
            ]"#,
        )
        .unwrap();

        let parsed = parse_account_balances(&raw);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].currency, Currency::USDT());
        assert_eq!(parsed[0].free.as_decimal(), parsed[0].total.as_decimal());
        assert_eq!(parsed[1].currency.code.as_str(), "AFEE");
        assert!(parsed[1].total.is_zero());
    }

    #[rstest]
    fn test_build_order_rejects_unsupported_tif_for_market_and_post_only() {
        let market_fok = OrderTestBuilder::new(OrderType::Market)
            .instrument_id(InstrumentId::from("BTCUSDT-PERP.ASTER"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("0.010"))
            .time_in_force(TimeInForce::Fok)
            .build();
        assert!(build_order_request(&market_fok, "BTCUSDT".to_string()).is_err());

        let post_only_gtd = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(InstrumentId::from("BTCUSDT-PERP.ASTER"))
            .side(OrderSide::Buy)
            .price(Price::from("50000.00"))
            .quantity(Quantity::from("0.010"))
            .post_only(true)
            .time_in_force(TimeInForce::Gtd)
            .expire_time(UnixNanos::from(1_800_000_000_000_000_000_u64))
            .build();
        assert!(build_order_request(&post_only_gtd, "BTCUSDT".to_string()).is_err());
    }

    #[rstest]
    fn test_merge_aster_order_prefers_terminal_over_stale_working() {
        let base_json = r#"{
            "orderId": 42,
            "symbol": "ETHUSDT",
            "status": "NEW",
            "clientOrderId": "merge-001",
            "price": "2000.00",
            "avgPrice": "0.00",
            "origQty": "0.010",
            "executedQty": "0.000",
            "cumQuote": "0.00",
            "timeInForce": "GTC",
            "type": "LIMIT",
            "reduceOnly": false,
            "side": "BUY",
            "positionSide": "BOTH",
            "time": 1700000000000,
            "updateTime": 1700000000100
        }"#;
        let working: AsterOrder = serde_json::from_str(base_json).unwrap();
        let mut partial = working.clone();
        partial.status = AsterOrderStatus::PartiallyFilled;
        partial.executed_qty = "0.005".to_string();
        partial.update_time = Some(1_700_000_000_200);
        let mut canceled = working.clone();
        canceled.status = AsterOrderStatus::Canceled;
        canceled.executed_qty = "0.005".to_string();
        canceled.update_time = Some(1_700_000_000_300);

        let mut merged = AHashMap::new();
        merge_aster_order(&mut merged, canceled).unwrap();
        // Stale working snapshots arriving afterward (e.g. from concurrent openOrders) must NOT
        // overwrite the terminal state.
        merge_aster_order(&mut merged, working.clone()).unwrap();
        merge_aster_order(&mut merged, partial.clone()).unwrap();
        let eth_key = (Ustr::from("ETHUSDT"), 42);
        assert_eq!(merged[&eth_key].status, AsterOrderStatus::Canceled);

        // Two distinct symbols sharing the same numeric orderId stay isolated.
        let mut btc_same_id = working.clone();
        btc_same_id.symbol = Ustr::from("BTCUSDT");
        merge_aster_order(&mut merged, btc_same_id).unwrap();
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[&eth_key].status, AsterOrderStatus::Canceled);
        assert_eq!(
            merged[&(Ustr::from("BTCUSDT"), 42)].status,
            AsterOrderStatus::New
        );

        // Conversely, partial fill upgrades NEW, and malformed executedQty propagates Err instead
        // of silently ranking as zero behind an older valid row.
        let mut progressive = AHashMap::new();
        merge_aster_order(&mut progressive, working).unwrap();
        merge_aster_order(&mut progressive, partial.clone()).unwrap();
        assert_eq!(
            progressive[&eth_key].status,
            AsterOrderStatus::PartiallyFilled
        );
        assert_eq!(progressive[&eth_key].executed_qty, "0.005");

        let mut malformed = partial;
        malformed.executed_qty = "not-a-number".to_string();
        malformed.update_time = Some(1_700_000_000_400);
        assert!(merge_aster_order(&mut progressive, malformed).is_err());
    }
}
