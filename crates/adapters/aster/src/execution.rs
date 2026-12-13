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
use nautilus_common::{
    clients::ExecutionClient,
    live::runner::{get_exec_event_sender, try_get_exec_event_sender},
    messages::execution::{
        CancelAllOrders, CancelOrder, GenerateFillReports, GenerateFillReportsBuilder,
        GenerateOrderStatusReport, GenerateOrderStatusReports, GenerateOrderStatusReportsBuilder,
        GeneratePositionStatusReports, GeneratePositionStatusReportsBuilder, ModifyOrder,
        QueryAccount, QueryOrder, SubmitOrder,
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
        enums::AsterPositionSide,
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
        messages::AsterUserWsMessage,
        parse::{parse_order_update_to_fill_report, parse_order_update_to_status_report},
    },
};

const MAX_CLIENT_ORDER_ID_LEN: usize = 36;
const DEFAULT_REPORT_LOOKBACK_MS: i64 = 24 * 60 * 60 * 1_000;
const MAX_HISTORY_PAGES_PER_SYMBOL: usize = 20;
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
        OrderType::Market => Ok(AsterOrderRequest {
            symbol,
            side,
            order_type: "MARKET",
            quantity,
            price: None,
            time_in_force: None,
            reduce_only: order.is_reduce_only(),
            client_order_id,
        }),
        OrderType::Limit => {
            let price = order
                .price()
                .ok_or_else(|| anyhow::anyhow!("LIMIT order requires a price"))?;
            let time_in_force = if order.is_post_only() {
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

/// Converts Aster REST balance rows into Nautilus [`AccountBalance`] entries.
///
/// Preserves explicit zero rows so drained assets clear cached balances, registers unknown venue
/// asset codes dynamically, skips rows missing `availableBalance` (never fabricating `free = total`),
/// and clamps cross-margin `availableBalance > walletBalance` to `total`.
#[must_use]
pub fn parse_account_balances(balances: &[AsterBalance]) -> Vec<AccountBalance> {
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
        match AccountBalance::from_total_and_free(total, free, currency) {
            Ok(account_balance) => parsed.push(account_balance),
            Err(e) => log::warn!("Skipping Aster balance for {currency}: {e}"),
        }
    }

    parsed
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

/// Coordinates non-overlapping REST balance refreshes triggered by `ACCOUNT_UPDATE` frames.
///
/// Each WS `ACCOUNT_UPDATE` bumps `seq`. If a newer WS update arrives while `GET /fapi/v3/balance`
/// is in flight, the stale REST snapshot is discarded and re-fetched so a newer zero-wallet or
/// fill balance is never overwritten by an older REST response.
#[derive(Debug, Default)]
struct BalanceRefreshCoordinator {
    seq: AtomicU64,
    in_flight: AtomicBool,
}

impl BalanceRefreshCoordinator {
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
            loop {
                if cancel.is_cancelled() {
                    coordinator.in_flight.store(false, Ordering::Release);
                    return;
                }
                let observed = coordinator.seq.load(Ordering::Acquire);
                match http.query_balances().await {
                    Ok(raw) => {
                        if coordinator.seq.load(Ordering::Acquire) != observed {
                            // Superseded by a newer WS event while in flight; re-fetch once.
                            continue;
                        }
                        let balances = parse_account_balances(&raw);
                        if !balances.is_empty() {
                            emitter.emit_account_state(
                                balances,
                                Vec::new(),
                                true,
                                clock.get_time_ns(),
                                None,
                            );
                        }
                    }
                    Err(e) => {
                        log::warn!("Aster balance refresh after ACCOUNT_UPDATE failed: {e}");
                    }
                }

                coordinator.in_flight.store(false, Ordering::Release);
                if coordinator.seq.load(Ordering::Acquire) != observed
                    && coordinator
                        .in_flight
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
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

        self.instruments.write().replace(loaded);
        Ok(())
    }

    async fn fetch_and_emit_account_state(&self) -> anyhow::Result<()> {
        let raw = self
            .http_client
            .query_balances()
            .await
            .map_err(|e| anyhow::anyhow!("Aster balance query failed: {e}"))?;
        let balances = parse_account_balances(&raw);
        self.emitter
            .emit_account_state(balances, Vec::new(), true, self.clock.get_time_ns(), None);
        Ok(())
    }

    async fn query_all_orders_bounded(
        &self,
        symbol: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> anyhow::Result<(Vec<AsterOrder>, bool)> {
        let mut collected = Vec::new();
        let mut seen_ids = AHashSet::new();
        let mut complete = true;
        let mut pages = 0_usize;
        let mut window_start = start_ms;

        while window_start <= end_ms {
            let window_end = window_start
                .saturating_add(ASTER_HISTORY_MAX_INTERVAL_MS)
                .min(end_ms);
            let mut cursor_start = window_start;

            loop {
                if pages >= MAX_HISTORY_PAGES_PER_SYMBOL {
                    complete = false;
                    return Ok((collected, complete));
                }
                pages += 1;

                let batch = self
                    .http_client
                    .query_all_orders(
                        symbol,
                        Some(cursor_start),
                        Some(window_end),
                        None,
                        Some(ASTER_HISTORY_PAGE_LIMIT),
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("Aster allOrders failed for {symbol}: {e}"))?;

                let batch_len = batch.len();
                let mut max_time = cursor_start;
                for order in batch {
                    if let Some(ts) = order.time.or(order.update_time) {
                        max_time = max_time.max(ts);
                    }
                    if seen_ids.insert(order.order_id) {
                        collected.push(order);
                    }
                }

                if batch_len < ASTER_HISTORY_PAGE_LIMIT as usize {
                    break;
                }
                if max_time <= cursor_start {
                    complete = false;
                    break;
                }
                cursor_start = max_time;
            }

            if window_end >= end_ms {
                break;
            }
            window_start = window_end.saturating_add(1);
        }

        Ok((collected, complete))
    }

    async fn query_user_trades_bounded(
        &self,
        symbol: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> anyhow::Result<(Vec<crate::http::models::AsterUserTrade>, bool)> {
        let mut collected = Vec::new();
        let mut seen_ids = AHashSet::new();
        let mut complete = true;
        let mut pages = 0_usize;
        let mut window_start = start_ms;

        while window_start <= end_ms {
            let window_end = window_start
                .saturating_add(ASTER_HISTORY_MAX_INTERVAL_MS)
                .min(end_ms);
            let mut cursor_start = window_start;

            loop {
                if pages >= MAX_HISTORY_PAGES_PER_SYMBOL {
                    complete = false;
                    return Ok((collected, complete));
                }
                pages += 1;

                let batch = self
                    .http_client
                    .query_user_trades(
                        symbol,
                        Some(cursor_start),
                        Some(window_end),
                        None,
                        Some(ASTER_HISTORY_PAGE_LIMIT),
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("Aster userTrades failed for {symbol}: {e}"))?;

                let batch_len = batch.len();
                let mut max_time = cursor_start;
                for trade in batch {
                    max_time = max_time.max(trade.time);
                    if seen_ids.insert(trade.id) {
                        collected.push(trade);
                    }
                }

                if batch_len < ASTER_HISTORY_PAGE_LIMIT as usize {
                    break;
                }
                if max_time <= cursor_start {
                    complete = false;
                    break;
                }
                cursor_start = max_time;
            }

            if window_end >= end_ms {
                break;
            }
            window_start = window_end.saturating_add(1);
        }

        Ok((collected, complete))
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

        let mut complete = true;
        let orders = if cmd.open_only {
            let symbol = cmd.instrument_id.map(|id| format_aster_symbol(&id));
            self.http_client
                .query_open_orders(symbol.as_deref())
                .await
                .map_err(|e| anyhow::anyhow!("Aster openOrders query failed: {e}"))?
        } else {
            let symbols = match cmd.instrument_id {
                Some(id) => vec![format_aster_symbol(&id)],
                None => self.instruments.read().symbols(),
            };
            let mut all = Vec::new();
            for symbol in symbols {
                let (mut batch, sym_complete) = self
                    .query_all_orders_bounded(&symbol, start_ms, end_ms)
                    .await?;
                complete &= sym_complete;
                all.append(&mut batch);
            }
            all
        };

        let mut reports = Vec::with_capacity(orders.len());
        for order in &orders {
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
            Some(id) => vec![format_aster_symbol(&id)],
            None => self.instruments.read().symbols(),
        };

        let mut reports = Vec::new();
        let mut complete = true;
        for symbol in symbols {
            let Some(ctx) = self
                .instruments
                .read()
                .context_by_symbol(&Ustr::from(&symbol))
            else {
                continue;
            };
            let (trades, sym_complete) = self
                .query_user_trades_bounded(&symbol, start_ms, end_ms)
                .await?;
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
                reports.push(report);
            }
        }

        Ok((reports, complete))
    }

    async fn build_position_status_reports_with_completeness(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<ParsedPositions> {
        let scope: Vec<InstrumentAny> = match cmd.instrument_id {
            Some(id) => self
                .instruments
                .read()
                .by_id
                .get(&id)
                .cloned()
                .into_iter()
                .collect(),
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

        Ok(parse_position_snapshot(
            &raw,
            &scope,
            self.core.account_id,
            self.clock.get_time_ns(),
            true,
        ))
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
        let account_id = self.core.account_id;
        let treat_expired_as_canceled = self.config.treat_expired_as_canceled;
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
                account_id,
                treat_expired_as_canceled,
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
        if self.core.is_disconnected() {
            return Ok(());
        }

        log::info!(
            "Disconnecting Aster execution client {}",
            self.core.client_id
        );
        self.cancellation_token.cancel();
        let handles: Vec<_> = self.tasks.lock().drain(..).collect();
        for handle in handles {
            handle.abort();
            let _ = handle.await;
        }

        if let Err(e) = self.http_client.close_listen_key().await {
            log::debug!("Aster listen key close failed during disconnect: {e}");
        }

        self.core.set_disconnected();
        log::info!(
            "Aster execution client disconnected: {}",
            self.core.client_id
        );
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
        let clock = self.clock;

        self.spawn_task(async move {
            match http.query_balances().await {
                Ok(raw) => {
                    let balances = parse_account_balances(&raw);
                    emitter.emit_account_state(
                        balances,
                        Vec::new(),
                        true,
                        clock.get_time_ns(),
                        None,
                    );
                }
                Err(e) => log::error!("Aster query_account failed: {e}"),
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
                    Ok(report) => emitter.send_order_status_report(report),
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
            return Ok(None);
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
            Err(e) if e.is_unknown_order() => return Ok(None),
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
        let start = lookback_mins
            .map(DurationNanos::try_from_mins)
            .transpose()?
            .map(|lookback| ts_init.saturating_sub(lookback));

        let order_cmd = GenerateOrderStatusReportsBuilder::default()
            .ts_init(ts_init)
            .open_only(false)
            .start(start)
            .build()?;
        let fill_cmd = GenerateFillReportsBuilder::default()
            .ts_init(ts_init)
            .start(start)
            .build()?;
        let position_cmd = GeneratePositionStatusReportsBuilder::default()
            .ts_init(ts_init)
            .start(start)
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

        // A GTC order placed before `start` can fill inside `[start, now]`. Fetch missing parent
        // orders referenced by `fill_reports` so the execution manager never drops them as orphans.
        let mut present_order_ids: AHashSet<VenueOrderId> =
            order_reports.iter().map(|r| r.venue_order_id).collect();
        let mut missing_parents: Vec<(InstrumentId, VenueOrderId)> = Vec::new();
        for fill in &fill_reports {
            if present_order_ids.insert(fill.venue_order_id) {
                missing_parents.push((fill.instrument_id, fill.venue_order_id));
            }
        }

        for (instrument_id, venue_order_id) in missing_parents {
            let Some((symbol, ctx)) = self.instruments.read().context_by_id(&instrument_id) else {
                continue;
            };
            let Some(order_id) = venue_order_id.as_str().parse::<i64>().ok() else {
                continue;
            };
            match self
                .http_client
                .query_order(&symbol, Some(order_id), None)
                .await
            {
                Ok(order) => match order.to_order_status_report(
                    self.core.account_id,
                    ctx.instrument_id,
                    ctx.price_precision,
                    ctx.size_precision,
                    self.config.treat_expired_as_canceled,
                    ts_init,
                ) {
                    Ok(report) => order_reports.push(report),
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

        if let Some(window_start) = start {
            mass_status.set_report_window(Some(window_start), reports_complete);
        }

        Ok(Some(mass_status))
    }
}

#[expect(clippy::too_many_arguments)]
async fn run_user_stream_loop(
    mut stream_client: AsterUserStreamClient,
    initial_session: crate::websocket::user_stream::AsterUserStreamSession,
    http: AsterHttpClient,
    emitter: ExecutionEventEmitter,
    instruments: Arc<RwLock<InstrumentIndex>>,
    balance_refresh: Arc<BalanceRefreshCoordinator>,
    account_id: AccountId,
    treat_expired_as_canceled: bool,
    clock: &'static AtomicTime,
    cancel: CancellationToken,
) {
    let mut session = Some(initial_session);
    let mut backoff_secs = RECONNECT_BACKOFF_INITIAL_SECS;

    loop {
        let Some(mut active_session) = session.take() else {
            if cancel.is_cancelled() {
                break;
            }
            let drop_ms = (clock.get_time_ns().as_u64() / 1_000_000) as i64;

            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
            }

            match stream_client.open_session().await {
                Ok(new_session) => {
                    log::info!("Aster user data stream reconnected; running gap reconciliation");
                    backoff_secs = RECONNECT_BACKOFF_INITIAL_SECS;
                    reconcile_after_reconnect(
                        &http,
                        &emitter,
                        &instruments,
                        account_id,
                        treat_expired_as_canceled,
                        drop_ms.saturating_sub(RECONNECT_TRADE_OVERLAP_MS),
                        clock,
                    )
                    .await;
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
            tokio::select! {
                () = cancel.cancelled() => {
                    active_session.close().await;
                    stream_client.release_listen_key().await;
                    return;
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
                            let status = match parse_order_update_to_status_report(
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
                            let mut zero_balances = Vec::new();
                            let mut needs_rest_refresh = false;

                            for b in &msg.account.balances {
                                match b.parsed_wallet_balance() {
                                    Ok(wb) if wb.is_zero() => {
                                        let currency = resolve_currency(b.asset.as_str());
                                        if let Ok(bal) = AccountBalance::from_total_and_free(
                                            Decimal::ZERO,
                                            Decimal::ZERO,
                                            currency,
                                        ) {
                                            zero_balances.push(bal);
                                        }
                                    }
                                    Ok(_) | Err(_) => {
                                        // ACCOUNT_UPDATE omits availableBalance (`cw` is cross
                                        // wallet balance, not free margin); fetch authoritative
                                        // REST balances via atomic-generation coordinator.
                                        needs_rest_refresh = true;
                                    }
                                }
                            }

                            if !zero_balances.is_empty() {
                                balance_refresh.seq.fetch_add(1, Ordering::AcqRel);
                                emitter.emit_account_state(
                                    zero_balances,
                                    Vec::new(),
                                    true,
                                    ts_event,
                                    None,
                                );
                            }
                            if needs_rest_refresh {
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
                            break;
                        }
                        Some(AsterUserWsMessage::Error { code, msg }) => {
                            log::error!("Aster user data stream error {code}: {msg}");
                        }
                        None => {
                            log::warn!("Aster user data stream closed; reconnecting");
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

async fn reconcile_after_reconnect(
    http: &AsterHttpClient,
    emitter: &ExecutionEventEmitter,
    instruments: &Arc<RwLock<InstrumentIndex>>,
    account_id: AccountId,
    treat_expired_as_canceled: bool,
    since_ms: i64,
    clock: &'static AtomicTime,
) {
    let ts_init = clock.get_time_ns();

    if let Ok(raw_balances) = http.query_balances().await {
        let balances = parse_account_balances(&raw_balances);
        emitter.emit_account_state(balances, Vec::new(), true, ts_init, None);
    }

    if let Ok(open_orders) = http.query_open_orders(None).await {
        for order in &open_orders {
            if let Some(ctx) = instruments.read().context_by_symbol(&order.symbol)
                && let Ok(report) = order.to_order_status_report(
                    account_id,
                    ctx.instrument_id,
                    ctx.price_precision,
                    ctx.size_precision,
                    treat_expired_as_canceled,
                    ts_init,
                )
            {
                emitter.send_order_status_report(report);
            }
        }
    }

    let scope = instruments.read().all();
    if !scope.is_empty()
        && let Ok(positions) = http.query_position_risk(None).await
    {
        let parsed = parse_position_snapshot(&positions, &scope, account_id, ts_init, true);
        for report in parsed.reports {
            emitter.send_position_report(report);
        }
    }

    let symbols = instruments.read().symbols();
    for symbol in symbols {
        let Some(ctx) = instruments.read().context_by_symbol(&Ustr::from(&symbol)) else {
            continue;
        };
        if let Ok(trades) = http
            .query_user_trades(
                &symbol,
                Some(since_ms),
                None,
                None,
                Some(ASTER_HISTORY_PAGE_LIMIT),
            )
            .await
        {
            for trade in &trades {
                if let Ok(fill) = trade.to_fill_report(
                    account_id,
                    ctx.instrument_id,
                    ctx.price_precision,
                    ctx.size_precision,
                    ctx.settlement_currency,
                    ts_init,
                ) {
                    emitter.send_fill_report(fill);
                }
            }
        }
    }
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
}
