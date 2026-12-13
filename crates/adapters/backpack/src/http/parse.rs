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

//! Parsers translating Backpack Exchange REST DTOs into NautilusTrader 0.70.0 domain types.

use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::{
        BookOrder, FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, OrderBookDelta,
        OrderBookDeltas, TradeTick,
    },
    enums::{AggressorSide, BookAction, LiquiditySide, OrderSide, PositionSide, RecordFlag},
    identifiers::{AccountId, ClientOrderId, InstrumentId, Symbol, TradeId, Venue, VenueOrderId},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money, Quantity},
};
use rust_decimal::Decimal;

use crate::{
    common::{
        parse::{
            align_bounds_inward, increment_precision, micros_to_unix_nanos, millis_to_unix_nanos,
            parse_utc_datetime_to_unix_nanos, price_from_decimal, quantity_from_decimal,
            signed_millis_to_unix_nanos,
        },
        symbol::{is_valid_usdc_perp_symbol, symbol_to_instrument_id_with_venue},
    },
    http::models::{
        BackpackCollateral, BackpackDepthSnapshot, BackpackFill, BackpackFundingRate,
        BackpackMarkPrice, BackpackMarket, BackpackOrder, BackpackOrderCreatedAt, BackpackPosition,
        BackpackTrade,
    },
};

/// Returns `true` when `market` is an active, visible USDC perpetual eligible for this adapter.
#[must_use]
pub fn is_eligible_usdc_perp(market: &BackpackMarket) -> bool {
    market.market_type == "PERP"
        && market.quote_symbol == "USDC"
        && market.order_book_state == "Open"
        && market.visible
        && is_valid_usdc_perp_symbol(&market.symbol)
        && market.symbol == format!("{}_{}_PERP", market.base_symbol, market.quote_symbol)
}

/// Parses an eligible [`BackpackMarket`] into a Nautilus 0.70.0 [`InstrumentAny::CryptoPerpetual`].
///
/// # Errors
///
/// Returns an error if the market is ineligible or its filters cannot be represented cleanly.
pub fn parse_perp_instrument(
    market: &BackpackMarket,
    venue: Venue,
    ts_init: UnixNanos,
) -> anyhow::Result<InstrumentAny> {
    anyhow::ensure!(
        is_eligible_usdc_perp(market),
        "ineligible Backpack market: {} (type={}, quote={}, state={}, visible={})",
        market.symbol,
        market.market_type,
        market.quote_symbol,
        market.order_book_state,
        market.visible,
    );

    let instrument_id = symbol_to_instrument_id_with_venue(&market.symbol, venue)?;
    let raw_symbol = Symbol::new_checked(&market.symbol)?;
    let base_currency = Currency::get_or_create_crypto(&market.base_symbol);
    let quote_currency = Currency::get_or_create_crypto(&market.quote_symbol);

    let tick = market.filters.price.tick_size;
    let step = market.filters.quantity.step_size;
    let price_precision = increment_precision(tick, "tickSize")?;
    let size_precision = increment_precision(step, "stepSize")?;

    let (min_px, max_px) = align_bounds_inward(
        market.filters.price.min_price,
        market.filters.price.max_price,
        tick,
        "price",
    )?;
    let (min_qty, max_qty) = align_bounds_inward(
        market.filters.quantity.min_quantity,
        market.filters.quantity.max_quantity,
        step,
        "quantity",
    )?;

    let price_increment = price_from_decimal(tick, price_precision)?;
    let size_increment = quantity_from_decimal(step, size_precision)?;
    let min_price = Some(price_from_decimal(min_px, price_precision)?);
    let max_price = max_px
        .map(|v| price_from_decimal(v, price_precision))
        .transpose()?;
    let min_quantity = Some(quantity_from_decimal(min_qty, size_precision)?);
    let max_quantity = max_qty
        .map(|v| quantity_from_decimal(v, size_precision))
        .transpose()?;

    let margin_init = market
        .imf_function
        .as_ref()
        .and_then(|f| f.base)
        .filter(|v| *v >= Decimal::ZERO && *v <= Decimal::ONE);
    let margin_maint = market
        .mmf_function
        .as_ref()
        .and_then(|f| f.base)
        .filter(|v| *v >= Decimal::ZERO && *v <= Decimal::ONE);

    let instrument = CryptoPerpetual::builder()
        .instrument_id(instrument_id)
        .raw_symbol(raw_symbol)
        .base_currency(base_currency)
        .quote_currency(quote_currency)
        .settlement_currency(quote_currency)
        .is_inverse(false)
        .price_precision(price_precision)
        .size_precision(size_precision)
        .price_increment(price_increment)
        .size_increment(size_increment)
        .maybe_min_quantity(min_quantity)
        .maybe_max_quantity(max_quantity)
        .maybe_min_price(min_price)
        .maybe_max_price(max_price)
        .maybe_margin_init(margin_init)
        .maybe_margin_maint(margin_maint)
        .ts_event(ts_init)
        .ts_init(ts_init)
        .build()?;

    Ok(InstrumentAny::CryptoPerpetual(instrument))
}

/// Parses a `GET /api/v1/depth` snapshot into [`OrderBookDeltas`].
///
/// The final delta always carries `F_SNAPSHOT | F_LAST` (including an empty clear-only book).
///
/// # Errors
///
/// Returns an error if timestamps overflow or any level price/quantity is invalid.
pub fn parse_depth_snapshot_deltas(
    snapshot: &BackpackDepthSnapshot,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<OrderBookDeltas> {
    let instrument_id = instrument.id();
    let price_precision = instrument.price_precision();
    let size_precision = instrument.size_precision();
    let ts_event = micros_to_unix_nanos(snapshot.timestamp)?;
    let sequence = snapshot.last_update_id;

    let mut deltas = Vec::with_capacity(1 + snapshot.bids.len() + snapshot.asks.len());
    deltas.push(OrderBookDelta::clear(
        instrument_id,
        sequence,
        ts_event,
        ts_init,
    ));

    // Bids descending (best bid first), asks ascending (best ask first).
    let mut bids: Vec<_> = snapshot
        .bids
        .iter()
        .filter(|lvl| lvl.1 > Decimal::ZERO)
        .collect();
    bids.sort_by_key(|a| std::cmp::Reverse(a.0));

    for lvl in bids {
        let price = price_from_decimal(lvl.0, price_precision)?;
        let size = quantity_from_decimal(lvl.1, size_precision)?;
        deltas.push(OrderBookDelta::new_checked(
            instrument_id,
            BookAction::Add,
            BookOrder::new(OrderSide::Buy, price, size, 0),
            RecordFlag::F_SNAPSHOT as u8,
            sequence,
            ts_event,
            ts_init,
        )?);
    }

    let mut asks: Vec<_> = snapshot
        .asks
        .iter()
        .filter(|lvl| lvl.1 > Decimal::ZERO)
        .collect();
    asks.sort_by_key(|a| a.0);

    for lvl in asks {
        let price = price_from_decimal(lvl.0, price_precision)?;
        let size = quantity_from_decimal(lvl.1, size_precision)?;
        deltas.push(OrderBookDelta::new_checked(
            instrument_id,
            BookAction::Add,
            BookOrder::new(OrderSide::Sell, price, size, 0),
            RecordFlag::F_SNAPSHOT as u8,
            sequence,
            ts_event,
            ts_init,
        )?);
    }

    if let Some(last) = deltas.last_mut() {
        last.flags |= (RecordFlag::F_SNAPSHOT as u8) | (RecordFlag::F_LAST as u8);
    }

    OrderBookDeltas::new_checked(instrument_id, deltas)
}

/// Parses a `GET /api/v1/trades` record into a [`TradeTick`].
///
/// # Errors
///
/// Returns an error if the timestamp, price, or quantity is invalid.
pub fn parse_rest_trade(
    trade: &BackpackTrade,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<TradeTick> {
    let price = price_from_decimal(trade.price, instrument.price_precision())?;
    let size = quantity_from_decimal(trade.quantity, instrument.size_precision())?;
    let aggressor_side = if trade.is_buyer_maker {
        AggressorSide::Sell
    } else {
        AggressorSide::Buy
    };
    let ts_event = millis_to_unix_nanos(trade.timestamp)?;
    let trade_id = TradeId::new_checked(trade.id.to_string())?;
    TradeTick::new_checked(
        instrument.id(),
        price,
        size,
        aggressor_side,
        trade_id,
        ts_event,
        ts_init,
    )
}

/// Parses a `GET /api/v1/markPrices` entry into mark price, index price, and funding rate updates.
///
/// # Errors
///
/// Returns an error if prices or funding timestamps are invalid.
pub fn parse_rest_mark_price(
    entry: &BackpackMarkPrice,
    instrument: &InstrumentAny,
    funding_interval_ms: Option<u64>,
    ts_init: UnixNanos,
) -> anyhow::Result<(MarkPriceUpdate, IndexPriceUpdate, FundingRateUpdate)> {
    let price_precision = instrument.price_precision();
    let mark = MarkPriceUpdate::new(
        instrument.id(),
        price_from_decimal(entry.mark_price, price_precision)?,
        ts_init,
        ts_init,
    );
    let index = IndexPriceUpdate::new(
        instrument.id(),
        price_from_decimal(entry.index_price, price_precision)?,
        ts_init,
        ts_init,
    );
    let next_funding_ns = millis_to_unix_nanos(entry.next_funding_timestamp)?;
    let interval_mins = funding_interval_ms.and_then(|ms| u16::try_from(ms / 60_000).ok());
    let funding = FundingRateUpdate::new(
        instrument.id(),
        entry.funding_rate,
        interval_mins,
        Some(next_funding_ns),
        ts_init,
        ts_init,
    );
    Ok((mark, index, funding))
}

/// Parses a `GET /api/v1/fundingRates` record into a [`FundingRateUpdate`].
///
/// # Errors
///
/// Returns an error if the interval end timestamp cannot be parsed.
pub fn parse_rest_funding_rate(
    entry: &BackpackFundingRate,
    instrument_id: InstrumentId,
    funding_interval_ms: Option<u64>,
    ts_init: UnixNanos,
) -> anyhow::Result<FundingRateUpdate> {
    let ts_event = parse_utc_datetime_to_unix_nanos(&entry.interval_end_timestamp)?;
    let interval_mins = funding_interval_ms.and_then(|ms| u16::try_from(ms / 60_000).ok());
    Ok(FundingRateUpdate::new(
        instrument_id,
        entry.funding_rate,
        interval_mins,
        None,
        ts_event,
        ts_init,
    ))
}

/// Builds Nautilus cross-margin [`AccountBalance`] and [`MarginBalance`] values from
/// `GET /api/v1/capital/collateral`.
///
/// Backpack's `netEquity` already includes `pnlUnrealized`, whereas NautilusTrader's
/// `Portfolio::equity()` adds open-position unrealized PnL on top of reported margin balances.
/// Subtracting `pnl_unrealized` avoids double-counting unrealized PnL while preserving venue
/// locked-margin semantics via `AccountBalance::from_total_and_locked`.
///
/// # Errors
///
/// Returns an error if fixed-point currency conversions fail.
pub fn parse_collateral_account_state(
    collateral: &BackpackCollateral,
) -> anyhow::Result<(Vec<AccountBalance>, Vec<MarginBalance>)> {
    let usdc = Currency::USDC();
    let realized_total = collateral.net_equity - collateral.pnl_unrealized;
    let locked = collateral.net_equity_locked.max(Decimal::ZERO);
    let balance = AccountBalance::from_total_and_locked(realized_total, locked, usdc)?;

    let mut margins = Vec::new();
    if collateral.net_exposure_futures > Decimal::ZERO || locked > Decimal::ZERO {
        let initial_dec = (collateral.net_exposure_futures * collateral.imf)
            .max(locked)
            .max(Decimal::ZERO);
        let maint_dec = (collateral.net_exposure_futures * collateral.mmf).max(Decimal::ZERO);
        let initial = Money::from_decimal(initial_dec, usdc)?;
        let maintenance = Money::from_decimal(maint_dec, usdc)?;
        margins.push(MarginBalance::new(initial, maintenance, None));
    }

    Ok((vec![balance], margins))
}

/// Parses a [`BackpackOrder`] into a Nautilus [`OrderStatusReport`].
///
/// # Errors
///
/// Returns an error if timestamps, quantities, or prices cannot be converted.
pub fn parse_order_status_report(
    order: &BackpackOrder,
    account_id: AccountId,
    instrument: &InstrumentAny,
    client_order_id: Option<ClientOrderId>,
    ts_init: UnixNanos,
) -> anyhow::Result<OrderStatusReport> {
    let ts_accepted = match &order.created_at {
        BackpackOrderCreatedAt::Millis(ms) => signed_millis_to_unix_nanos(*ms)?,
        BackpackOrderCreatedAt::IsoString(raw) => parse_utc_datetime_to_unix_nanos(raw)?,
    };
    let size_precision = instrument.size_precision();
    let price_precision = instrument.price_precision();

    let filled_dec = order.executed_quantity.unwrap_or(Decimal::ZERO);
    let qty_dec = order.quantity.unwrap_or(filled_dec);
    let quantity = quantity_from_decimal(qty_dec, size_precision)?;
    let filled_qty = quantity_from_decimal(filled_dec, size_precision)?;
    let venue_order_id = VenueOrderId::new_checked(&order.id)?;

    let mut report = OrderStatusReport::new(
        account_id,
        instrument.id(),
        client_order_id,
        venue_order_id,
        Some(order.side.to_nautilus()),
        order.order_type.to_nautilus(),
        order.time_in_force.to_nautilus(),
        order.status.to_nautilus(),
        quantity,
        filled_qty,
        ts_accepted,
        ts_init,
        ts_init,
        Some(UUID4::new()),
    );

    if let Some(price_dec) = order.price {
        report.price = Some(price_from_decimal(price_dec, price_precision)?);
    }
    if let (Some(exec_qty), Some(exec_quote)) =
        (order.executed_quantity, order.executed_quote_quantity)
        && exec_qty > Decimal::ZERO
    {
        report.avg_px = Some(exec_quote / exec_qty);
    }
    report.post_only = order.post_only.unwrap_or(false);
    report.reduce_only = order.reduce_only.unwrap_or(false);
    report.cancel_reason = order.expiry_reason.clone();

    Ok(report)
}

/// Parses a [`BackpackFill`] into a Nautilus [`FillReport`].
///
/// # Errors
///
/// Returns an error if `trade_id` is absent or fields fail domain validation.
pub fn parse_fill_report(
    fill: &BackpackFill,
    account_id: AccountId,
    instrument: &InstrumentAny,
    client_order_id: Option<ClientOrderId>,
    ts_init: UnixNanos,
) -> anyhow::Result<FillReport> {
    let raw_trade_id = fill
        .trade_id
        .ok_or_else(|| anyhow::anyhow!("Backpack fill missing authoritative tradeId"))?;
    let trade_id = TradeId::new_checked(raw_trade_id.to_string())?;
    let venue_order_id = VenueOrderId::new_checked(&fill.order_id)?;
    let last_qty = quantity_from_decimal(fill.quantity, instrument.size_precision())?;
    let last_px = price_from_decimal(fill.price, instrument.price_precision())?;
    let fee_currency = Currency::get_or_create_crypto(&fill.fee_symbol);
    let commission = Money::from_decimal(fill.fee, fee_currency)?;
    let liquidity_side = if fill.is_maker {
        LiquiditySide::Maker
    } else {
        LiquiditySide::Taker
    };
    let ts_event = parse_utc_datetime_to_unix_nanos(&fill.timestamp)?;

    Ok(FillReport::new(
        account_id,
        instrument.id(),
        venue_order_id,
        trade_id,
        fill.side.to_nautilus(),
        last_qty,
        last_px,
        commission,
        liquidity_side,
        client_order_id,
        None,
        ts_event,
        ts_init,
        Some(UUID4::new()),
    ))
}

/// Parses a [`BackpackPosition`] into a netting [`PositionStatusReport`].
///
/// `venue_position_id` is always `None` so Nautilus `LiveExecutionManager` reconciles in netting
/// mode rather than hedging mode. Direction and magnitude come strictly from signed `netQuantity`.
///
/// # Errors
///
/// Returns an error if quantity conversion fails.
pub fn parse_position_status_report(
    position: &BackpackPosition,
    account_id: AccountId,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<PositionStatusReport> {
    let (side, abs_qty) = if position.net_quantity > Decimal::ZERO {
        (PositionSide::Long, position.net_quantity)
    } else if position.net_quantity < Decimal::ZERO {
        (PositionSide::Short, position.net_quantity.abs())
    } else {
        (PositionSide::Flat, Decimal::ZERO)
    };

    let quantity = if side == PositionSide::Flat {
        Quantity::zero(instrument.size_precision())
    } else {
        quantity_from_decimal(abs_qty, instrument.size_precision())?
    };

    let avg_px_open = (side != PositionSide::Flat && position.entry_price > Decimal::ZERO)
        .then_some(position.entry_price);

    Ok(PositionStatusReport::new(
        account_id,
        instrument.id(),
        side,
        quantity,
        ts_init,
        ts_init,
        Some(UUID4::new()),
        None,
        avg_px_open,
    ))
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use nautilus_model::identifiers::Venue;
    use rstest::rstest;

    use super::*;
    use crate::common::consts::BACKPACK_VENUE;

    #[rstest]
    fn test_parse_standard_and_rwa_single_dot_perp_markets() {
        let btc_json = r#"{"baseSymbol":"BTC","filters":{"price":{"maxPrice":"1000000","minPrice":"0.1","tickSize":"0.1"},"quantity":{"maxQuantity":null,"minQuantity":"0.00001","stepSize":"0.00001"}},"fundingInterval":3600000,"imfFunction":{"base":"0.01333333","factor":"0.00002494"},"marketType":"PERP","mmfFunction":{"base":"0.00666667","factor":"0.00001496"},"orderBookState":"Open","quoteSymbol":"USDC","symbol":"BTC_USDC_PERP","visible":true}"#;
        let market: BackpackMarket = serde_json::from_str(btc_json).unwrap();
        let inst = parse_perp_instrument(&market, *BACKPACK_VENUE, UnixNanos::from(1)).unwrap();
        assert_eq!(inst.id().to_string(), "BTC_USDC_PERP.BACKPACK");
        assert_eq!(inst.price_precision(), 1);
        assert_eq!(inst.size_precision(), 5);

        let rwa_json = r#"{"baseSymbol":"NVDA.US","filters":{"price":{"maxPrice":"5000","minPrice":"0.01","tickSize":"0.01"},"quantity":{"maxQuantity":null,"minQuantity":"0.01","stepSize":"0.01"}},"fundingInterval":3600000,"imfFunction":{"base":"0.1","factor":"0.0001"},"marketType":"PERP","mmfFunction":{"base":"0.05","factor":"0.00005"},"orderBookState":"Open","quoteSymbol":"USDC","symbol":"NVDA.US_USDC_PERP","visible":true}"#;
        let rwa: BackpackMarket = serde_json::from_str(rwa_json).unwrap();
        let rwa_inst =
            parse_perp_instrument(&rwa, Venue::from("BACKPACK"), UnixNanos::from(1)).unwrap();
        assert_eq!(rwa_inst.id().to_string(), "NVDA.US_USDC_PERP.BACKPACK");
        assert_eq!(rwa_inst.base_currency().unwrap().code.as_str(), "NVDA.US");
        assert_eq!(rwa_inst.quote_currency().code.as_str(), "USDC");
    }

    #[rstest]
    fn test_collateral_excludes_unrealized_pnl_from_balance_total() {
        let json = r#"{
            "assetsValue": "1000.00",
            "borrowLiability": "0",
            "collateral": [],
            "imf": "0.05",
            "unsettledEquity": "25.50",
            "liabilitiesValue": "0",
            "marginFraction": "0.25",
            "mmf": "0.025",
            "netEquity": "1025.50",
            "netEquityAvailable": "900.50",
            "netEquityLocked": "125.00",
            "netExposureFutures": "2500.00",
            "pnlUnrealized": "25.50"
        }"#;
        let collateral: BackpackCollateral = serde_json::from_str(json).unwrap();
        let (balances, margins) = parse_collateral_account_state(&collateral).unwrap();
        assert_eq!(balances.len(), 1);
        assert_eq!(
            balances[0].total.as_decimal(),
            Decimal::from_str("1000.00").unwrap()
        );
        assert_eq!(
            balances[0].locked.as_decimal(),
            Decimal::from_str("125.00").unwrap()
        );
        assert_eq!(
            balances[0].free.as_decimal(),
            Decimal::from_str("875.00").unwrap()
        );
        assert_eq!(margins.len(), 1);
        assert_eq!(
            margins[0].initial.as_decimal(),
            Decimal::from_str("125.00").unwrap()
        );
        assert_eq!(
            margins[0].maintenance.as_decimal(),
            Decimal::from_str("62.50").unwrap()
        );
    }

    #[rstest]
    fn test_position_report_netting_has_no_venue_position_id() {
        let btc_json = r#"{"baseSymbol":"BTC","filters":{"price":{"maxPrice":"1000000","minPrice":"0.1","tickSize":"0.1"},"quantity":{"maxQuantity":null,"minQuantity":"0.00001","stepSize":"0.00001"}},"fundingInterval":3600000,"marketType":"PERP","orderBookState":"Open","quoteSymbol":"USDC","symbol":"BTC_USDC_PERP","visible":true}"#;
        let market: BackpackMarket = serde_json::from_str(btc_json).unwrap();
        let inst = parse_perp_instrument(&market, *BACKPACK_VENUE, UnixNanos::from(1)).unwrap();

        let pos_json = r#"{"symbol":"BTC_USDC_PERP","netQuantity":"-0.25","entryPrice":"85000.5","markPrice":"84900.0","pnlRealized":"0","pnlUnrealized":"25.125","imf":"0.05","mmf":"0.025","positionId":1111343026172067}"#;
        let pos: BackpackPosition = serde_json::from_str(pos_json).unwrap();
        let report = parse_position_status_report(
            &pos,
            AccountId::from("BACKPACK-001"),
            &inst,
            UnixNanos::from(10),
        )
        .unwrap();
        assert_eq!(report.venue_position_id, None);
        assert_eq!(report.position_side, PositionSide::Short);
        assert_eq!(
            report.quantity.as_decimal(),
            Decimal::from_str("0.25").unwrap()
        );
        assert_eq!(
            report.avg_px_open,
            Some(Decimal::from_str("85000.5").unwrap())
        );
    }

    #[rstest]
    fn test_empty_depth_snapshot_sets_snapshot_and_last_flags() {
        let btc_json = r#"{"baseSymbol":"BTC","filters":{"price":{"maxPrice":"1000000","minPrice":"0.1","tickSize":"0.1"},"quantity":{"maxQuantity":null,"minQuantity":"0.00001","stepSize":"0.00001"}},"fundingInterval":3600000,"marketType":"PERP","orderBookState":"Open","quoteSymbol":"USDC","symbol":"BTC_USDC_PERP","visible":true}"#;
        let market: BackpackMarket = serde_json::from_str(btc_json).unwrap();
        let inst = parse_perp_instrument(&market, *BACKPACK_VENUE, UnixNanos::from(1)).unwrap();
        let snap: BackpackDepthSnapshot = serde_json::from_str(
            r#"{"asks":[],"bids":[],"lastUpdateId":"42","timestamp":1790915412979224}"#,
        )
        .unwrap();
        let deltas = parse_depth_snapshot_deltas(&snap, &inst, UnixNanos::from(10)).unwrap();
        assert_eq!(deltas.deltas.len(), 1);
        let flags = deltas.deltas[0].flags;
        assert_ne!(flags & (RecordFlag::F_SNAPSHOT as u8), 0);
        assert_ne!(flags & (RecordFlag::F_LAST as u8), 0);
    }
}
