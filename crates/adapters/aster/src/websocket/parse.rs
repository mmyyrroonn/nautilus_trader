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

//! Pure parsers converting Aster WebSocket and REST payloads into Nautilus domain types.

use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{
        Bar, BarSpecification, BarType, BookOrder, FundingRateUpdate, IndexPriceUpdate,
        MarkPriceUpdate, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{
        AggregationSource, AggressorSide, BarAggregation, BookAction, LiquiditySide, OrderSide,
        OrderType, PriceType, RecordFlag, TrailingOffsetType,
    },
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport},
    types::{Currency, Money, Price},
};
use rust_decimal::Decimal;

use crate::{
    common::{
        consts::ASTER_POST_ONLY_REJECT_REASON,
        currency::resolve_currency,
        enums::{
            AsterExecutionType, AsterKlineInterval, AsterOrderStatus, AsterOrderType,
            AsterTimeInForce, parse_aster_trigger_type,
        },
        parse::{millis_to_nanos, parse_decimal, parse_price, parse_quantity},
    },
    http::models::{AsterAggTrade, AsterFundingRateRecord, AsterKline, AsterOrderBookSnapshot},
    websocket::messages::{
        AsterAggTradeMsg, AsterBookTickerMsg, AsterDepthUpdateMsg, AsterKlineMsg,
        AsterMarkPriceMsg, AsterOrderUpdateMsg,
    },
};

/// Parses a `bookTicker` WebSocket message into a [`QuoteTick`].
///
/// # Errors
///
/// Returns an error if prices or quantities fail decimal parsing.
pub fn parse_book_ticker(
    msg: &AsterBookTickerMsg,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<QuoteTick> {
    let pp = instrument.price_precision();
    let sp = instrument.size_precision();

    let bid_price = parse_price(&msg.best_bid_price, pp, "best_bid_price")?;
    let bid_size = parse_quantity(&msg.best_bid_qty, sp, "best_bid_qty")?;
    let ask_price = parse_price(&msg.best_ask_price, pp, "best_ask_price")?;
    let ask_size = parse_quantity(&msg.best_ask_qty, sp, "best_ask_qty")?;
    let ts_event = if msg.transaction_time > 0 {
        millis_to_nanos(msg.transaction_time)
    } else if msg.event_time > 0 {
        millis_to_nanos(msg.event_time)
    } else {
        ts_init
    };

    Ok(QuoteTick::new(
        instrument.id(),
        bid_price,
        ask_price,
        bid_size,
        ask_size,
        ts_event,
        ts_init,
    ))
}

/// Parses an `aggTrade` WebSocket message into a [`TradeTick`].
///
/// # Errors
///
/// Returns an error if price or quantity fails parsing.
pub fn parse_ws_agg_trade(
    msg: &AsterAggTradeMsg,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<TradeTick> {
    let price = parse_price(&msg.price, instrument.price_precision(), "price")?;
    let size = parse_quantity(&msg.quantity, instrument.size_precision(), "quantity")?;
    let aggressor_side = if msg.is_buyer_maker {
        AggressorSide::Sell
    } else {
        AggressorSide::Buy
    };
    let ts_event = if msg.trade_time > 0 {
        millis_to_nanos(msg.trade_time)
    } else {
        ts_init
    };

    Ok(TradeTick::new(
        instrument.id(),
        price,
        size,
        aggressor_side,
        TradeId::new(msg.agg_trade_id.to_string()),
        ts_event,
        ts_init,
    ))
}

/// Parses a REST `GET /fapi/v1/aggTrades` record into a [`TradeTick`].
///
/// # Errors
///
/// Returns an error if price or quantity fails parsing.
pub fn parse_rest_agg_trade(
    trade: &AsterAggTrade,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<TradeTick> {
    let price = parse_price(&trade.price, instrument.price_precision(), "price")?;
    let size = parse_quantity(&trade.qty, instrument.size_precision(), "qty")?;
    let aggressor_side = if trade.is_buyer_maker {
        AggressorSide::Sell
    } else {
        AggressorSide::Buy
    };
    let ts_event = if trade.time > 0 {
        millis_to_nanos(trade.time)
    } else {
        ts_init
    };

    Ok(TradeTick::new(
        instrument.id(),
        price,
        size,
        aggressor_side,
        TradeId::new(trade.id.to_string()),
        ts_event,
        ts_init,
    ))
}

/// Parses a REST `GET /fapi/v1/depth` snapshot into [`OrderBookDeltas`].
///
/// # Errors
///
/// Returns an error if any price or quantity level cannot be parsed.
pub fn parse_depth_snapshot(
    snapshot: &AsterOrderBookSnapshot,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<OrderBookDeltas> {
    let instrument_id = instrument.id();
    let pp = instrument.price_precision();
    let sp = instrument.size_precision();
    let sequence = snapshot.last_update_id;
    let ts_event = snapshot
        .transaction_time
        .or(snapshot.event_time)
        .filter(|&ms| ms > 0)
        .map_or(ts_init, millis_to_nanos);

    let mut deltas = Vec::with_capacity(snapshot.bids.len() + snapshot.asks.len() + 1);
    deltas.push(OrderBookDelta::clear(
        instrument_id,
        sequence,
        ts_event,
        ts_init,
    ));

    let flags = RecordFlag::F_SNAPSHOT as u8;
    for level in &snapshot.bids {
        let price = parse_price(&level[0], pp, "bid_price")?;
        let size = parse_quantity(&level[1], sp, "bid_qty")?;
        if size.is_zero() {
            continue;
        }
        deltas.push(OrderBookDelta::new(
            instrument_id,
            BookAction::Add,
            BookOrder::new(OrderSide::Buy, price, size, 0),
            flags,
            sequence,
            ts_event,
            ts_init,
        ));
    }

    for level in &snapshot.asks {
        let price = parse_price(&level[0], pp, "ask_price")?;
        let size = parse_quantity(&level[1], sp, "ask_qty")?;
        if size.is_zero() {
            continue;
        }
        deltas.push(OrderBookDelta::new(
            instrument_id,
            BookAction::Add,
            BookOrder::new(OrderSide::Sell, price, size, 0),
            flags,
            sequence,
            ts_event,
            ts_init,
        ));
    }

    if let Some(last) = deltas.last_mut() {
        last.flags |= RecordFlag::F_LAST as u8;
    }

    OrderBookDeltas::new_checked(instrument_id, deltas)
}

/// Parses a WebSocket `depthUpdate` diff message into [`OrderBookDeltas`].
///
/// Returns `Ok(None)` when the update contains no bid or ask levels.
///
/// # Errors
///
/// Returns an error if any price or quantity level cannot be parsed.
pub fn parse_depth_diff(
    msg: &AsterDepthUpdateMsg,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<Option<OrderBookDeltas>> {
    if msg.bids.is_empty() && msg.asks.is_empty() {
        return Ok(None);
    }

    let instrument_id = instrument.id();
    let pp = instrument.price_precision();
    let sp = instrument.size_precision();
    let ts_event = if msg.transaction_time > 0 {
        millis_to_nanos(msg.transaction_time)
    } else if msg.event_time > 0 {
        millis_to_nanos(msg.event_time)
    } else {
        ts_init
    };

    let mut deltas = Vec::with_capacity(msg.bids.len() + msg.asks.len());

    for level in &msg.bids {
        let price = parse_price(&level[0], pp, "bid_price")?;
        let size = parse_quantity(&level[1], sp, "bid_qty")?;
        let action = if size.is_zero() {
            BookAction::Delete
        } else {
            BookAction::Update
        };
        deltas.push(OrderBookDelta::new(
            instrument_id,
            action,
            BookOrder::new(OrderSide::Buy, price, size, 0),
            0,
            msg.final_update_id,
            ts_event,
            ts_init,
        ));
    }

    for level in &msg.asks {
        let price = parse_price(&level[0], pp, "ask_price")?;
        let size = parse_quantity(&level[1], sp, "ask_qty")?;
        let action = if size.is_zero() {
            BookAction::Delete
        } else {
            BookAction::Update
        };
        deltas.push(OrderBookDelta::new(
            instrument_id,
            action,
            BookOrder::new(OrderSide::Sell, price, size, 0),
            0,
            msg.final_update_id,
            ts_event,
            ts_init,
        ));
    }

    if let Some(last) = deltas.last_mut() {
        last.flags |= RecordFlag::F_LAST as u8;
    }

    OrderBookDeltas::new_checked(instrument_id, deltas).map(Some)
}

/// Parses a `markPriceUpdate` WebSocket message into mark price, index price, and funding rate updates.
///
/// # Errors
///
/// Returns an error if mark price, index price, or funding rate fails decimal parsing.
pub fn parse_mark_price(
    msg: &AsterMarkPriceMsg,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<(MarkPriceUpdate, IndexPriceUpdate, FundingRateUpdate)> {
    let instrument_id = instrument.id();
    // Mark and index prices are reference quotes published at higher decimal precision than the
    // order-book tick size (e.g. 8 decimals on BTCUSDT); preserve exact supplied precision.
    let mark_price = Price::from_decimal(parse_decimal(&msg.mark_price, "mark_price")?)
        .map_err(|e| anyhow::anyhow!("invalid Aster mark_price '{}': {e}", msg.mark_price))?;
    let index_price = Price::from_decimal(parse_decimal(&msg.index_price, "index_price")?)
        .map_err(|e| anyhow::anyhow!("invalid Aster index_price '{}': {e}", msg.index_price))?;
    let rate = parse_decimal(&msg.funding_rate, "funding_rate")?;
    let ts_event = if msg.event_time > 0 {
        millis_to_nanos(msg.event_time)
    } else {
        ts_init
    };
    let next_funding_ns =
        (msg.next_funding_time > 0).then(|| millis_to_nanos(msg.next_funding_time));

    Ok((
        MarkPriceUpdate::new(instrument_id, mark_price, ts_event, ts_init),
        IndexPriceUpdate::new(instrument_id, index_price, ts_event, ts_init),
        FundingRateUpdate::new(
            instrument_id,
            rate,
            None,
            next_funding_ns,
            ts_event,
            ts_init,
        ),
    ))
}

/// Parses a REST `GET /fapi/v1/fundingRate` record into a [`FundingRateUpdate`].
///
/// # Errors
///
/// Returns an error if the funding rate cannot be parsed.
pub fn parse_rest_funding_rate(
    record: &AsterFundingRateRecord,
    instrument_id: InstrumentId,
    ts_init: UnixNanos,
) -> anyhow::Result<FundingRateUpdate> {
    let rate = parse_decimal(&record.funding_rate, "fundingRate")?;
    let ts_event = if record.funding_time > 0 {
        millis_to_nanos(record.funding_time)
    } else {
        ts_init
    };
    Ok(FundingRateUpdate::new(
        instrument_id,
        rate,
        None,
        None,
        ts_event,
        ts_init,
    ))
}

/// Parses a closed WebSocket `kline` message into a [`Bar`], returning `Ok(None)` while still open.
///
/// # Errors
///
/// Returns an error if the interval or OHLCV fields cannot be parsed.
pub fn parse_ws_kline(
    msg: &AsterKlineMsg,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<Option<Bar>> {
    if !msg.kline.is_closed {
        return Ok(None);
    }

    let spec = interval_to_bar_spec(&msg.kline.interval)?;
    let bar_type = BarType::new(instrument.id(), spec, AggregationSource::External);
    let pp = instrument.price_precision();
    let sp = instrument.size_precision();

    let bar = Bar::new(
        bar_type,
        parse_price(&msg.kline.open, pp, "open")?,
        parse_price(&msg.kline.high, pp, "high")?,
        parse_price(&msg.kline.low, pp, "low")?,
        parse_price(&msg.kline.close, pp, "close")?,
        parse_quantity(&msg.kline.volume, sp, "volume")?,
        millis_to_nanos(msg.kline.close_time),
        ts_init,
    );
    Ok(Some(bar))
}

/// Parses a REST `GET /fapi/v1/klines` entry into a [`Bar`].
///
/// # Errors
///
/// Returns an error if any OHLCV value cannot be parsed.
pub fn parse_rest_kline(
    kline: &AsterKline,
    bar_type: BarType,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<Bar> {
    let pp = instrument.price_precision();
    let sp = instrument.size_precision();

    Ok(Bar::new(
        bar_type,
        parse_price(&kline.open, pp, "open")?,
        parse_price(&kline.high, pp, "high")?,
        parse_price(&kline.low, pp, "low")?,
        parse_price(&kline.close, pp, "close")?,
        parse_quantity(&kline.volume, sp, "volume")?,
        millis_to_nanos(kline.close_time),
        ts_init,
    ))
}

fn interval_to_bar_spec(interval: &str) -> anyhow::Result<BarSpecification> {
    let parsed: AsterKlineInterval = interval
        .parse()
        .map_err(|_| anyhow::anyhow!("Unsupported Aster kline interval '{interval}'"))?;
    let (step, agg) = match parsed {
        AsterKlineInterval::Minute1 => (1, BarAggregation::Minute),
        AsterKlineInterval::Minute3 => (3, BarAggregation::Minute),
        AsterKlineInterval::Minute5 => (5, BarAggregation::Minute),
        AsterKlineInterval::Minute15 => (15, BarAggregation::Minute),
        AsterKlineInterval::Minute30 => (30, BarAggregation::Minute),
        AsterKlineInterval::Hour1 => (1, BarAggregation::Hour),
        AsterKlineInterval::Hour2 => (2, BarAggregation::Hour),
        AsterKlineInterval::Hour4 => (4, BarAggregation::Hour),
        AsterKlineInterval::Hour6 => (6, BarAggregation::Hour),
        AsterKlineInterval::Hour8 => (8, BarAggregation::Hour),
        AsterKlineInterval::Hour12 => (12, BarAggregation::Hour),
        AsterKlineInterval::Day1 => (1, BarAggregation::Day),
        AsterKlineInterval::Day3 => (3, BarAggregation::Day),
        AsterKlineInterval::Week1 => (1, BarAggregation::Week),
        AsterKlineInterval::Month1 => (1, BarAggregation::Month),
    };
    Ok(BarSpecification::new(step, agg, PriceType::Last))
}

/// Returns the non-zero matching-engine transaction timestamp (`T`) for an `ORDER_TRADE_UPDATE`.
#[must_use]
pub const fn order_update_tx_time_ms(msg: &AsterOrderUpdateMsg) -> i64 {
    if msg.order.trade_time > 0 {
        msg.order.trade_time
    } else {
        msg.transaction_time
    }
}

/// Returns whether `msg` is Aster's immediate crossed-`GTX` rejection frame (`x=EXPIRED`,
/// `X=EXPIRED`, explicit zero `l` and `z`) matching the prior `NEW` frame's transaction timestamp.
#[must_use]
pub fn is_immediate_gtx_expiry_update(msg: &AsterOrderUpdateMsg, new_tx_time_ms: i64) -> bool {
    let o = &msg.order;
    if o.time_in_force != AsterTimeInForce::Gtx
        || o.execution_type != AsterExecutionType::Expired
        || o.order_status != AsterOrderStatus::Expired
    {
        return false;
    }

    let tx_time = order_update_tx_time_ms(msg);
    if new_tx_time_ms <= 0 || tx_time != new_tx_time_ms {
        return false;
    }

    let last_zero = !o.last_filled_qty.is_empty()
        && parse_decimal(&o.last_filled_qty, "last_filled_qty").is_ok_and(|d| d.is_zero());
    let cum_zero = !o.cumulative_filled_qty.is_empty()
        && parse_decimal(&o.cumulative_filled_qty, "cumulative_filled_qty")
            .is_ok_and(|d| d.is_zero());
    last_zero && cum_zero
}

/// Marks an [`OrderStatusReport`] as a post-only rejection (`OrderStatus::Rejected` with
/// [`ASTER_POST_ONLY_REJECT_REASON`]) so Nautilus emits `OrderRejected(due_post_only=true)`.
pub fn mark_report_post_only_rejected(report: &mut OrderStatusReport) {
    report.order_status = nautilus_model::enums::OrderStatus::Rejected;
    report.cancel_reason = Some(ASTER_POST_ONLY_REJECT_REASON.to_string());
}

/// Parses an `ORDER_TRADE_UPDATE` message into an [`OrderStatusReport`].
///
/// # Errors
///
/// Returns an error if quantities, prices, or client order ID fail parsing.
pub fn parse_order_update_to_status_report(
    msg: &AsterOrderUpdateMsg,
    account_id: AccountId,
    instrument_id: InstrumentId,
    price_precision: u8,
    size_precision: u8,
    treat_expired_as_canceled: bool,
    ts_init: UnixNanos,
) -> anyhow::Result<OrderStatusReport> {
    let o = &msg.order;
    let ts_event = if msg.event_time > 0 {
        millis_to_nanos(msg.event_time)
    } else if msg.transaction_time > 0 {
        millis_to_nanos(msg.transaction_time)
    } else {
        ts_init
    };

    let client_order_id = if o.client_order_id.is_empty() {
        None
    } else {
        Some(ClientOrderId::new_checked(&o.client_order_id)?)
    };

    let quantity = parse_quantity(&o.original_qty, size_precision, "original_qty")?;
    let filled_qty = parse_quantity(
        if o.cumulative_filled_qty.is_empty() {
            "0"
        } else {
            &o.cumulative_filled_qty
        },
        size_precision,
        "cumulative_filled_qty",
    )?;
    let price = parse_price(&o.original_price, price_precision, "original_price")?;

    let mut report = OrderStatusReport::new(
        account_id,
        instrument_id,
        client_order_id,
        VenueOrderId::new(o.order_id.to_string()),
        Some(OrderSide::from(o.side)),
        OrderType::from(o.order_type),
        o.time_in_force.to_nautilus(),
        o.order_status.to_nautilus(treat_expired_as_canceled),
        quantity,
        filled_qty,
        ts_event,
        ts_event,
        ts_init,
        None,
    );

    report.price = Some(price);
    report.post_only = o.time_in_force.is_post_only();
    report.reduce_only = o.is_reduce_only;

    if o.order_type == AsterOrderType::TrailingStopMarket {
        if let Some(raw) = o.activate_price.as_deref().filter(|s| !s.is_empty())
            && let Ok(activation) = parse_price(raw, price_precision, "activate_price")
            && !activation.is_zero()
        {
            report.activation_price = Some(activation);
        }
        if let Some(raw) = o.callback_rate.as_deref()
            && let Ok(pct) = parse_decimal(raw, "callback_rate")
            && pct > Decimal::ZERO
        {
            report.trailing_offset = Some(pct * Decimal::from(100));
            report.trailing_offset_type = Some(TrailingOffsetType::BasisPoints);
        }
    } else if !o.stop_price.is_empty()
        && let Ok(trigger) = parse_price(&o.stop_price, price_precision, "stop_price")
        && !trigger.is_zero()
    {
        report.trigger_price = Some(trigger);
    }

    if o.order_type.is_conditional()
        || report.trigger_price.is_some()
        || report.activation_price.is_some()
    {
        report.trigger_type = Some(parse_aster_trigger_type(o.working_type.as_deref()));
    }

    if filled_qty.as_decimal() > Decimal::ZERO
        && !o.average_price.is_empty()
        && let Ok(avg) = parse_decimal(&o.average_price, "average_price")
        && avg > Decimal::ZERO
    {
        report.avg_px = Some(avg);
    }

    Ok(report)
}

/// Parses an `ORDER_TRADE_UPDATE` message carrying a non-zero fill into a [`FillReport`].
///
/// Returns `Ok(None)` when `last_filled_qty` is zero or empty.
///
/// # Errors
///
/// Returns an error if fill quantity, price, or commission cannot be parsed.
pub fn parse_order_update_to_fill_report(
    msg: &AsterOrderUpdateMsg,
    account_id: AccountId,
    instrument_id: InstrumentId,
    price_precision: u8,
    size_precision: u8,
    settlement_currency: Currency,
    ts_init: UnixNanos,
) -> anyhow::Result<Option<FillReport>> {
    let o = &msg.order;
    if o.last_filled_qty.is_empty() {
        return Ok(None);
    }
    let last_qty_dec = parse_decimal(&o.last_filled_qty, "last_filled_qty")?;
    if last_qty_dec.is_zero() {
        return Ok(None);
    }

    let last_qty = parse_quantity(&o.last_filled_qty, size_precision, "last_filled_qty")?;
    let last_px = parse_price(&o.last_filled_price, price_precision, "last_filled_price")?;
    let commission_currency = match o.commission_asset {
        Some(asset) => resolve_currency(asset.as_str()),
        None => settlement_currency,
    };
    let commission_amount = match o.commission.as_deref() {
        Some(raw) if !raw.trim().is_empty() => parse_decimal(raw, "commission")?,
        _ => Decimal::ZERO,
    };
    let commission = Money::from_decimal(commission_amount, commission_currency)?;
    let client_order_id = if o.client_order_id.is_empty() {
        None
    } else {
        Some(ClientOrderId::new_checked(&o.client_order_id)?)
    };
    let ts_event = if o.trade_time > 0 {
        millis_to_nanos(o.trade_time)
    } else if msg.event_time > 0 {
        millis_to_nanos(msg.event_time)
    } else {
        ts_init
    };

    Ok(Some(FillReport::new(
        account_id,
        instrument_id,
        VenueOrderId::new(o.order_id.to_string()),
        TradeId::new(o.trade_id.to_string()),
        OrderSide::from(o.side),
        last_qty,
        last_px,
        commission,
        if o.is_maker {
            LiquiditySide::Maker
        } else {
            LiquiditySide::Taker
        },
        client_order_id,
        None,
        ts_event,
        ts_init,
        None,
    )))
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        identifiers::{Symbol, Venue},
        instruments::CryptoPerpetual,
        types::Quantity,
    };
    use rstest::rstest;
    use ustr::Ustr;

    use super::*;

    fn test_btc_instrument() -> InstrumentAny {
        let id = InstrumentId::from("BTCUSDT-PERP.ASTER");
        let perp = CryptoPerpetual::builder()
            .instrument_id(id)
            .raw_symbol(Symbol::from("BTCUSDT"))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDT())
            .settlement_currency(Currency::USDT())
            .is_inverse(false)
            .price_precision(2)
            .size_precision(3)
            .price_increment(Price::from("0.01"))
            .size_increment(Quantity::from("0.001"))
            .lot_size(Quantity::from("0.001"))
            .ts_event(UnixNanos::default())
            .ts_init(UnixNanos::default())
            .build()
            .unwrap();
        InstrumentAny::CryptoPerpetual(perp)
    }

    #[rstest]
    fn test_mark_and_index_price_preserve_full_decimal_precision() {
        let _venue = Venue::from("ASTER");
        let inst = test_btc_instrument();
        let msg = AsterMarkPriceMsg {
            event_time: 1_736_000_000_000,
            symbol: Ustr::from("BTCUSDT"),
            mark_price: "11794.15000000".to_string(),
            index_price: "11784.62659091".to_string(),
            estimated_settle_price: None,
            funding_rate: "0.00038167".to_string(),
            next_funding_time: 1_736_006_400_000,
        };

        let (mark, index, _funding) = parse_mark_price(&msg, &inst, UnixNanos::default()).unwrap();
        assert_eq!(mark.value.to_string(), "11794.15000000");
        assert_eq!(index.value.to_string(), "11784.62659091");
    }

    #[rstest]
    fn test_ws_trailing_stop_maps_activation_price_and_ignores_stop_price() {
        use nautilus_model::enums::TriggerType;

        let raw = r#"{
            "e": "ORDER_TRADE_UPDATE",
            "E": 1736000000000,
            "T": 1736000000000,
            "o": {
                "s": "BTCUSDT",
                "c": "tsm-001",
                "S": "BUY",
                "o": "TRAILING_STOP_MARKET",
                "f": "GTC",
                "q": "0.400",
                "p": "0",
                "ap": "0",
                "sp": "9300",
                "x": "NEW",
                "X": "NEW",
                "i": 1917641,
                "l": "0",
                "z": "0",
                "L": "0",
                "T": 1736000000000,
                "t": 0,
                "m": false,
                "R": false,
                "ps": "BOTH",
                "wt": "CONTRACT_PRICE",
                "AP": "9020",
                "cr": "0.3"
            }
        }"#;
        let msg: AsterOrderUpdateMsg = serde_json::from_str(raw).unwrap();
        let report = parse_order_update_to_status_report(
            &msg,
            AccountId::from("ASTER-001"),
            InstrumentId::from("BTCUSDT-PERP.ASTER"),
            2,
            3,
            true,
            UnixNanos::default(),
        )
        .unwrap();

        assert_eq!(report.order_type, OrderType::TrailingStopMarket);
        assert_eq!(report.trigger_price, None);
        assert_eq!(report.activation_price, Some(Price::from("9020.00")));
        assert_eq!(report.trigger_type, Some(TriggerType::LastPrice));
        assert_eq!(
            report.trailing_offset_type,
            Some(TrailingOffsetType::BasisPoints)
        );
        assert_eq!(report.trailing_offset, Some(Decimal::from(30)));
    }

    #[rstest]
    fn test_immediate_gtx_expiry_detection_and_negative_cases() {
        // Sanitized mainnet WS ORDER_TRADE_UPDATE pair for a crossed LIMIT GTX BUY order.
        let new_raw = r#"{
            "e": "ORDER_TRADE_UPDATE",
            "T": 1797159344550,
            "E": 1797159344568,
            "o": {
                "s": "DOGEUSDT",
                "c": "qa-crossed-gtx-001",
                "S": "BUY",
                "o": "LIMIT",
                "f": "GTX",
                "q": "130",
                "p": "0.092000",
                "ap": "0",
                "sp": "0",
                "x": "NEW",
                "X": "NEW",
                "i": 3253013199,
                "l": "0",
                "z": "0",
                "L": "0",
                "T": 1797159344550,
                "t": 0,
                "m": false,
                "R": false,
                "ps": "BOTH"
            }
        }"#;
        let expired_raw = r#"{
            "e": "ORDER_TRADE_UPDATE",
            "T": 1797159344550,
            "E": 1797159344568,
            "o": {
                "s": "DOGEUSDT",
                "c": "qa-crossed-gtx-001",
                "S": "BUY",
                "o": "LIMIT",
                "f": "GTX",
                "q": "130",
                "p": "0.092000",
                "ap": "0",
                "sp": "0",
                "x": "EXPIRED",
                "X": "EXPIRED",
                "i": 3253013199,
                "l": "0",
                "z": "0",
                "L": "0",
                "T": 1797159344550,
                "t": 0,
                "m": false,
                "R": false,
                "ps": "BOTH"
            }
        }"#;
        let new_msg: AsterOrderUpdateMsg = serde_json::from_str(new_raw).unwrap();
        let expired_msg: AsterOrderUpdateMsg = serde_json::from_str(expired_raw).unwrap();
        let new_tx = order_update_tx_time_ms(&new_msg);
        assert_eq!(new_tx, 1_797_159_344_550);
        assert!(is_immediate_gtx_expiry_update(&expired_msg, new_tx));

        let mut report = parse_order_update_to_status_report(
            &expired_msg,
            AccountId::from("ASTER-001"),
            InstrumentId::from("DOGEUSDT-PERP.ASTER"),
            6,
            0,
            true,
            UnixNanos::from(100),
        )
        .unwrap();
        mark_report_post_only_rejected(&mut report);
        assert_eq!(
            report.order_status,
            nautilus_model::enums::OrderStatus::Rejected
        );
        assert_eq!(
            report.cancel_reason.as_deref(),
            Some(ASTER_POST_ONLY_REJECT_REASON)
        );

        // Negative cases: mismatched tx_time, zero tx_time, non-zero fills, empty fill fields,
        // EXPIRED_IN_MATCH (STP), RPI, and IOC must return false.
        assert!(!is_immediate_gtx_expiry_update(&expired_msg, new_tx - 1));
        assert!(!is_immediate_gtx_expiry_update(&expired_msg, 0));

        let mut non_zero_fill = expired_msg.clone();
        non_zero_fill.order.cumulative_filled_qty = "10".to_string();
        assert!(!is_immediate_gtx_expiry_update(&non_zero_fill, new_tx));

        let mut missing_qty = expired_msg.clone();
        missing_qty.order.last_filled_qty.clear();
        assert!(!is_immediate_gtx_expiry_update(&missing_qty, new_tx));

        let mut stp = expired_msg.clone();
        stp.order.order_status = AsterOrderStatus::ExpiredInMatch;
        assert!(!is_immediate_gtx_expiry_update(&stp, new_tx));

        let mut rpi = expired_msg.clone();
        rpi.order.time_in_force = AsterTimeInForce::Rpi;
        assert!(!is_immediate_gtx_expiry_update(&rpi, new_tx));

        let mut ioc = expired_msg;
        ioc.order.time_in_force = AsterTimeInForce::Ioc;
        assert!(!is_immediate_gtx_expiry_update(&ioc, new_tx));
    }
}
