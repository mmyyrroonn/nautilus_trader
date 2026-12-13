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

//! Parsers translating Backpack Exchange WebSocket DTOs into Nautilus domain events.

use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, QuoteTick, TradeTick},
    enums::AggressorSide,
    identifiers::TradeId,
    instruments::{Instrument, InstrumentAny},
};
use rust_decimal::Decimal;

use crate::{
    book::sync::BackpackDepthUpdate,
    common::parse::{
        micros_to_unix_nanos, millis_to_unix_nanos, price_from_decimal, quantity_from_decimal,
    },
    websocket::messages::{
        BackpackWsBookTicker, BackpackWsDepth, BackpackWsMarkPrice, BackpackWsTrade,
    },
};

/// Parses a `bookTicker.<symbol>` frame into a [`QuoteTick`].
///
/// Returns `Ok(None)` when either side of the book is empty (empty-sided book ticker is valid on
/// Backpack and must not crash or fabricate synthetic zero quotes).
///
/// # Errors
///
/// Returns an error if prices/sizes fail fixed-point conversion or timestamps overflow.
pub fn parse_ws_book_ticker(
    msg: &BackpackWsBookTicker,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<Option<QuoteTick>> {
    let (Some(bid_px), Some(bid_sz), Some(ask_px), Some(ask_sz)) = (msg.b, msg.B, msg.a, msg.A)
    else {
        return Ok(None);
    };
    if bid_sz <= Decimal::ZERO || ask_sz <= Decimal::ZERO {
        return Ok(None);
    }

    let price_precision = instrument.price_precision();
    let size_precision = instrument.size_precision();
    let ts_event = micros_to_unix_nanos(msg.T)?;

    let quote = QuoteTick::new_checked(
        instrument.id(),
        price_from_decimal(bid_px, price_precision)?,
        price_from_decimal(ask_px, price_precision)?,
        quantity_from_decimal(bid_sz, size_precision)?,
        quantity_from_decimal(ask_sz, size_precision)?,
        ts_event,
        ts_init,
    )?;
    Ok(Some(quote))
}

/// Parses a `depth.<symbol>` frame into a [`BackpackDepthUpdate`].
///
/// # Errors
///
/// Returns an error if `U > u`, timestamps overflow, or any price/quantity is invalid.
pub fn parse_ws_depth(
    msg: &BackpackWsDepth,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<BackpackDepthUpdate> {
    anyhow::ensure!(
        msg.U <= msg.u,
        "invalid Backpack depth sequence range: U={} > u={}",
        msg.U,
        msg.u
    );
    let price_precision = instrument.price_precision();
    let size_precision = instrument.size_precision();
    let ts_event = micros_to_unix_nanos(msg.T)?;

    let mut bids = Vec::with_capacity(msg.b.len());
    for lvl in &msg.b {
        bids.push((
            price_from_decimal(lvl.0, price_precision)?,
            quantity_from_decimal(lvl.1, size_precision)?,
        ));
    }

    let mut asks = Vec::with_capacity(msg.a.len());
    for lvl in &msg.a {
        asks.push((
            price_from_decimal(lvl.0, price_precision)?,
            quantity_from_decimal(lvl.1, size_precision)?,
        ));
    }

    Ok(BackpackDepthUpdate {
        instrument_id: instrument.id(),
        first_update_id: msg.U,
        last_update_id: msg.u,
        bids,
        asks,
        ts_event,
        ts_init,
    })
}

/// Parses a `trade.<symbol>` frame into a [`TradeTick`].
///
/// # Errors
///
/// Returns an error if prices, sizes, trade ID, or timestamps are invalid.
pub fn parse_ws_trade(
    msg: &BackpackWsTrade,
    instrument: &InstrumentAny,
    ts_init: UnixNanos,
) -> anyhow::Result<TradeTick> {
    let ts_event = micros_to_unix_nanos(msg.T)?;
    let aggressor_side = if msg.m {
        AggressorSide::Sell
    } else {
        AggressorSide::Buy
    };
    let trade_id = TradeId::new_checked(msg.t.to_string())?;
    TradeTick::new_checked(
        instrument.id(),
        price_from_decimal(msg.p, instrument.price_precision())?,
        quantity_from_decimal(msg.q, instrument.size_precision())?,
        aggressor_side,
        trade_id,
        ts_event,
        ts_init,
    )
}

/// Parses a `markPrice.<symbol>` frame into mark price, index price, and funding rate updates.
///
/// # Errors
///
/// Returns an error if prices or timestamps are invalid.
pub fn parse_ws_mark_price(
    msg: &BackpackWsMarkPrice,
    instrument: &InstrumentAny,
    funding_interval_ms: Option<u64>,
    ts_init: UnixNanos,
) -> anyhow::Result<(MarkPriceUpdate, IndexPriceUpdate, FundingRateUpdate)> {
    let ts_event = micros_to_unix_nanos(msg.T)?;
    let next_funding_ns = millis_to_unix_nanos(msg.n)?;
    let price_precision = instrument.price_precision();
    let interval_mins = funding_interval_ms.and_then(|ms| u16::try_from(ms / 60_000).ok());

    let mark = MarkPriceUpdate::new(
        instrument.id(),
        price_from_decimal(msg.p, price_precision)?,
        ts_event,
        ts_init,
    );
    let index = IndexPriceUpdate::new(
        instrument.id(),
        price_from_decimal(msg.i, price_precision)?,
        ts_event,
        ts_init,
    );
    let funding = FundingRateUpdate::new(
        instrument.id(),
        msg.f,
        interval_mins,
        Some(next_funding_ns),
        ts_event,
        ts_init,
    );
    Ok((mark, index, funding))
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use nautilus_model::types::{Price, Quantity};
    use rstest::rstest;

    use super::*;
    use crate::{
        common::consts::BACKPACK_VENUE,
        http::{models::BackpackMarket, parse::parse_perp_instrument},
        websocket::messages::{BackpackWsEnvelope, BackpackWsPositionUpdate},
    };

    fn btc_instrument() -> InstrumentAny {
        let json = r#"{"baseSymbol":"BTC","filters":{"price":{"maxPrice":"1000000","minPrice":"0.1","tickSize":"0.1"},"quantity":{"maxQuantity":null,"minQuantity":"0.00001","stepSize":"0.00001"}},"fundingInterval":3600000,"marketType":"PERP","orderBookState":"Open","quoteSymbol":"USDC","symbol":"BTC_USDC_PERP","visible":true}"#;
        let m: BackpackMarket = serde_json::from_str(json).unwrap();
        parse_perp_instrument(&m, *BACKPACK_VENUE, UnixNanos::from(1)).unwrap()
    }

    #[rstest]
    fn test_parse_official_public_ws_fixtures() {
        let inst = btc_instrument();
        let ts = UnixNanos::from(10);

        let bt_raw = r#"{"data":{"A":"7.76096","B":"1.60813","E":1790915525118154,"T":1790915525118046,"a":"86645.3","b":"86645.2","e":"bookTicker","s":"BTC_USDC_PERP","u":6904947654},"stream":"bookTicker.BTC_USDC_PERP"}"#;
        let env: BackpackWsEnvelope<'_> = serde_json::from_str(bt_raw).unwrap();
        let bt: BackpackWsBookTicker = serde_json::from_str(env.data.unwrap().get()).unwrap();
        let quote = parse_ws_book_ticker(&bt, &inst, ts).unwrap().unwrap();
        assert_eq!(quote.bid_price, Price::from("86645.2"));
        assert_eq!(quote.ask_price, Price::from("86645.3"));
        assert_eq!(quote.ts_event.as_u64(), 1_790_915_525_118_046_000);

        let trade_raw = r#"{"data":{"E":1790915531026313,"T":1790915531025000,"a":"66605319496","b":"66605329178","e":"trade","m":false,"p":"86642.9","q":"0.07206","s":"BTC_USDC_PERP","t":99419870},"stream":"trade.BTC_USDC_PERP"}"#;
        let env: BackpackWsEnvelope<'_> = serde_json::from_str(trade_raw).unwrap();
        let tr: BackpackWsTrade = serde_json::from_str(env.data.unwrap().get()).unwrap();
        let tick = parse_ws_trade(&tr, &inst, ts).unwrap();
        assert_eq!(tick.price, Price::from("86642.9"));
        assert_eq!(tick.size, Quantity::from("0.07206"));
        assert_eq!(tick.aggressor_side, AggressorSide::Buy);

        let mp_raw = r#"{"data":{"E":1790915525641071,"T":1790915525640379,"e":"markPrice","f":"0.0000125","i":"86657.21727129","n":1790917200000,"p":"86661.9","s":"BTC_USDC_PERP"},"stream":"markPrice.BTC_USDC_PERP"}"#;
        let env: BackpackWsEnvelope<'_> = serde_json::from_str(mp_raw).unwrap();
        let mp: BackpackWsMarkPrice = serde_json::from_str(env.data.unwrap().get()).unwrap();
        let (mark, index, funding) = parse_ws_mark_price(&mp, &inst, Some(3_600_000), ts).unwrap();
        assert_eq!(mark.value, Price::from("86661.9"));
        assert_eq!(index.value, Price::from("86657.2"));
        assert_eq!(funding.rate, Decimal::from_str("0.0000125").unwrap());
        assert_eq!(funding.interval, Some(60));
        assert_eq!(
            funding.next_funding_ns.unwrap().as_u64(),
            1_790_917_200_000_000_000
        );
    }

    #[rstest]
    fn test_parse_position_update_numeric_and_missing_event_type() {
        let raw = r#"{"stream":"account.positionUpdate","data":{"E":1694687692980000,"T":1694687692989999,"s":"SOL_USDC_PERP","B":122.5,"M":123.1,"q":-5.25,"i":1111343026172067,"p":"-1","P":"0.5"}}"#;
        let env: BackpackWsEnvelope<'_> = serde_json::from_str(raw).unwrap();
        let pos: BackpackWsPositionUpdate = serde_json::from_str(env.data.unwrap().get()).unwrap();
        assert_eq!(pos.e, None);
        assert_eq!(pos.i, "1111343026172067");
        assert_eq!(pos.q, Decimal::from_str("-5.25").unwrap());
        assert_eq!(pos.B, Decimal::from_str("122.5").unwrap());
    }
}
