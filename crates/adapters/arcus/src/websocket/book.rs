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

//! Snapshot-gated L2 order-book, top-of-book quote, and trade parsing for Arcus streams.

use std::str::FromStr;

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, OrderSide, RecordFlag},
    identifiers::TradeId,
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::Value;

/// Sequence state for one incremental L2 subscription.
#[derive(Debug, Default)]
pub struct ArcusBookState {
    sequence: Option<u64>,
    applying_deltas: bool,
}

impl ArcusBookState {
    /// Converts a snapshot or contiguous delta, preserving array order.
    ///
    /// # Errors
    ///
    /// Returns an error on malformed data, missing baseline, or a mid-stream gap.
    pub fn parse(
        &mut self,
        instrument: &InstrumentAny,
        message: &Value,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderBookDeltas>> {
        let result = self.parse_inner(instrument, message, ts_init);

        if result.is_err() {
            self.sequence = None;
            self.applying_deltas = false;
        }
        result
    }

    fn parse_inner(
        &mut self,
        instrument: &InstrumentAny,
        message: &Value,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderBookDeltas>> {
        let contents = &message["contents"];
        let sequence = contents["lastSequenceId"]
            .as_u64()
            .context("Arcus book sequence missing")?;
        let snapshot = message["type"] == "subscribed";

        if !snapshot {
            let previous = self
                .sequence
                .context("Arcus book delta received before snapshot")?;

            if sequence <= previous {
                return Ok(None);
            }
            anyhow::ensure!(
                !self.applying_deltas || previous.checked_add(1) == Some(sequence),
                "Arcus book sequence gap: {previous} to {sequence}"
            );
        }
        let ts_event = event_time(contents, ts_init)?;
        let mut deltas = Vec::new();

        if snapshot {
            deltas.push(OrderBookDelta::clear(
                instrument.id(),
                sequence,
                ts_event,
                ts_init,
            ));
        }

        for (field, side) in [("bids", OrderSide::Buy), ("asks", OrderSide::Sell)] {
            for level in contents[field]
                .as_array()
                .context("Arcus book levels missing")?
            {
                let price = parse_price(&level[0], instrument)?;
                let size = parse_quantity(&level[1], instrument)?;
                let action = if size.is_zero() {
                    BookAction::Delete
                } else {
                    BookAction::Update
                };
                deltas.push(OrderBookDelta::new_checked(
                    instrument.id(),
                    action,
                    BookOrder::new(side, price, size, 0),
                    if snapshot {
                        RecordFlag::F_SNAPSHOT as u8
                    } else {
                        0
                    },
                    sequence,
                    ts_event,
                    ts_init,
                )?);
            }
        }
        self.sequence = Some(sequence);
        self.applying_deltas = !snapshot;

        if let Some(last) = deltas.last_mut() {
            last.flags |= RecordFlag::F_LAST as u8;
        } else {
            return Ok(None);
        }
        Ok(Some(OrderBookDeltas::new_checked(instrument.id(), deltas)?))
    }
}

/// Converts a complete Arcus top-of-book frame without gap-checking its sparse sequence.
///
/// # Errors
///
/// Returns an error if either side is absent or malformed.
pub fn parse_quote(
    instrument: &InstrumentAny,
    contents: &Value,
    ts_init: UnixNanos,
) -> anyhow::Result<QuoteTick> {
    QuoteTick::new_checked(
        instrument.id(),
        parse_price(&contents["bestBid"]["price"], instrument)?,
        parse_price(&contents["bestAsk"]["price"], instrument)?,
        parse_quantity(&contents["bestBid"]["size"], instrument)?,
        parse_quantity(&contents["bestAsk"]["size"], instrument)?,
        event_time(contents, ts_init)?,
        ts_init,
    )
}

/// Converts public fills, retaining venue trade IDs and exact prices and quantities.
///
/// # Errors
///
/// Returns an error on malformed fills or invalid numeric values.
pub fn parse_trades(
    instrument: &InstrumentAny,
    contents: &Value,
    ts_init: UnixNanos,
) -> anyhow::Result<Vec<TradeTick>> {
    contents
        .as_array()
        .context("Arcus trades must be an array")?
        .iter()
        .map(|fill| {
            let side = match fill["takerSide"].as_str() {
                Some("BUY") => AggressorSide::Buy,
                Some("SELL") => AggressorSide::Sell,
                _ => AggressorSide::NoAggressor,
            };
            let id = fill["tradeId"].as_str().context("Arcus trade ID missing")?;
            anyhow::ensure!(
                !id.is_empty() && id.len() <= 36,
                "Arcus trade ID has invalid length"
            );
            TradeTick::new_checked(
                instrument.id(),
                parse_price(&fill["price"], instrument)?,
                parse_quantity(&fill["size"], instrument)?,
                side,
                TradeId::new_checked(id)?,
                event_time(fill, ts_init)?,
                ts_init,
            )
        })
        .collect()
}

fn parse_price(value: &Value, instrument: &InstrumentAny) -> anyhow::Result<Price> {
    let decimal = Decimal::from_str(
        value
            .as_str()
            .context("Arcus price must be a decimal string")?,
    )?;
    anyhow::ensure!(decimal > Decimal::ZERO, "Arcus price must be positive");
    let price = Price::from_decimal_dp(decimal, instrument.price_precision())?;
    anyhow::ensure!(
        price.as_decimal() == decimal,
        "Arcus price exceeds instrument precision"
    );
    Ok(price)
}

fn parse_quantity(value: &Value, instrument: &InstrumentAny) -> anyhow::Result<Quantity> {
    let decimal = Decimal::from_str(
        value
            .as_str()
            .context("Arcus quantity must be a decimal string")?,
    )?;
    anyhow::ensure!(
        decimal >= Decimal::ZERO,
        "Arcus quantity must be nonnegative"
    );
    let quantity = Quantity::from_decimal_dp(decimal, instrument.size_precision())?;
    anyhow::ensure!(
        quantity.as_decimal() == decimal,
        "Arcus quantity exceeds instrument precision"
    );
    Ok(quantity)
}

fn event_time(contents: &Value, fallback: UnixNanos) -> anyhow::Result<UnixNanos> {
    match contents.get("timestamp") {
        Some(value) => Ok(UnixNanos::from(
            value
                .as_u64()
                .context("Arcus timestamp must be integer microseconds")?
                .checked_mul(1_000)
                .context("Arcus timestamp overflow")?,
        )),
        None => Ok(fallback),
    }
}
