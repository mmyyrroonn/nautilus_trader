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

//! Backpack Exchange WebSocket wire DTOs and decoded internal events.

use nautilus_core::{
    UnixNanos,
    serialization::{deserialize_decimal_token, deserialize_optional_decimal_token},
};
use nautilus_model::{
    data::{FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, QuoteTick, TradeTick},
    identifiers::InstrumentId,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::{
    book::sync::BackpackDepthUpdate,
    common::enums::{BackpackOrderStatus, BackpackOrderType, BackpackSide, BackpackTimeInForce},
    http::models::{
        BackpackDepthLevel, deserialize_optional_u32_from_int_or_str, deserialize_string_or_u64,
    },
};

/// Outbound Backpack WebSocket subscription / unsubscription frame.
///
/// Backpack documents and echoes string request `id`s (`{"id":"...","error":null}`),
/// expects a 4-element signed `signature` array for private `SUBSCRIBE`, and expects
/// the single-element `[verifyingKey]` `signature` array for private `UNSUBSCRIBE`.
#[derive(Clone, Debug, Serialize)]
pub struct BackpackWsCommandFrame {
    pub method: &'static str,
    pub params: Vec<String>,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<Vec<String>>,
}

/// Venue error body returned inside a WebSocket control response.
#[derive(Clone, Debug, Deserialize)]
pub struct BackpackWsApiError {
    pub code: i64,
    pub message: String,
}

/// Top-level inbound WebSocket envelope preserving `data` as a raw JSON slice so
/// [`deserialize_decimal_token`] decodes exact numeric tokens without `arbitrary_precision`.
#[derive(Debug, Deserialize)]
pub struct BackpackWsEnvelope<'a> {
    #[serde(default)]
    pub stream: Option<&'a str>,
    #[serde(borrow, default)]
    pub data: Option<&'a RawValue>,
    #[serde(default)]
    pub id: Option<&'a str>,
    #[serde(default)]
    pub error: Option<BackpackWsApiError>,
}

/// `bookTicker.<symbol>` payload.
#[derive(Clone, Debug, Deserialize)]
#[allow(non_snake_case)]
pub struct BackpackWsBookTicker {
    pub e: String,
    pub E: u64,
    pub T: u64,
    pub s: String,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub a: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub A: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub b: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub B: Option<Decimal>,
    pub u: u64,
}

/// `depth.<symbol>` payload.
#[derive(Clone, Debug, Deserialize)]
#[allow(non_snake_case)]
pub struct BackpackWsDepth {
    pub e: String,
    pub E: u64,
    pub T: u64,
    pub s: String,
    pub a: Vec<BackpackDepthLevel>,
    pub b: Vec<BackpackDepthLevel>,
    pub U: u64,
    pub u: u64,
}

/// `trade.<symbol>` payload.
#[derive(Clone, Debug, Deserialize)]
#[allow(non_snake_case)]
pub struct BackpackWsTrade {
    pub e: String,
    pub E: u64,
    pub T: u64,
    pub s: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub p: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub q: Decimal,
    pub m: bool,
    pub t: u64,
}

/// `markPrice.<symbol>` payload.
#[derive(Clone, Debug, Deserialize)]
#[allow(non_snake_case)]
pub struct BackpackWsMarkPrice {
    pub e: String,
    pub E: u64,
    pub T: u64,
    pub s: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub p: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub i: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub f: Decimal,
    pub n: u64,
}

/// `account.orderUpdate` payload.
#[derive(Clone, Debug, Deserialize)]
#[allow(non_snake_case)]
pub struct BackpackWsOrderUpdate {
    pub e: String,
    pub E: u64,
    pub T: u64,
    pub s: String,
    #[serde(default, deserialize_with = "deserialize_optional_u32_from_int_or_str")]
    pub c: Option<u32>,
    pub S: BackpackSide,
    pub o: BackpackOrderType,
    pub f: BackpackTimeInForce,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub q: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub Q: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub p: Option<Decimal>,
    #[serde(default)]
    pub r: bool,
    pub X: BackpackOrderStatus,
    pub i: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub z: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub Z: Decimal,
    #[serde(default)]
    pub y: Option<bool>,
    #[serde(default)]
    pub t: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub l: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub L: Option<Decimal>,
    #[serde(default)]
    pub m: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub n: Option<Decimal>,
    #[serde(default)]
    pub N: Option<String>,
    #[serde(default)]
    pub R: Option<String>,
}

/// `account.positionUpdate` payload.
///
/// Initial open-position snapshots omit `e`, and numeric fields may arrive as either JSON strings
/// or JSON numbers.
#[derive(Clone, Debug, Deserialize)]
#[allow(non_snake_case)]
pub struct BackpackWsPositionUpdate {
    #[serde(default)]
    pub e: Option<String>,
    pub E: u64,
    pub T: u64,
    pub s: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub q: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub B: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub M: Decimal,
    #[serde(deserialize_with = "deserialize_string_or_u64")]
    pub i: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub p: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub P: Decimal,
}

/// `account.balanceUpdate` payload.
#[derive(Clone, Debug, Deserialize)]
#[allow(non_snake_case)]
pub struct BackpackWsBalanceUpdate {
    pub e: String,
    pub E: u64,
    pub T: u64,
    pub a: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub A: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub L: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub S: Decimal,
}

/// Decoded WebSocket event delivered from [`crate::websocket::handler::FeedHandler`] to
/// `BackpackDataClient` or `BackpackExecutionClient`.
#[derive(Debug)]
pub enum BackpackWsMessage {
    /// Transport reconnected at `epoch` and subscriptions were replayed.
    Reconnected { epoch: u64 },
    /// Public two-sided BBO quote tick.
    Quote(QuoteTick),
    /// Public `depth.<symbol>` delta awaiting/feeding `BackpackBookSync`.
    Depth(BackpackDepthUpdate),
    /// Public trade tick.
    Trade(TradeTick),
    /// Public mark price, index price, and funding rate estimate bundle.
    MarkBundle {
        instrument_id: InstrumentId,
        mark_price: MarkPriceUpdate,
        index_price: IndexPriceUpdate,
        funding_rate: FundingRateUpdate,
    },
    /// Private order update (acceptance, fill, cancel, expiry, modify).
    OrderUpdate(Box<BackpackWsOrderUpdate>),
    /// Private position update.
    PositionUpdate {
        update: Box<BackpackWsPositionUpdate>,
        ts_event: UnixNanos,
    },
    /// Private balance update.
    BalanceUpdate {
        update: Box<BackpackWsBalanceUpdate>,
        ts_event: UnixNanos,
    },
}
