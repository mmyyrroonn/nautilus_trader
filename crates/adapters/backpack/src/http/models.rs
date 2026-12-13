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

//! Backpack Exchange REST wire DTOs using exact raw-token `Decimal` deserialization.

use std::collections::BTreeMap;

use nautilus_core::serialization::{deserialize_decimal_token, deserialize_optional_decimal_token};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize};

use crate::common::enums::{
    BackpackOrderStatus, BackpackOrderType, BackpackSide, BackpackTimeInForce,
};

/// `GET /api/v1/markets` entry.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackMarket {
    pub symbol: String,
    pub base_symbol: String,
    pub quote_symbol: String,
    pub market_type: String,
    pub filters: BackpackMarketFilters,
    pub order_book_state: String,
    pub visible: bool,
    #[serde(default)]
    pub funding_interval: Option<u64>,
    #[serde(default)]
    pub imf_function: Option<BackpackMarginFunction>,
    #[serde(default)]
    pub mmf_function: Option<BackpackMarginFunction>,
}

/// Price and quantity filters on [`BackpackMarket`].
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct BackpackMarketFilters {
    pub price: BackpackPriceFilter,
    pub quantity: BackpackQuantityFilter,
}

/// Price increment and bounds filter.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackPriceFilter {
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub min_price: Decimal,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub max_price: Option<Decimal>,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub tick_size: Decimal,
}

/// Quantity increment and bounds filter.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackQuantityFilter {
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub min_quantity: Decimal,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub max_quantity: Option<Decimal>,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub step_size: Decimal,
}

/// Margin function (`imfFunction` / `mmfFunction`) returned on perpetual markets.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct BackpackMarginFunction {
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub base: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub factor: Option<Decimal>,
}

/// Single `[price, quantity]` level in `GET /api/v1/depth`.
#[derive(Clone, Debug, Deserialize)]
pub struct BackpackDepthLevel(
    #[serde(deserialize_with = "deserialize_decimal_token")] pub Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")] pub Decimal,
);

/// `GET /api/v1/depth` snapshot response.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackDepthSnapshot {
    pub asks: Vec<BackpackDepthLevel>,
    pub bids: Vec<BackpackDepthLevel>,
    #[serde(deserialize_with = "deserialize_u64_from_string_or_int")]
    pub last_update_id: u64,
    pub timestamp: u64,
}

/// `GET /api/v1/tickers` entry.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackTicker {
    pub symbol: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub first_price: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub last_price: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub high: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub low: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub volume: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub quote_volume: Decimal,
    pub trades: String,
}

/// `GET /api/v1/markPrices` entry.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackMarkPrice {
    pub symbol: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub mark_price: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub index_price: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub funding_rate: Decimal,
    pub next_funding_timestamp: u64,
}

/// `GET /api/v1/trades` entry.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackTrade {
    pub id: u64,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub price: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub quantity: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub quote_quantity: Decimal,
    pub timestamp: u64,
    pub is_buyer_maker: bool,
}

/// `GET /api/v1/fundingRates` entry.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackFundingRate {
    pub symbol: String,
    pub interval_end_timestamp: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub funding_rate: Decimal,
}

/// `GET /api/v1/capital` per-asset balance entry.
#[derive(Clone, Debug, Deserialize)]
pub struct BackpackCapitalBalance {
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub available: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub locked: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub staked: Decimal,
}

/// Map returned by `GET /api/v1/capital` keyed by asset symbol.
pub type BackpackCapitalResponse = BTreeMap<String, BackpackCapitalBalance>;

/// Per-asset entry inside `GET /api/v1/capital/collateral`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackCollateralAsset {
    pub symbol: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub total_quantity: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub available_quantity: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub collateral_value: Decimal,
}

/// `GET /api/v1/capital/collateral` response.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackCollateral {
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub assets_value: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub borrow_liability: Decimal,
    #[serde(default)]
    pub collateral: Vec<BackpackCollateralAsset>,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub imf: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub unsettled_equity: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub liabilities_value: Decimal,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub margin_fraction: Option<Decimal>,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub mmf: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub net_equity: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub net_equity_available: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub net_equity_locked: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub net_exposure_futures: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub pnl_unrealized: Decimal,
}

/// `GET /api/v1/position` response entry.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackPosition {
    pub symbol: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub net_quantity: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub entry_price: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub mark_price: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub pnl_realized: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub pnl_unrealized: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub imf: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub mmf: Decimal,
    #[serde(deserialize_with = "deserialize_string_or_u64")]
    pub position_id: String,
}

/// Timestamp returned as integer milliseconds on resting endpoints and naive UTC ISO-8601 on history.
#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum BackpackOrderCreatedAt {
    Millis(i64),
    IsoString(String),
}

/// Unified Backpack order response for `POST /api/v1/order`, `DELETE /api/v1/order`,
/// `GET /api/v1/order`, `GET /api/v1/orders`, and `GET /wapi/v1/history/orders`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackOrder {
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_optional_u32_from_int_or_str")]
    pub client_id: Option<u32>,
    pub created_at: BackpackOrderCreatedAt,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub executed_quantity: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub executed_quote_quantity: Option<Decimal>,
    #[serde(default)]
    pub expiry_reason: Option<String>,
    pub order_type: BackpackOrderType,
    #[serde(default)]
    pub post_only: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub price: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub quantity: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal_token")]
    pub quote_quantity: Option<Decimal>,
    #[serde(default)]
    pub reduce_only: Option<bool>,
    pub status: BackpackOrderStatus,
    pub side: BackpackSide,
    pub symbol: String,
    pub time_in_force: BackpackTimeInForce,
}

/// `GET /wapi/v1/history/fills` response entry.
///
/// Note: Backpack returns `clientId` as a JSON string on fill history (unlike u32 on orders).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackpackFill {
    #[serde(default, deserialize_with = "deserialize_optional_u32_from_int_or_str")]
    pub client_id: Option<u32>,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub fee: Decimal,
    pub fee_symbol: String,
    pub is_maker: bool,
    pub order_id: String,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub price: Decimal,
    #[serde(deserialize_with = "deserialize_decimal_token")]
    pub quantity: Decimal,
    pub side: BackpackSide,
    pub symbol: String,
    pub timestamp: String,
    pub trade_id: Option<i64>,
}

/// Outcome of `DELETE /api/v1/order` (`200 OK` returns the cancelled order; `202 Accepted` is pending).
#[derive(Clone, Debug)]
pub enum BackpackCancelOutcome {
    Cancelled(Box<BackpackOrder>),
    Pending,
}

/// Outcome of `DELETE /api/v1/orders` (`200 OK` returns cancelled orders; `202 Accepted` is pending).
#[derive(Clone, Debug)]
pub enum BackpackCancelAllOutcome {
    Cancelled(Vec<BackpackOrder>),
    Pending,
}

pub(crate) fn deserialize_u64_from_string_or_int<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrU64 {
        U64(u64),
        Str(String),
    }

    match StringOrU64::deserialize(deserializer)? {
        StringOrU64::U64(v) => Ok(v),
        StringOrU64::Str(s) => s.parse::<u64>().map_err(serde::de::Error::custom),
    }
}

pub(crate) fn deserialize_string_or_u64<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StrOrU64 {
        Str(String),
        U64(u64),
    }

    match StrOrU64::deserialize(deserializer)? {
        StrOrU64::Str(s) => Ok(s),
        StrOrU64::U64(v) => Ok(v.to_string()),
    }
}

pub(crate) fn deserialize_optional_u32_from_int_or_str<'de, D>(
    deserializer: D,
) -> Result<Option<u32>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum IntOrStr {
        U32(u32),
        Str(String),
    }

    match Option::<IntOrStr>::deserialize(deserializer)? {
        None => Ok(None),
        Some(IntOrStr::U32(v)) => Ok(Some(v)),
        Some(IntOrStr::Str(s)) => {
            if s.is_empty() {
                Ok(None)
            } else {
                s.parse::<u32>().map(Some).map_err(serde::de::Error::custom)
            }
        }
    }
}
