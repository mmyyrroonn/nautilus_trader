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

//! Typed Arcus perpetuals wire models. Monetary values retain exact decimal arithmetic.

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub use crate::common::enums::{ArcusOrderSide, ArcusOrderType, ArcusTimeInForce};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusTickTier {
    pub up_to_price: Option<Decimal>,
    pub tick: Decimal,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusMarket {
    pub market_display_name: String,
    pub market_id: u16,
    pub base_asset: String,
    pub quote_asset: String,
    pub status: String,
    #[serde(rename = "type")]
    pub market_type: String,
    pub tick_size: Decimal,
    pub step_size: Decimal,
    #[serde(default)]
    pub tick_tiers: Vec<ArcusTickTier>,
    pub min_order_size: Decimal,
    pub max_order_size: Decimal,
    pub min_order_notional: Decimal,
    pub oracle_price: Decimal,
    pub mark_price: Decimal,
    pub initial_margin_fraction: Decimal,
    pub maintenance_margin_fraction: Decimal,
    #[serde(default)]
    pub effective_maker_fee_ppm: i64,
    #[serde(default)]
    pub effective_taker_fee_ppm: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusOrderRequest {
    pub address: String,
    pub account_index: u8,
    pub market_id: u16,
    pub order_side: ArcusOrderSide,
    pub order_type: ArcusOrderType,
    pub time_in_force: ArcusTimeInForce,
    pub quantity: Decimal,
    pub price: Decimal,
    /// Epoch microseconds, required even for IOC/FOK.
    pub good_til_time: String,
    pub reduce_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    pub timestamp: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusCancelRequest {
    pub address: String,
    pub account_index: u8,
    pub market_id: u16,
    /// Exactly `orderId` or `clientId`.
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    pub timestamp: u64,
}

/// Replaces only the price or total size while echoing a resting limit order's attributes.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArcusModifyRequest {
    pub address: String,
    pub account_index: u8,
    pub market_id: u16,
    pub order_id: String,
    pub quantity: Decimal,
    pub price: Decimal,
    pub side: ArcusOrderSide,
    pub time_in_force: ArcusTimeInForce,
    pub reduce_only: bool,
    pub good_til_time: String,
    /// Replay nonce in epoch nanoseconds, matching the signed HTTP timestamp.
    pub client_time: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusOrderResponse {
    pub status: String,
    pub order_id: Option<String>,
    pub client_id: Option<String>,
    pub rejection_reason: Option<String>,
    pub update_time: Option<u64>,
    pub remaining_size: Option<Decimal>,
    pub filled_size: Option<Decimal>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusOrder {
    pub order_id: String,
    pub client_id: Option<String>,
    #[serde(default)]
    pub account_index: u8,
    pub market_id: u16,
    pub market_display_name: String,
    pub side: ArcusOrderSide,
    #[serde(rename = "type")]
    pub order_type: Option<ArcusOrderType>,
    pub status: String,
    pub state: Option<String>,
    pub price: Decimal,
    pub original_size: Decimal,
    pub remaining_size: Decimal,
    pub filled_size: Option<Decimal>,
    pub avg_fill_price: Option<Decimal>,
    pub time_in_force: Option<ArcusTimeInForce>,
    pub good_til_time: Option<String>,
    #[serde(default)]
    pub reduce_only: bool,
    pub rejection_reason: Option<String>,
    pub cancel_reason: Option<String>,
    pub created_at: Option<u64>,
    pub updated_at: u64,
    pub sequence_number: Option<u64>,
}

/// Typed partial order delta emitted by the private `orders` WebSocket channel.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArcusWsOrderUpdate {
    pub order_id: String,
    pub client_id: Option<String>,
    pub market_id: Option<u16>,
    pub market_display_name: Option<String>,
    pub side: Option<ArcusOrderSide>,
    #[serde(rename = "type")]
    pub order_type: Option<ArcusOrderType>,
    pub status: Option<String>,
    pub state: Option<String>,
    pub price: Option<Decimal>,
    pub original_size: Option<Decimal>,
    pub remaining_size: Option<Decimal>,
    pub filled_size: Option<Decimal>,
    pub avg_fill_price: Option<Decimal>,
    pub time_in_force: Option<ArcusTimeInForce>,
    pub good_til_time: Option<String>,
    pub reduce_only: Option<bool>,
    pub rejection_reason: Option<String>,
    pub cancel_reason: Option<String>,
    pub created_at: Option<u64>,
    pub updated_at: Option<u64>,
    pub sequence_number: Option<u64>,
}

impl ArcusWsOrderUpdate {
    /// Merges a partial WebSocket update onto cached prior order state or submitted request intent.
    ///
    /// Returns `None` when mandatory order attributes are still absent so the caller can fall back
    /// to an authoritative `GET /v1/order/{orderId}` lookup.
    pub(crate) fn merge_into(
        self,
        prior: Option<&ArcusOrder>,
        submitted: Option<&ArcusOrderRequest>,
        subaccount_id: u8,
        now_us: u64,
    ) -> Option<ArcusOrder> {
        Some(ArcusOrder {
            order_id: self.order_id,
            client_id: self
                .client_id
                .or_else(|| prior.and_then(|p| p.client_id.clone()))
                .or_else(|| submitted.and_then(|s| s.client_id.clone())),
            account_index: subaccount_id,
            market_id: self
                .market_id
                .or_else(|| prior.map(|p| p.market_id))
                .or_else(|| submitted.map(|s| s.market_id))?,
            market_display_name: self
                .market_display_name
                .or_else(|| prior.map(|p| p.market_display_name.clone()))?,
            side: self
                .side
                .or_else(|| prior.map(|p| p.side))
                .or_else(|| submitted.map(|s| s.order_side))?,
            order_type: self
                .order_type
                .or_else(|| prior.and_then(|p| p.order_type))
                .or_else(|| submitted.map(|s| s.order_type)),
            status: self.status.or_else(|| prior.map(|p| p.status.clone()))?,
            // Transient frame fields clear when omitted from a newer update.
            state: self.state,
            price: self
                .price
                .or_else(|| prior.map(|p| p.price))
                .or_else(|| submitted.map(|s| s.price))?,
            original_size: self
                .original_size
                .or_else(|| prior.map(|p| p.original_size))
                .or_else(|| submitted.map(|s| s.quantity))?,
            remaining_size: self
                .remaining_size
                .or_else(|| prior.map(|p| p.remaining_size))
                .or_else(|| submitted.map(|s| s.quantity))?,
            filled_size: self.filled_size,
            avg_fill_price: self
                .avg_fill_price
                .or_else(|| prior.and_then(|p| p.avg_fill_price)),
            time_in_force: self
                .time_in_force
                .or_else(|| prior.and_then(|p| p.time_in_force))
                .or_else(|| submitted.map(|s| s.time_in_force)),
            good_til_time: self
                .good_til_time
                .or_else(|| prior.and_then(|p| p.good_til_time.clone()))
                .or_else(|| submitted.map(|s| s.good_til_time.clone())),
            reduce_only: self
                .reduce_only
                .or_else(|| prior.map(|p| p.reduce_only))
                .or_else(|| submitted.map(|s| s.reduce_only))
                .unwrap_or(false),
            rejection_reason: self.rejection_reason,
            cancel_reason: self.cancel_reason,
            created_at: self
                .created_at
                .or_else(|| prior.and_then(|p| p.created_at))
                .or_else(|| submitted.map(|s| s.timestamp / 1_000)),
            updated_at: self.updated_at.unwrap_or(now_us),
            sequence_number: self
                .sequence_number
                .or_else(|| prior.and_then(|p| p.sequence_number)),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusFill {
    pub trade_id: String,
    pub order_id: String,
    pub client_id: Option<String>,
    pub market_id: u16,
    pub market_display_name: String,
    pub side: ArcusOrderSide,
    pub original_size: Decimal,
    pub size: Decimal,
    pub price: Decimal,
    pub fee: Decimal,
    pub role: String,
    pub remaining_size: Option<Decimal>,
    pub created_at: u64,
    pub sequence_number: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusPosition {
    pub market_id: u16,
    pub market_display_name: String,
    pub side: String,
    pub size: Decimal,
    pub average_entry_price: Decimal,
    pub margin_mode: String,
    pub leverage: Decimal,
    pub margin_used: Decimal,
    pub unrealized_pnl: Decimal,
    pub mark_px: Decimal,
    pub sequence_number: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusSpotPosition {
    pub spot_asset_id: u32,
    pub spot_asset_display_name: String,
    pub size: Decimal,
    pub value: Decimal,
    pub oracle_price: Decimal,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusAccount {
    pub address: String,
    pub account_index: u8,
    pub net_quote_balance: Decimal,
    pub equity: Decimal,
    pub free_collateral: Decimal,
    pub net_deposits: Decimal,
    pub positions: HashMap<String, ArcusPosition>,
    pub sequence_number: u64,
    pub loan_balance: Option<Decimal>,
    pub margin_state: Option<String>,
    #[serde(default)]
    pub spot_positions: HashMap<String, ArcusSpotPosition>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArcusApiError {
    pub error: String,
    pub error_type: Option<String>,
    pub error_source: Option<String>,
    pub reason: Option<String>,
    pub retry_after_ms: Option<u64>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ArcusMarketsResponse {
    pub markets: Vec<ArcusMarket>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ArcusOrdersResponse {
    pub orders: Vec<ArcusOrder>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ArcusFillsResponse {
    pub fills: Vec<ArcusFill>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ArcusPositionsResponse {
    pub positions: HashMap<String, ArcusPosition>,
}
