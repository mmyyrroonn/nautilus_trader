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

//! REST response models for Aster USD-M public (`/fapi/v1/*`) and signed (`/fapi/v3/*`) APIs.
//!
//! Aster encodes several numeric fields as JSON strings on some endpoints (`"orderId"`,
//! `"updateTime"`, `"code"`), so scalar IDs and timestamps use lenient deserializers.

use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderStatus, OrderType, TrailingOffsetType},
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    reports::{FillReport, OrderStatusReport},
    types::{Currency, Money},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use ustr::Ustr;

use crate::common::{
    consts::ASTER_POST_ONLY_REJECT_REASON,
    currency::resolve_currency,
    enums::{
        AsterMarginType, AsterOrderStatus, AsterOrderType, AsterPositionSide, AsterSide,
        AsterTimeInForce, AsterTradingStatus, parse_aster_trigger_type,
    },
    parse::{
        flexible_i64, flexible_opt_i64, flexible_u64, millis_to_nanos, parse_decimal, parse_price,
        parse_quantity,
    },
};

/// Error payload returned by any Aster REST endpoint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsterErrorResponse {
    /// Aster error code (negative for errors).
    #[serde(deserialize_with = "flexible_i64")]
    pub code: i64,
    /// Human-readable error message.
    pub msg: String,
}

/// Public exchange info response from `GET /fapi/v1/exchangeInfo`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterExchangeInfo {
    /// Exchange timezone.
    #[serde(default)]
    pub timezone: String,
    /// Server timestamp in milliseconds.
    #[serde(default, deserialize_with = "flexible_i64")]
    pub server_time: i64,
    /// Trading symbols.
    pub symbols: Vec<AsterSymbolInfo>,
}

/// USD-M symbol metadata from `GET /fapi/v1/exchangeInfo`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterSymbolInfo {
    /// Venue symbol (e.g. `BTCUSDT`).
    pub symbol: Ustr,
    /// Underlying trading pair.
    #[serde(default)]
    pub pair: Ustr,
    /// Contract type (`PERPETUAL`, `TRADIFI_PERPETUAL`, delivery types).
    pub contract_type: String,
    /// Delivery timestamp in milliseconds.
    #[serde(default, deserialize_with = "flexible_i64")]
    pub delivery_date: i64,
    /// Onboard timestamp in milliseconds.
    #[serde(default, deserialize_with = "flexible_i64")]
    pub onboard_date: i64,
    /// Trading status.
    pub status: AsterTradingStatus,
    /// Maintenance margin percent string.
    #[serde(default)]
    pub maint_margin_percent: String,
    /// Required initial margin percent string.
    #[serde(default)]
    pub required_margin_percent: String,
    /// Base asset code.
    pub base_asset: Ustr,
    /// Quote asset code.
    pub quote_asset: Ustr,
    /// Margin / settlement asset code.
    pub margin_asset: Ustr,
    /// Underlying type (present for TradFi perpetuals).
    #[serde(default)]
    pub underlying_type: Option<String>,
    /// Symbol filters (`PRICE_FILTER`, `LOT_SIZE`, `MIN_NOTIONAL`, ...).
    #[serde(default)]
    pub filters: Vec<Value>,
}

/// Public order book depth snapshot from `GET /fapi/v1/depth`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterOrderBookSnapshot {
    /// Last update ID for syncing `@depth@100ms` diffs.
    #[serde(deserialize_with = "flexible_u64")]
    pub last_update_id: u64,
    /// Message output time in milliseconds.
    #[serde(default, rename = "E", deserialize_with = "flexible_opt_i64")]
    pub event_time: Option<i64>,
    /// Transaction time in milliseconds.
    #[serde(default, rename = "T", deserialize_with = "flexible_opt_i64")]
    pub transaction_time: Option<i64>,
    /// Bid price/quantity pairs.
    pub bids: Vec<[String; 2]>,
    /// Ask price/quantity pairs.
    pub asks: Vec<[String; 2]>,
}

/// Public premium index entry from `GET /fapi/v1/premiumIndex`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterPremiumIndex {
    /// Venue symbol.
    pub symbol: Ustr,
    /// Mark price.
    pub mark_price: String,
    /// Index price.
    #[serde(default)]
    pub index_price: Option<String>,
    /// Estimated settle price.
    #[serde(default)]
    pub estimated_settle_price: Option<String>,
    /// Last funding rate.
    #[serde(default)]
    pub last_funding_rate: Option<String>,
    /// Next funding time in milliseconds.
    #[serde(default, deserialize_with = "flexible_opt_i64")]
    pub next_funding_time: Option<i64>,
    /// Interest rate.
    #[serde(default)]
    pub interest_rate: Option<String>,
    /// Timestamp in milliseconds.
    #[serde(deserialize_with = "flexible_i64")]
    pub time: i64,
}

/// Public historical funding rate record from `GET /fapi/v1/fundingRate`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterFundingRateRecord {
    /// Venue symbol.
    pub symbol: Ustr,
    /// Funding rate decimal string.
    pub funding_rate: String,
    /// Funding timestamp in milliseconds.
    #[serde(deserialize_with = "flexible_i64")]
    pub funding_time: i64,
    /// Optional mark price at funding time.
    #[serde(default)]
    pub mark_price: Option<String>,
}

/// Public aggregate trade from `GET /fapi/v1/aggTrades`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AsterAggTrade {
    /// Aggregate trade ID.
    #[serde(rename = "a", deserialize_with = "flexible_i64")]
    pub id: i64,
    /// Trade price.
    #[serde(rename = "p")]
    pub price: String,
    /// Trade quantity.
    #[serde(rename = "q")]
    pub qty: String,
    /// First raw trade ID.
    #[serde(rename = "f", deserialize_with = "flexible_i64")]
    pub first_trade_id: i64,
    /// Last raw trade ID.
    #[serde(rename = "l", deserialize_with = "flexible_i64")]
    pub last_trade_id: i64,
    /// Trade timestamp in milliseconds.
    #[serde(rename = "T", deserialize_with = "flexible_i64")]
    pub time: i64,
    /// Whether the buyer was the market maker.
    #[serde(rename = "m")]
    pub is_buyer_maker: bool,
}

/// Public kline / candlestick bar from `GET /fapi/v1/klines`.
#[derive(Clone, Debug)]
pub struct AsterKline {
    /// Open time in milliseconds.
    pub open_time: i64,
    /// Open price.
    pub open: String,
    /// High price.
    pub high: String,
    /// Low price.
    pub low: String,
    /// Close price.
    pub close: String,
    /// Base asset volume.
    pub volume: String,
    /// Close time in milliseconds.
    pub close_time: i64,
    /// Quote asset volume.
    pub quote_volume: String,
    /// Trade count.
    pub num_trades: i64,
}

impl<'de> Deserialize<'de> for AsterKline {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let arr: Vec<Value> = Vec::deserialize(deserializer)?;
        if arr.len() < 9 {
            return Err(serde::de::Error::custom(
                "Invalid Aster kline array: expected at least 9 elements",
            ));
        }

        let parse_i64 = |idx: usize, name: &str| -> Result<i64, D::Error> {
            match &arr[idx] {
                Value::Number(n) => n
                    .as_i64()
                    .ok_or_else(|| serde::de::Error::custom(format!("invalid kline {name}"))),
                Value::String(s) => s.trim().parse::<i64>().map_err(serde::de::Error::custom),
                _ => Err(serde::de::Error::custom(format!("invalid kline {name}"))),
            }
        };

        let parse_str = |idx: usize, name: &str| -> Result<String, D::Error> {
            arr[idx]
                .as_str()
                .map(String::from)
                .ok_or_else(|| serde::de::Error::custom(format!("invalid kline {name}")))
        };

        Ok(Self {
            open_time: parse_i64(0, "open_time")?,
            open: parse_str(1, "open")?,
            high: parse_str(2, "high")?,
            low: parse_str(3, "low")?,
            close: parse_str(4, "close")?,
            volume: parse_str(5, "volume")?,
            close_time: parse_i64(6, "close_time")?,
            quote_volume: parse_str(7, "quote_volume")?,
            num_trades: parse_i64(8, "num_trades")?,
        })
    }
}

/// Response from `POST /fapi/v3/listenKey`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterListenKeyResponse {
    /// Listen key identifying the user data stream.
    pub listen_key: String,
}

/// Response from `DELETE /fapi/v3/allOpenOrders`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsterCancelAllOrdersResponse {
    /// Response code (`200` on success).
    #[serde(deserialize_with = "flexible_i64")]
    pub code: i64,
    /// Response message.
    pub msg: String,
}

impl AsterCancelAllOrdersResponse {
    /// Returns whether the venue reported success.
    #[must_use]
    pub const fn is_success(&self) -> bool {
        self.code == 200
    }
}

/// Response from `GET /fapi/v3/positionSide/dual`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterPositionModeResponse {
    /// Whether hedge (dual-side) position mode is enabled.
    pub dual_side_position: bool,
}

/// Response from `POST /fapi/v3/leverage`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterLeverageResponse {
    /// Venue symbol.
    pub symbol: Ustr,
    /// Applied leverage multiplier.
    #[serde(deserialize_with = "flexible_i64")]
    pub leverage: i64,
    /// Maximum notional value at this leverage tier.
    #[serde(default)]
    pub max_notional_value: Option<String>,
}

/// Futures order from `/fapi/v3/order`, `/fapi/v3/openOrders`, and `/fapi/v3/allOrders`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterOrder {
    /// Venue symbol.
    pub symbol: Ustr,
    /// Venue order ID.
    #[serde(deserialize_with = "flexible_i64")]
    pub order_id: i64,
    /// Client order ID.
    #[serde(default)]
    pub client_order_id: String,
    /// Original order quantity.
    pub orig_qty: String,
    /// Cumulative filled quantity.
    pub executed_qty: String,
    /// Original limit price (`"0"` for market orders).
    pub price: String,
    /// Average fill price.
    #[serde(default)]
    pub avg_price: Option<String>,
    /// Stop/trigger price.
    #[serde(default)]
    pub stop_price: Option<String>,
    /// Cumulative quote quantity transacted.
    #[serde(default)]
    pub cum_quote: Option<String>,
    /// Order status.
    pub status: AsterOrderStatus,
    /// Time in force.
    pub time_in_force: AsterTimeInForce,
    /// Order type.
    #[serde(rename = "type")]
    pub order_type: AsterOrderType,
    /// Original order type.
    #[serde(default)]
    pub orig_type: Option<AsterOrderType>,
    /// Order side.
    pub side: AsterSide,
    /// Position side (`BOTH` in one-way mode).
    #[serde(default)]
    pub position_side: Option<AsterPositionSide>,
    /// Whether the order is reduce-only.
    #[serde(default)]
    pub reduce_only: Option<bool>,
    /// Whether the order closes the whole position.
    #[serde(default)]
    pub close_position: Option<bool>,
    /// Trigger working type (`CONTRACT_PRICE` or `MARK_PRICE`).
    #[serde(default)]
    pub working_type: Option<String>,
    /// Activation price for `TRAILING_STOP_MARKET` orders.
    #[serde(default)]
    pub activate_price: Option<String>,
    /// Trailing callback rate in percent (e.g. `"0.5"` = `0.5%` = `50` bps).
    #[serde(default)]
    pub price_rate: Option<String>,
    /// Order creation time in milliseconds.
    #[serde(default, deserialize_with = "flexible_opt_i64")]
    pub time: Option<i64>,
    /// Last update time in milliseconds.
    #[serde(default, deserialize_with = "flexible_opt_i64")]
    pub update_time: Option<i64>,
}

impl AsterOrder {
    /// Returns whether the order used post-only time-in-force (`GTX`/`RPI`).
    #[must_use]
    pub const fn is_post_only(&self) -> bool {
        self.time_in_force.is_post_only()
    }

    /// Converts this venue order into a Nautilus [`OrderStatusReport`].
    ///
    /// # Errors
    ///
    /// Returns an error if the client order ID, quantities, or prices cannot be parsed.
    pub fn to_order_status_report(
        &self,
        account_id: AccountId,
        instrument_id: InstrumentId,
        price_precision: u8,
        size_precision: u8,
        treat_expired_as_canceled: bool,
        ts_init: UnixNanos,
    ) -> anyhow::Result<OrderStatusReport> {
        let ts_last = self.update_time.map_or(ts_init, millis_to_nanos);
        let ts_accepted = self.time.map_or(ts_last, millis_to_nanos).min(ts_last);

        let client_order_id = if self.client_order_id.is_empty() {
            None
        } else {
            Some(ClientOrderId::new_checked(&self.client_order_id)?)
        };

        let orig_qty = parse_quantity(&self.orig_qty, size_precision, "origQty")?;
        let exact_filled_qty = parse_decimal(&self.executed_qty, "executedQty")?;
        let filled_qty = parse_quantity(&self.executed_qty, size_precision, "executedQty")?;
        // Aster expires crossed post-only (`GTX`) orders immediately at the matching engine with
        // `status="EXPIRED"`, exact `executedQty="0"`, and `updateTime` within +/- 50ms of order
        // creation (matching engine stamps 50ms ticks while gateway stamps wall-clock `time`).
        // Map strictly corroborated cases to `Rejected` so reconciliation emits
        // `OrderRejected(due_post_only=true)`.
        let immediate_gtx_reject = self.time_in_force == AsterTimeInForce::Gtx
            && self.status == AsterOrderStatus::Expired
            && exact_filled_qty.is_zero()
            && matches!(
                (self.time, self.update_time),
                (Some(created), Some(updated))
                    if created > 0 && updated > 0 && updated.abs_diff(created) <= 50
            );
        let order_status = if immediate_gtx_reject {
            OrderStatus::Rejected
        } else {
            self.status.to_nautilus(treat_expired_as_canceled)
        };

        let mut report = OrderStatusReport::new(
            account_id,
            instrument_id,
            client_order_id,
            VenueOrderId::new(self.order_id.to_string()),
            Some(OrderSide::from(self.side)),
            OrderType::from(self.order_type),
            self.time_in_force.to_nautilus(),
            order_status,
            orig_qty,
            filled_qty,
            ts_accepted,
            ts_last,
            ts_init,
            None,
        );

        report.price = Some(parse_price(&self.price, price_precision, "price")?);
        report.post_only = self.is_post_only();
        report.reduce_only = self.reduce_only.unwrap_or(false);
        if immediate_gtx_reject {
            report.cancel_reason = Some(ASTER_POST_ONLY_REJECT_REASON.to_string());
        }

        if self.order_type == AsterOrderType::TrailingStopMarket {
            // Aster documents that `stopPrice` is ignored on TRAILING_STOP_MARKET orders;
            // `activatePrice` carries the trailing activation price.
            if let Some(raw) = self.activate_price.as_deref().filter(|s| !s.is_empty())
                && let Ok(activation) = parse_price(raw, price_precision, "activatePrice")
                && !activation.is_zero()
            {
                report.activation_price = Some(activation);
            }
            if let Some(raw) = self.price_rate.as_deref()
                && let Ok(pct) = parse_decimal(raw, "priceRate")
                && pct > Decimal::ZERO
            {
                report.trailing_offset = Some(pct * Decimal::from(100));
                report.trailing_offset_type = Some(TrailingOffsetType::BasisPoints);
            }
        } else if let Some(raw) = self.stop_price.as_deref().filter(|s| !s.is_empty())
            && let Ok(trigger) = parse_price(raw, price_precision, "stopPrice")
            && !trigger.is_zero()
        {
            report.trigger_price = Some(trigger);
        }

        if self.order_type.is_conditional()
            || report.trigger_price.is_some()
            || report.activation_price.is_some()
        {
            report.trigger_type = Some(parse_aster_trigger_type(self.working_type.as_deref()));
        }

        if report.filled_qty.as_decimal() > Decimal::ZERO
            && let Some(raw) = self.avg_price.as_deref()
            && let Ok(avg) = parse_decimal(raw, "avgPrice")
            && avg > Decimal::ZERO
        {
            report.avg_px = Some(avg);
        }

        Ok(report)
    }
}

/// Per-asset futures balance from `GET /fapi/v3/balance` or `GET /fapi/v3/account`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterBalance {
    /// Asset code (e.g. `USDT`, `ASTER`, `AFEE`).
    pub asset: Ustr,
    /// Wallet balance.
    #[serde(alias = "walletBalance")]
    pub balance: String,
    /// Cross-margin wallet balance.
    #[serde(default)]
    pub cross_wallet_balance: Option<String>,
    /// Unrealized PnL of cross-margin positions.
    #[serde(default)]
    pub cross_un_pnl: Option<String>,
    /// Balance available to open new positions.
    #[serde(default)]
    pub available_balance: Option<String>,
    /// Maximum withdrawable amount.
    #[serde(default)]
    pub max_withdraw_amount: Option<String>,
    /// Whether the asset can be used as margin.
    #[serde(default)]
    pub margin_available: Option<bool>,
    /// Last update time in milliseconds.
    #[serde(default, deserialize_with = "flexible_opt_i64")]
    pub update_time: Option<i64>,
}

impl AsterBalance {
    /// Returns the wallet balance as an exact [`Decimal`].
    ///
    /// # Errors
    ///
    /// Returns an error if `balance` is not a valid decimal.
    pub fn total(&self) -> anyhow::Result<Decimal> {
        parse_decimal(&self.balance, "balance")
    }

    /// Returns the spendable `availableBalance`, or `None` when omitted.
    ///
    /// # Errors
    ///
    /// Returns an error if `availableBalance` is present but not a valid decimal.
    pub fn available(&self) -> anyhow::Result<Option<Decimal>> {
        match self.available_balance.as_deref() {
            Some(raw) => parse_decimal(raw, "availableBalance").map(Some),
            None => Ok(None),
        }
    }

    /// Returns whether both wallet balance and available balance parse as zero.
    #[must_use]
    pub fn is_zero(&self) -> bool {
        matches!(
            (self.total(), self.available()),
            (Ok(total), Ok(Some(free))) if total.is_zero() && free.is_zero()
        )
    }
}

/// Full account summary from `GET /fapi/v3/account`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterAccountInfo {
    /// Total wallet balance in quote asset.
    #[serde(default)]
    pub total_wallet_balance: Option<String>,
    /// Total unrealized profit.
    #[serde(default)]
    pub total_unrealized_profit: Option<String>,
    /// Total margin balance.
    #[serde(default)]
    pub total_margin_balance: Option<String>,
    /// Total initial margin.
    #[serde(default)]
    pub total_initial_margin: Option<String>,
    /// Total maintenance margin.
    #[serde(default)]
    pub total_maint_margin: Option<String>,
    /// Available balance.
    #[serde(default)]
    pub available_balance: Option<String>,
    /// Asset-level balances.
    #[serde(default)]
    pub assets: Vec<AsterBalance>,
    /// Position summaries.
    #[serde(default)]
    pub positions: Vec<AsterAccountPosition>,
    /// Last update time in milliseconds.
    #[serde(default, deserialize_with = "flexible_opt_i64")]
    pub update_time: Option<i64>,
}

/// Position entry nested inside `GET /fapi/v3/account`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterAccountPosition {
    /// Venue symbol.
    pub symbol: Ustr,
    /// Position amount.
    #[serde(default)]
    pub position_amt: Option<String>,
    /// Entry price.
    #[serde(default)]
    pub entry_price: Option<String>,
    /// Unrealized profit.
    #[serde(default)]
    pub unrealized_profit: Option<String>,
    /// Applied leverage.
    #[serde(default)]
    pub leverage: Option<String>,
    /// Position side.
    #[serde(default)]
    pub position_side: Option<AsterPositionSide>,
    /// Initial margin.
    #[serde(default)]
    pub initial_margin: Option<String>,
    /// Maintenance margin.
    #[serde(default)]
    pub maint_margin: Option<String>,
    /// Last update time in milliseconds.
    #[serde(default, deserialize_with = "flexible_opt_i64")]
    pub update_time: Option<i64>,
}

/// Position risk entry from `GET /fapi/v3/positionRisk`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterPositionRisk {
    /// Venue symbol.
    pub symbol: Ustr,
    /// Signed position quantity (negative for short).
    pub position_amt: String,
    /// Average entry price.
    pub entry_price: String,
    /// Current mark price.
    #[serde(default)]
    pub mark_price: Option<String>,
    /// Unrealized PnL.
    #[serde(default)]
    pub un_realized_profit: Option<String>,
    /// Liquidation price.
    #[serde(default)]
    pub liquidation_price: Option<String>,
    /// Applied leverage.
    #[serde(default)]
    pub leverage: Option<String>,
    /// Margin type.
    #[serde(default)]
    pub margin_type: Option<AsterMarginType>,
    /// Position side (`BOTH` in one-way mode).
    #[serde(default)]
    pub position_side: Option<AsterPositionSide>,
    /// Notional position value.
    #[serde(default)]
    pub notional: Option<String>,
    /// Last update time in milliseconds.
    #[serde(default, deserialize_with = "flexible_opt_i64")]
    pub update_time: Option<i64>,
}

impl AsterPositionRisk {
    /// Returns the signed position quantity as an exact [`Decimal`].
    ///
    /// # Errors
    ///
    /// Returns an error if `positionAmt` is not a valid decimal.
    pub fn signed_quantity(&self) -> anyhow::Result<Decimal> {
        parse_decimal(&self.position_amt, "positionAmt")
    }
}

/// Account trade (fill) from `GET /fapi/v3/userTrades`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterUserTrade {
    /// Venue symbol.
    pub symbol: Ustr,
    /// Trade ID.
    #[serde(deserialize_with = "flexible_i64")]
    pub id: i64,
    /// Venue order ID this trade belongs to.
    #[serde(deserialize_with = "flexible_i64")]
    pub order_id: i64,
    /// Fill price.
    pub price: String,
    /// Fill quantity.
    pub qty: String,
    /// Quote quantity transacted.
    #[serde(default)]
    pub quote_qty: Option<String>,
    /// Realized PnL.
    #[serde(default)]
    pub realized_pnl: Option<String>,
    /// Trade side.
    pub side: AsterSide,
    /// Position side.
    #[serde(default)]
    pub position_side: Option<AsterPositionSide>,
    /// Whether this account provided liquidity.
    #[serde(default)]
    pub maker: bool,
    /// Whether this account was the buyer.
    #[serde(default)]
    pub buyer: bool,
    /// Commission paid.
    #[serde(default)]
    pub commission: Option<String>,
    /// Commission asset.
    #[serde(default)]
    pub commission_asset: Option<Ustr>,
    /// Trade time in milliseconds.
    #[serde(deserialize_with = "flexible_i64")]
    pub time: i64,
}

impl AsterUserTrade {
    /// Converts this trade into a Nautilus [`FillReport`].
    ///
    /// # Errors
    ///
    /// Returns an error if price, quantity, or commission cannot be parsed.
    pub fn to_fill_report(
        &self,
        account_id: AccountId,
        instrument_id: InstrumentId,
        price_precision: u8,
        size_precision: u8,
        settlement_currency: Currency,
        ts_init: UnixNanos,
    ) -> anyhow::Result<FillReport> {
        let commission_currency = match self.commission_asset {
            Some(asset) => resolve_currency(asset.as_str()),
            None => settlement_currency,
        };
        let commission_amount = match self.commission.as_deref() {
            Some(raw) => parse_decimal(raw, "commission")?,
            None => Decimal::ZERO,
        };

        Ok(FillReport::new(
            account_id,
            instrument_id,
            VenueOrderId::new(self.order_id.to_string()),
            TradeId::new(self.id.to_string()),
            OrderSide::from(self.side),
            parse_quantity(&self.qty, size_precision, "qty")?,
            parse_price(&self.price, price_precision, "price")?,
            Money::from_decimal(commission_amount, commission_currency)?,
            if self.maker {
                LiquiditySide::Maker
            } else {
                LiquiditySide::Taker
            },
            None,
            None,
            millis_to_nanos(self.time),
            ts_init,
            None,
        ))
    }
}

/// Account commission rate from `GET /fapi/v3/commissionRate`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsterCommissionRate {
    /// Venue symbol.
    pub symbol: Ustr,
    /// Maker commission rate decimal string.
    pub maker_commission_rate: String,
    /// Taker commission rate decimal string.
    pub taker_commission_rate: String,
}

impl AsterCommissionRate {
    /// Returns the maker commission rate.
    ///
    /// # Errors
    ///
    /// Returns an error if `makerCommissionRate` is not a valid decimal.
    pub fn maker_rate(&self) -> anyhow::Result<Decimal> {
        parse_decimal(&self.maker_commission_rate, "makerCommissionRate")
    }

    /// Returns the taker commission rate.
    ///
    /// # Errors
    ///
    /// Returns an error if `takerCommissionRate` is not a valid decimal.
    pub fn taker_rate(&self) -> anyhow::Result<Decimal> {
        parse_decimal(&self.taker_commission_rate, "takerCommissionRate")
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::{OrderStatus, TimeInForce},
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;

    fn fixture(raw: &str) -> Value {
        let doc: Value = serde_json::from_str(raw).expect("valid fixture JSON");
        assert!(doc.get("_source").is_some(), "fixture needs _source");
        doc.get("response").expect("fixture needs response").clone()
    }

    const ORDER: &str = include_str!("../../test_data/http_order.json");
    const OPEN_ORDERS: &str = include_str!("../../test_data/http_open_orders.json");
    const CANCEL_ORDER: &str = include_str!("../../test_data/http_cancel_order.json");
    const BALANCE: &str = include_str!("../../test_data/http_balance.json");
    const BALANCE_TESTNET: &str =
        include_str!("../../test_data/http_balance_testnet_unknown_assets.json");
    const POSITION_RISK: &str = include_str!("../../test_data/http_position_risk.json");
    const POSITION_RISK_CLOSED: &str =
        include_str!("../../test_data/http_position_risk_closed_testnet.json");
    const USER_TRADES: &str = include_str!("../../test_data/http_user_trades.json");
    const COMMISSION_RATE: &str = include_str!("../../test_data/http_commission_rate.json");
    const CANCEL_ALL: &str = include_str!("../../test_data/http_cancel_all_orders.json");

    fn account_id() -> AccountId {
        AccountId::from("ASTER-001")
    }

    fn instrument_id() -> InstrumentId {
        InstrumentId::from("BTCUSDT-PERP.ASTER")
    }

    #[rstest]
    fn test_all_preserved_http_fixtures_deserialize() {
        let order: AsterOrder = serde_json::from_value(fixture(ORDER)).unwrap();
        assert_eq!(order.order_id, 1_917_641);
        assert_eq!(order.status, AsterOrderStatus::New);

        let open_orders: Vec<AsterOrder> = serde_json::from_value(fixture(OPEN_ORDERS)).unwrap();
        assert_eq!(open_orders.len(), 1);

        let cancel: AsterOrder = serde_json::from_value(fixture(CANCEL_ORDER)).unwrap();
        assert_eq!(cancel.order_id, 417_663_664);
        assert_eq!(cancel.update_time, Some(1_776_318_949_284));
        assert_eq!(cancel.status, AsterOrderStatus::Canceled);

        let balances: Vec<AsterBalance> = serde_json::from_value(fixture(BALANCE)).unwrap();
        assert_eq!(balances[0].asset.as_str(), "USDT");
        assert_eq!(balances[0].update_time, Some(1_776_802_344_230));

        let testnet_balances: Vec<AsterBalance> =
            serde_json::from_value(fixture(BALANCE_TESTNET)).unwrap();
        let codes: Vec<&str> = testnet_balances.iter().map(|b| b.asset.as_str()).collect();
        assert_eq!(codes, vec!["USDT", "BTC", "ASTER", "AFEE"]);

        let positions: Vec<AsterPositionRisk> =
            serde_json::from_value(fixture(POSITION_RISK)).unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].margin_type, Some(AsterMarginType::Isolated));

        let closed_positions: Vec<AsterPositionRisk> =
            serde_json::from_value(fixture(POSITION_RISK_CLOSED)).unwrap();
        assert!(closed_positions.is_empty());

        let trades: Vec<AsterUserTrade> = serde_json::from_value(fixture(USER_TRADES)).unwrap();
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].id, 698_759);

        let rate: AsterCommissionRate = serde_json::from_value(fixture(COMMISSION_RATE)).unwrap();
        assert_eq!(rate.maker_rate().unwrap().to_string(), "0.000100");
        assert_eq!(rate.taker_rate().unwrap().to_string(), "0.000350");

        let cancel_all: AsterCancelAllOrdersResponse =
            serde_json::from_value(fixture(CANCEL_ALL)).unwrap();
        assert!(cancel_all.is_success());
    }

    #[rstest]
    fn test_order_and_trade_report_conversions() {
        let mut order: AsterOrder = serde_json::from_value(fixture(ORDER)).unwrap();
        order.time_in_force = AsterTimeInForce::Gtx;

        let report = order
            .to_order_status_report(
                account_id(),
                instrument_id(),
                2,
                3,
                true,
                UnixNanos::from(42),
            )
            .unwrap();

        assert!(report.post_only);
        assert_eq!(report.time_in_force, TimeInForce::Gtc);
        assert_eq!(report.order_status, OrderStatus::Accepted);
        assert_eq!(report.quantity, Quantity::from("0.400"));

        let trades: Vec<AsterUserTrade> = serde_json::from_value(fixture(USER_TRADES)).unwrap();
        let fill = trades[0]
            .to_fill_report(
                account_id(),
                instrument_id(),
                2,
                3,
                Currency::USDT(),
                UnixNanos::default(),
            )
            .unwrap();
        assert_eq!(fill.trade_id, TradeId::from("698759"));
        assert_eq!(fill.last_px, Price::from("7819.01"));
        assert_eq!(fill.last_qty, Quantity::from("0.002"));
        assert_eq!(fill.liquidity_side, LiquiditySide::Taker);
    }

    #[rstest]
    fn test_kline_deserialization() {
        let raw = r#"[1700000000000,"35000.1","35100.2","34900.0","35050.5","123.45",1700000059999,"4321000.0",42,"60.0","2100000.0","0"]"#;
        let kline: AsterKline = serde_json::from_str(raw).unwrap();
        assert_eq!(kline.open_time, 1_700_000_000_000);
        assert_eq!(kline.close_time, 1_700_000_059_999);
        assert_eq!(kline.open, "35000.1");
        assert_eq!(kline.close, "35050.5");
        assert_eq!(kline.num_trades, 42);
    }

    #[rstest]
    fn test_trailing_stop_open_order_populates_trigger_and_trailing_fields() {
        use nautilus_model::enums::TriggerType;

        let orders: Vec<AsterOrder> = serde_json::from_value(fixture(OPEN_ORDERS)).unwrap();
        assert_eq!(orders.len(), 1);
        let report = orders[0]
            .to_order_status_report(
                account_id(),
                instrument_id(),
                2,
                3,
                true,
                UnixNanos::default(),
            )
            .unwrap();
        assert_eq!(report.order_type, OrderType::TrailingStopMarket);
        assert_eq!(report.trigger_type, Some(TriggerType::LastPrice));
        assert_eq!(report.trigger_price, None);
        assert_eq!(report.activation_price, Some(Price::from("9020.00")));
        assert_eq!(
            report.trailing_offset_type,
            Some(TrailingOffsetType::BasisPoints)
        );
        assert_eq!(report.trailing_offset, Some(Decimal::from(30)));
    }

    #[rstest]
    fn test_crossed_gtx_rest_order_maps_to_post_only_rejection() {
        // Sanitized mainnet GET /fapi/v3/order response for a crossed LIMIT GTX BUY order.
        let crossed_raw = r#"{
            "orderId": 3253013199,
            "symbol": "DOGEUSDT",
            "status": "EXPIRED",
            "clientOrderId": "qa-crossed-gtx-001",
            "price": "0.092000",
            "avgPrice": "0.000000",
            "origQty": "130",
            "executedQty": "0",
            "cumQuote": "0",
            "timeInForce": "GTX",
            "type": "LIMIT",
            "reduceOnly": false,
            "side": "BUY",
            "positionSide": "BOTH",
            "stopPrice": "0",
            "workingType": "CONTRACT_PRICE",
            "origType": "LIMIT",
            "time": 1797159344568,
            "updateTime": 1797159344550
        }"#;
        let crossed: AsterOrder = serde_json::from_str(crossed_raw).unwrap();
        let doge_id = InstrumentId::from("DOGEUSDT-PERP.ASTER");

        for treat_expired_as_canceled in [true, false] {
            let report = crossed
                .to_order_status_report(
                    account_id(),
                    doge_id,
                    6,
                    0,
                    treat_expired_as_canceled,
                    UnixNanos::from(100),
                )
                .unwrap();
            assert_eq!(report.order_status, OrderStatus::Rejected);
            assert!(report.post_only);
            assert_eq!(
                report.cancel_reason.as_deref(),
                Some(ASTER_POST_ONLY_REJECT_REASON)
            );
        }

        // Negative cases must NOT be misclassified as post-only rejections.
        let mut rpi = crossed.clone();
        rpi.time_in_force = AsterTimeInForce::Rpi;
        let rpi_report = rpi
            .to_order_status_report(account_id(), doge_id, 6, 0, true, UnixNanos::from(100))
            .unwrap();
        assert_eq!(rpi_report.order_status, OrderStatus::Canceled);
        assert_eq!(rpi_report.cancel_reason, None);

        let mut stp = crossed.clone();
        stp.status = AsterOrderStatus::ExpiredInMatch;
        let stp_report = stp
            .to_order_status_report(account_id(), doge_id, 6, 0, true, UnixNanos::from(100))
            .unwrap();
        assert_eq!(stp_report.order_status, OrderStatus::Canceled);
        assert_eq!(stp_report.cancel_reason, None);

        let mut partial = crossed.clone();
        partial.executed_qty = "10".to_string();
        let partial_report = partial
            .to_order_status_report(account_id(), doge_id, 6, 0, true, UnixNanos::from(100))
            .unwrap();
        assert_eq!(partial_report.order_status, OrderStatus::Canceled);
        assert_eq!(partial_report.cancel_reason, None);

        // Sub-precision non-zero executedQty must NOT round to zero and pass as post-only reject.
        let mut sub_prec_partial = crossed.clone();
        sub_prec_partial.executed_qty = "0.0004".to_string();
        let sub_prec_report = sub_prec_partial
            .to_order_status_report(account_id(), doge_id, 6, 3, true, UnixNanos::from(100))
            .unwrap();
        assert_eq!(sub_prec_report.order_status, OrderStatus::Canceled);
        assert_eq!(sub_prec_report.cancel_reason, None);

        let mut later = crossed.clone();
        later.update_time = Some(1_797_159_344_568 + 500);
        let later_report = later
            .to_order_status_report(account_id(), doge_id, 6, 0, true, UnixNanos::from(100))
            .unwrap();
        assert_eq!(later_report.order_status, OrderStatus::Canceled);
        assert_eq!(later_report.cancel_reason, None);

        // updateTime more than 50ms BEFORE creation must NOT pass as same-tick rejection.
        let mut much_earlier = crossed.clone();
        much_earlier.update_time = Some(1_797_159_344_568 - 500);
        let much_earlier_report = much_earlier
            .to_order_status_report(account_id(), doge_id, 6, 0, true, UnixNanos::from(100))
            .unwrap();
        assert_eq!(much_earlier_report.order_status, OrderStatus::Canceled);
        assert_eq!(much_earlier_report.cancel_reason, None);

        let mut no_time = crossed.clone();
        no_time.time = None;
        let no_time_report = no_time
            .to_order_status_report(account_id(), doge_id, 6, 0, true, UnixNanos::from(100))
            .unwrap();
        assert_eq!(no_time_report.order_status, OrderStatus::Canceled);
        assert_eq!(no_time_report.cancel_reason, None);

        let mut ioc = crossed;
        ioc.time_in_force = AsterTimeInForce::Ioc;
        let ioc_report = ioc
            .to_order_status_report(account_id(), doge_id, 6, 0, false, UnixNanos::from(100))
            .unwrap();
        assert_eq!(ioc_report.order_status, OrderStatus::Expired);
        assert_eq!(ioc_report.cancel_reason, None);
    }
}
