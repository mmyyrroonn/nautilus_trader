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

//! Aster public market-data and private user-data WebSocket message models.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use ustr::Ustr;

use crate::common::{
    enums::{
        AsterExecutionType, AsterMarginType, AsterOrderStatus, AsterOrderType, AsterPositionSide,
        AsterSide, AsterTimeInForce,
    },
    parse::{flexible_i64, flexible_u64},
};

/// JSON subscribe/unsubscribe control request sent over Aster market streams.
#[derive(Clone, Debug, Serialize)]
pub struct AsterWsControlRequest {
    /// `"SUBSCRIBE"` or `"UNSUBSCRIBE"`.
    pub method: &'static str,
    /// Stream names (e.g. `["btcusdt@bookTicker"]`).
    pub params: Vec<String>,
    /// Client-assigned request ID.
    pub id: u64,
}

/// Decoded public market-data WebSocket message.
#[derive(Clone, Debug)]
pub enum AsterMarketWsMessage {
    /// Best bid/ask book ticker update (`<symbol>@bookTicker`).
    BookTicker(AsterBookTickerMsg),
    /// Aggregate trade update (`<symbol>@aggTrade`).
    AggTrade(AsterAggTradeMsg),
    /// Incremental order book depth diff (`<symbol>@depth@100ms`).
    DepthUpdate(AsterDepthUpdateMsg),
    /// Mark price / index price / funding rate update (`<symbol>@markPrice@1s`).
    MarkPrice(AsterMarkPriceMsg),
    /// Kline / candlestick update (`<symbol>@kline_<interval>`).
    Kline(AsterKlineMsg),
    /// Transport reconnected; subscribers must re-sync books.
    Reconnected,
    /// Server-side error frame.
    Error { code: i64, msg: String },
}

/// Decoded private user-data WebSocket message.
#[derive(Clone, Debug)]
pub enum AsterUserWsMessage {
    /// Order / trade execution update (`ORDER_TRADE_UPDATE`).
    OrderUpdate(Box<AsterOrderUpdateMsg>),
    /// Account balance / position update (`ACCOUNT_UPDATE`).
    AccountUpdate(AsterAccountUpdateMsg),
    /// Margin call warning (`MARGIN_CALL`).
    MarginCall(AsterMarginCallMsg),
    /// Account configuration change (`ACCOUNT_CONFIG_UPDATE`).
    AccountConfigUpdate,
    /// Listen key expired (`listenKeyExpired`); caller must reconnect with a fresh key.
    ListenKeyExpired,
    /// Server-side error frame.
    Error { code: i64, msg: String },
}

/// Book ticker WebSocket payload (`bookTicker`).
#[derive(Clone, Debug, Deserialize)]
pub struct AsterBookTickerMsg {
    /// Update ID.
    #[serde(rename = "u", deserialize_with = "flexible_u64")]
    pub update_id: u64,
    /// Event time in milliseconds.
    #[serde(rename = "E", default, deserialize_with = "flexible_i64")]
    pub event_time: i64,
    /// Transaction time in milliseconds.
    #[serde(rename = "T", default, deserialize_with = "flexible_i64")]
    pub transaction_time: i64,
    /// Venue symbol.
    #[serde(rename = "s")]
    pub symbol: Ustr,
    /// Best bid price.
    #[serde(rename = "b")]
    pub best_bid_price: String,
    /// Best bid quantity.
    #[serde(rename = "B")]
    pub best_bid_qty: String,
    /// Best ask price.
    #[serde(rename = "a")]
    pub best_ask_price: String,
    /// Best ask quantity.
    #[serde(rename = "A")]
    pub best_ask_qty: String,
}

/// Aggregate trade WebSocket payload (`aggTrade`).
#[derive(Clone, Debug, Deserialize)]
pub struct AsterAggTradeMsg {
    /// Event time in milliseconds.
    #[serde(rename = "E", default, deserialize_with = "flexible_i64")]
    pub event_time: i64,
    /// Venue symbol.
    #[serde(rename = "s")]
    pub symbol: Ustr,
    /// Aggregate trade ID.
    #[serde(rename = "a", deserialize_with = "flexible_u64")]
    pub agg_trade_id: u64,
    /// Trade price.
    #[serde(rename = "p")]
    pub price: String,
    /// Trade quantity.
    #[serde(rename = "q")]
    pub quantity: String,
    /// Trade timestamp in milliseconds.
    #[serde(rename = "T", deserialize_with = "flexible_i64")]
    pub trade_time: i64,
    /// Whether the buyer was the market maker.
    #[serde(rename = "m")]
    pub is_buyer_maker: bool,
}

/// Incremental depth diff WebSocket payload (`depthUpdate`).
#[derive(Clone, Debug, Deserialize)]
pub struct AsterDepthUpdateMsg {
    /// Event time in milliseconds.
    #[serde(rename = "E", default, deserialize_with = "flexible_i64")]
    pub event_time: i64,
    /// Transaction time in milliseconds.
    #[serde(rename = "T", default, deserialize_with = "flexible_i64")]
    pub transaction_time: i64,
    /// Venue symbol.
    #[serde(rename = "s")]
    pub symbol: Ustr,
    /// First update ID (`U`).
    #[serde(rename = "U", deserialize_with = "flexible_u64")]
    pub first_update_id: u64,
    /// Final update ID (`u`).
    #[serde(rename = "u", deserialize_with = "flexible_u64")]
    pub final_update_id: u64,
    /// Previous final update ID (`pu`).
    #[serde(rename = "pu", deserialize_with = "flexible_u64")]
    pub prev_final_update_id: u64,
    /// Bid updates `[price, qty]`.
    #[serde(rename = "b", default)]
    pub bids: Vec<[String; 2]>,
    /// Ask updates `[price, qty]`.
    #[serde(rename = "a", default)]
    pub asks: Vec<[String; 2]>,
}

/// Mark price WebSocket payload (`markPriceUpdate`).
#[derive(Clone, Debug, Deserialize)]
pub struct AsterMarkPriceMsg {
    /// Event time in milliseconds.
    #[serde(rename = "E", deserialize_with = "flexible_i64")]
    pub event_time: i64,
    /// Venue symbol.
    #[serde(rename = "s")]
    pub symbol: Ustr,
    /// Mark price.
    #[serde(rename = "p")]
    pub mark_price: String,
    /// Index price.
    #[serde(rename = "i")]
    pub index_price: String,
    /// Estimated settle price.
    #[serde(rename = "P", default)]
    pub estimated_settle_price: Option<String>,
    /// Funding rate.
    #[serde(rename = "r")]
    pub funding_rate: String,
    /// Next funding timestamp in milliseconds.
    #[serde(rename = "T", default, deserialize_with = "flexible_i64")]
    pub next_funding_time: i64,
}

/// Kline WebSocket payload (`kline`).
#[derive(Clone, Debug, Deserialize)]
pub struct AsterKlineMsg {
    /// Event time in milliseconds.
    #[serde(rename = "E", deserialize_with = "flexible_i64")]
    pub event_time: i64,
    /// Venue symbol.
    #[serde(rename = "s")]
    pub symbol: Ustr,
    /// Nested candlestick fields.
    #[serde(rename = "k")]
    pub kline: AsterKlineData,
}

/// Nested candlestick data inside [`AsterKlineMsg`].
#[derive(Clone, Debug, Deserialize)]
pub struct AsterKlineData {
    /// Kline start time in milliseconds.
    #[serde(rename = "t", deserialize_with = "flexible_i64")]
    pub start_time: i64,
    /// Kline close time in milliseconds.
    #[serde(rename = "T", deserialize_with = "flexible_i64")]
    pub close_time: i64,
    /// Interval string (`1m`, `5m`, ...).
    #[serde(rename = "i")]
    pub interval: String,
    /// Open price.
    #[serde(rename = "o")]
    pub open: String,
    /// Close price.
    #[serde(rename = "c")]
    pub close: String,
    /// High price.
    #[serde(rename = "h")]
    pub high: String,
    /// Low price.
    #[serde(rename = "l")]
    pub low: String,
    /// Base asset volume.
    #[serde(rename = "v")]
    pub volume: String,
    /// Whether this kline is closed.
    #[serde(rename = "x")]
    pub is_closed: bool,
}

/// Private user-data order/trade update (`ORDER_TRADE_UPDATE`).
#[derive(Clone, Debug, Deserialize)]
pub struct AsterOrderUpdateMsg {
    /// Event time in milliseconds.
    #[serde(rename = "E", deserialize_with = "flexible_i64")]
    pub event_time: i64,
    /// Transaction time in milliseconds.
    #[serde(rename = "T", default, deserialize_with = "flexible_i64")]
    pub transaction_time: i64,
    /// Order execution fields.
    #[serde(rename = "o")]
    pub order: AsterOrderUpdateData,
}

/// Nested order payload inside [`AsterOrderUpdateMsg`].
#[derive(Clone, Debug, Deserialize)]
pub struct AsterOrderUpdateData {
    /// Venue symbol.
    #[serde(rename = "s")]
    pub symbol: Ustr,
    /// Client order ID.
    #[serde(rename = "c", default)]
    pub client_order_id: String,
    /// Order side.
    #[serde(rename = "S")]
    pub side: AsterSide,
    /// Order type.
    #[serde(rename = "o")]
    pub order_type: AsterOrderType,
    /// Time in force.
    #[serde(rename = "f")]
    pub time_in_force: AsterTimeInForce,
    /// Original order quantity.
    #[serde(rename = "q")]
    pub original_qty: String,
    /// Original order price.
    #[serde(rename = "p")]
    pub original_price: String,
    /// Average fill price.
    #[serde(rename = "ap", default)]
    pub average_price: String,
    /// Stop/trigger price.
    #[serde(rename = "sp", default)]
    pub stop_price: String,
    /// Execution type (`NEW`, `CANCELED`, `TRADE`, `EXPIRED`, ...).
    #[serde(rename = "x")]
    pub execution_type: AsterExecutionType,
    /// Current order status (`NEW`, `PARTIALLY_FILLED`, `FILLED`, `CANCELED`, ...).
    #[serde(rename = "X")]
    pub order_status: AsterOrderStatus,
    /// Venue order ID.
    #[serde(rename = "i", deserialize_with = "flexible_i64")]
    pub order_id: i64,
    /// Last filled quantity (`"0"` if no fill on this event).
    #[serde(rename = "l", default)]
    pub last_filled_qty: String,
    /// Cumulative filled quantity.
    #[serde(rename = "z", default)]
    pub cumulative_filled_qty: String,
    /// Last filled price.
    #[serde(rename = "L", default)]
    pub last_filled_price: String,
    /// Commission asset.
    #[serde(rename = "N", default)]
    pub commission_asset: Option<Ustr>,
    /// Commission amount.
    #[serde(rename = "n", default)]
    pub commission: Option<String>,
    /// Trade time in milliseconds.
    #[serde(rename = "T", default, deserialize_with = "flexible_i64")]
    pub trade_time: i64,
    /// Trade ID.
    #[serde(rename = "t", default, deserialize_with = "flexible_i64")]
    pub trade_id: i64,
    /// Whether this fill was maker liquidity.
    #[serde(rename = "m", default)]
    pub is_maker: bool,
    /// Whether the order is reduce-only.
    #[serde(rename = "R", default)]
    pub is_reduce_only: bool,
    /// Position side.
    #[serde(rename = "ps", default)]
    pub position_side: Option<AsterPositionSide>,
    /// Stop working type (`CONTRACT_PRICE` or `MARK_PRICE`).
    #[serde(rename = "wt", default)]
    pub working_type: Option<String>,
    /// Activation price for `TRAILING_STOP_MARKET` orders.
    #[serde(rename = "AP", default)]
    pub activate_price: Option<String>,
    /// Callback rate in percent for `TRAILING_STOP_MARKET` orders.
    #[serde(rename = "cr", default)]
    pub callback_rate: Option<String>,
}

/// Private user-data account update (`ACCOUNT_UPDATE`).
#[derive(Clone, Debug, Deserialize)]
pub struct AsterAccountUpdateMsg {
    /// Event time in milliseconds.
    #[serde(rename = "E", deserialize_with = "flexible_i64")]
    pub event_time: i64,
    /// Transaction time in milliseconds.
    #[serde(rename = "T", default, deserialize_with = "flexible_i64")]
    pub transaction_time: i64,
    /// Nested balance/position payload.
    #[serde(rename = "a")]
    pub account: AsterAccountUpdateData,
}

/// Nested payload inside [`AsterAccountUpdateMsg`].
#[derive(Clone, Debug, Deserialize)]
pub struct AsterAccountUpdateData {
    /// Event reason (`ORDER`, `DEPOSIT`, `WITHDRAW`, `FUNDING_FEE`, ...).
    #[serde(rename = "m", default)]
    pub reason: String,
    /// Updated balance rows.
    #[serde(rename = "B", default)]
    pub balances: Vec<AsterWsBalanceUpdate>,
    /// Updated position rows.
    #[serde(rename = "P", default)]
    pub positions: Vec<AsterWsPositionUpdate>,
}

/// Single balance row inside `ACCOUNT_UPDATE`.
#[derive(Clone, Debug, Deserialize)]
pub struct AsterWsBalanceUpdate {
    /// Asset code.
    #[serde(rename = "a")]
    pub asset: Ustr,
    /// Wallet balance.
    #[serde(rename = "wb")]
    pub wallet_balance: String,
    /// Cross wallet balance (NOT available balance).
    #[serde(rename = "cw", default)]
    pub cross_wallet_balance: Option<String>,
    /// Balance change excluding PnL and commission.
    #[serde(rename = "bc", default)]
    pub balance_change: Option<String>,
}

impl AsterWsBalanceUpdate {
    /// Parses `wallet_balance` as an exact [`Decimal`].
    ///
    /// # Errors
    ///
    /// Returns an error if `wallet_balance` is not a valid decimal.
    pub fn parsed_wallet_balance(&self) -> anyhow::Result<Decimal> {
        crate::common::parse::parse_decimal(&self.wallet_balance, "wb")
    }
}

/// Single position row inside `ACCOUNT_UPDATE`.
#[derive(Clone, Debug, Deserialize)]
pub struct AsterWsPositionUpdate {
    /// Venue symbol.
    #[serde(rename = "s")]
    pub symbol: Ustr,
    /// Signed position quantity.
    #[serde(rename = "pa")]
    pub position_amount: String,
    /// Entry price.
    #[serde(rename = "ep", default)]
    pub entry_price: String,
    /// Unrealized PnL.
    #[serde(rename = "up", default)]
    pub unrealized_pnl: String,
    /// Margin type.
    #[serde(rename = "mt", default)]
    pub margin_type: Option<AsterMarginType>,
    /// Position side.
    #[serde(rename = "ps", default)]
    pub position_side: Option<AsterPositionSide>,
}

/// Margin call warning (`MARGIN_CALL`).
#[derive(Clone, Debug, Deserialize)]
pub struct AsterMarginCallMsg {
    /// Cross wallet balance.
    #[serde(rename = "cw", default)]
    pub cross_wallet_balance: String,
    /// Positions at risk.
    #[serde(rename = "p", default)]
    pub positions: Vec<Value>,
}

/// Decodes a raw JSON text payload from an Aster public market WebSocket stream.
///
/// Unwraps combined `{stream, data}` envelopes automatically and returns `Ok(None)` for control
/// acknowledgements (`{"result": null, "id": ...}`) or unrecognised informational frames.
///
/// # Errors
///
/// Returns an error if the frame is malformed JSON or a recognised event fails deserialization.
pub fn decode_market_ws_frame(raw: &str) -> Result<Option<AsterMarketWsMessage>, String> {
    let value: Value = serde_json::from_str(raw).map_err(|e| format!("invalid JSON: {e}"))?;
    let payload = value.get("data").unwrap_or(&value);

    // Control ack: `{"result": null, "id": 1}`
    if payload.get("result").is_some() && payload.get("e").is_none() {
        return Ok(None);
    }

    if let Some(code) = payload.get("code").and_then(Value::as_i64) {
        let msg = payload
            .get("msg")
            .and_then(Value::as_str)
            .unwrap_or("unknown error")
            .to_string();
        return Ok(Some(AsterMarketWsMessage::Error { code, msg }));
    }

    let Some(event_type) = payload.get("e").and_then(Value::as_str) else {
        // Some bookTicker payloads omit `"e"` and carry `"u","s","b","B","a","A"`.
        if payload.get("b").is_some()
            && payload.get("a").is_some()
            && payload.get("s").is_some()
            && payload.get("u").is_some()
        {
            let msg: AsterBookTickerMsg =
                serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
            return Ok(Some(AsterMarketWsMessage::BookTicker(msg)));
        }
        return Ok(None);
    };

    match event_type {
        "bookTicker" => {
            let msg: AsterBookTickerMsg =
                serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
            Ok(Some(AsterMarketWsMessage::BookTicker(msg)))
        }
        "aggTrade" => {
            let msg: AsterAggTradeMsg =
                serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
            Ok(Some(AsterMarketWsMessage::AggTrade(msg)))
        }
        "depthUpdate" => {
            let msg: AsterDepthUpdateMsg =
                serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
            Ok(Some(AsterMarketWsMessage::DepthUpdate(msg)))
        }
        "markPriceUpdate" => {
            let msg: AsterMarkPriceMsg =
                serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
            Ok(Some(AsterMarketWsMessage::MarkPrice(msg)))
        }
        "kline" => {
            let msg: AsterKlineMsg =
                serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
            Ok(Some(AsterMarketWsMessage::Kline(msg)))
        }
        _ => Ok(None),
    }
}

/// Decodes a raw JSON text payload from an Aster private User Data WebSocket stream.
///
/// # Errors
///
/// Returns an error if the frame is malformed JSON or a recognised event fails deserialization.
pub fn decode_user_ws_frame(raw: &str) -> Result<Option<AsterUserWsMessage>, String> {
    let value: Value = serde_json::from_str(raw).map_err(|e| format!("invalid JSON: {e}"))?;
    let payload = value.get("data").unwrap_or(&value);

    if let Some(code) = payload.get("code").and_then(Value::as_i64) {
        let msg = payload
            .get("msg")
            .and_then(Value::as_str)
            .unwrap_or("unknown error")
            .to_string();
        return Ok(Some(AsterUserWsMessage::Error { code, msg }));
    }

    let Some(event_type) = payload.get("e").and_then(Value::as_str) else {
        return Ok(None);
    };

    match event_type {
        "ORDER_TRADE_UPDATE" => {
            let msg: AsterOrderUpdateMsg =
                serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
            Ok(Some(AsterUserWsMessage::OrderUpdate(Box::new(msg))))
        }
        "ACCOUNT_UPDATE" => {
            let msg: AsterAccountUpdateMsg =
                serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
            Ok(Some(AsterUserWsMessage::AccountUpdate(msg)))
        }
        "MARGIN_CALL" => {
            let msg: AsterMarginCallMsg =
                serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
            Ok(Some(AsterUserWsMessage::MarginCall(msg)))
        }
        "ACCOUNT_CONFIG_UPDATE" => Ok(Some(AsterUserWsMessage::AccountConfigUpdate)),
        "listenKeyExpired" => Ok(Some(AsterUserWsMessage::ListenKeyExpired)),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_decode_public_ws_frames() {
        let ack = r#"{"result":null,"id":1}"#;
        assert!(decode_market_ws_frame(ack).unwrap().is_none());

        let ticker = r#"{"e":"bookTicker","u":12345,"E":1700000000100,"T":1700000000099,"s":"BTCUSDT","b":"50000.10","B":"1.500","a":"50000.20","A":"2.000"}"#;
        assert!(matches!(
            decode_market_ws_frame(ticker).unwrap(),
            Some(AsterMarketWsMessage::BookTicker(m)) if m.symbol.as_str() == "BTCUSDT" && m.update_id == 12345
        ));

        let combined_depth = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000000200,"T":1700000000199,"s":"BTCUSDT","U":100,"u":105,"pu":99,"b":[["50000.10","1.000"]],"a":[["50000.20","0.000"]]}}"#;
        assert!(matches!(
            decode_market_ws_frame(combined_depth).unwrap(),
            Some(AsterMarketWsMessage::DepthUpdate(m)) if m.first_update_id == 100 && m.final_update_id == 105 && m.prev_final_update_id == 99
        ));
    }

    #[rstest]
    fn test_decode_user_ws_frames() {
        let expired = r#"{"e":"listenKeyExpired","E":1700000000000}"#;
        assert!(matches!(
            decode_user_ws_frame(expired).unwrap(),
            Some(AsterUserWsMessage::ListenKeyExpired)
        ));

        let order_update = r#"{"e":"ORDER_TRADE_UPDATE","E":1700000000500,"T":1700000000499,"o":{"s":"BTCUSDT","c":"O-1","S":"BUY","o":"LIMIT","f":"GTX","q":"0.010","p":"50000.00","ap":"0","sp":"0","x":"NEW","X":"NEW","i":"999001","l":"0","z":"0","L":"0","T":1700000000499,"t":0,"m":true,"R":false}}"#;
        assert!(matches!(
            decode_user_ws_frame(order_update).unwrap(),
            Some(AsterUserWsMessage::OrderUpdate(m)) if m.order.order_id == 999_001 && m.order.time_in_force == AsterTimeInForce::Gtx
        ));
    }
}
