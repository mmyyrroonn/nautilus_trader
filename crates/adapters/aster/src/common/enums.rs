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

//! Enumerations for the Aster adapter.

use std::fmt::Display;

use nautilus_model::{
    data::BarSpecification,
    enums::{
        BarAggregation, OrderSide, OrderStatus, OrderType, PriceType, TimeInForce, TriggerType,
    },
};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, Display as StrumDisplay, EnumString};

/// EIP-712 chain ID for the Aster mainnet signing domain.
pub const ASTER_MAINNET_CHAIN_ID: u64 = 1666;

/// EIP-712 chain ID for the Aster testnet signing domain.
pub const ASTER_TESTNET_CHAIN_ID: u64 = 714;

/// Aster environment type.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass_enum(module = "nautilus_trader.adapters.aster")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        module = "nautilus_trader.adapters.aster",
        eq,
        from_py_object,
        rename_all = "SCREAMING_SNAKE_CASE"
    )
)]
pub enum AsterEnvironment {
    /// Live exchange environment.
    #[default]
    Mainnet,
    /// Testnet environment.
    Testnet,
}

impl AsterEnvironment {
    /// Returns true if this is the testnet environment.
    #[must_use]
    pub const fn is_testnet(self) -> bool {
        matches!(self, Self::Testnet)
    }

    /// Returns the EIP-712 chain ID used when signing Futures V3 requests.
    #[must_use]
    pub const fn chain_id(self) -> u64 {
        match self {
            Self::Mainnet => ASTER_MAINNET_CHAIN_ID,
            Self::Testnet => ASTER_TESTNET_CHAIN_ID,
        }
    }
}

impl Display for AsterEnvironment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Mainnet => write!(f, "Mainnet"),
            Self::Testnet => write!(f, "Testnet"),
        }
    }
}

/// Aster contract trading status from `exchangeInfo`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AsterTradingStatus {
    /// Trading active.
    Trading,
    /// Pending trading.
    PendingTrading,
    /// Pre-delivering.
    PreDelivering,
    /// Delivering.
    Delivering,
    /// Delivered.
    Delivered,
    /// Pre-settle.
    PreSettle,
    /// Settling.
    Settling,
    /// Close / halted.
    Close,
    /// Break / maintenance.
    Break,
    /// Unrecognised status.
    #[default]
    #[serde(other)]
    Unknown,
}

/// Aster order side.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AsterSide {
    Buy,
    Sell,
}

impl From<AsterSide> for OrderSide {
    fn from(side: AsterSide) -> Self {
        match side {
            AsterSide::Buy => Self::Buy,
            AsterSide::Sell => Self::Sell,
        }
    }
}

/// Aster futures order type.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AsterOrderType {
    Limit,
    Market,
    Stop,
    StopMarket,
    TakeProfit,
    TakeProfitMarket,
    TrailingStopMarket,
    Liquidation,
    Adl,
    #[default]
    #[serde(other)]
    Unknown,
}

impl From<AsterOrderType> for OrderType {
    fn from(order_type: AsterOrderType) -> Self {
        match order_type {
            AsterOrderType::Limit => Self::Limit,
            AsterOrderType::Market | AsterOrderType::Liquidation | AsterOrderType::Adl => {
                Self::Market
            }
            AsterOrderType::Stop => Self::StopLimit,
            AsterOrderType::StopMarket => Self::StopMarket,
            AsterOrderType::TakeProfit => Self::LimitIfTouched,
            AsterOrderType::TakeProfitMarket => Self::MarketIfTouched,
            AsterOrderType::TrailingStopMarket => Self::TrailingStopMarket,
            AsterOrderType::Unknown => Self::Market,
        }
    }
}

/// Aster time-in-force values.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AsterTimeInForce {
    #[default]
    Gtc,
    Ioc,
    Fok,
    Gtx,
    Gtd,
    Rpi,
    #[serde(other)]
    Unknown,
}

impl AsterTimeInForce {
    /// Returns whether this time-in-force represents a post-only order.
    #[must_use]
    pub const fn is_post_only(self) -> bool {
        matches!(self, Self::Gtx | Self::Rpi)
    }

    /// Maps Aster time-in-force onto Nautilus [`TimeInForce`].
    #[must_use]
    pub const fn to_nautilus(self) -> TimeInForce {
        match self {
            Self::Ioc => TimeInForce::Ioc,
            Self::Fok => TimeInForce::Fok,
            Self::Gtd => TimeInForce::Gtd,
            Self::Gtc | Self::Gtx | Self::Rpi | Self::Unknown => TimeInForce::Gtc,
        }
    }
}

/// Aster order lifecycle status.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AsterOrderStatus {
    New,
    PartiallyFilled,
    Filled,
    Canceled,
    PendingCancel,
    Rejected,
    Expired,
    ExpiredInMatch,
    NewInsurance,
    NewAdl,
    #[default]
    #[serde(other)]
    Unknown,
}

impl AsterOrderStatus {
    /// Maps Aster order status onto Nautilus [`OrderStatus`].
    ///
    /// `NEW_ADL` and `NEW_INSURANCE` are terminal venue liquidations and map to `Filled`.
    /// Unrecognised statuses map to `Initialized` so they are never falsely treated as working.
    #[must_use]
    pub const fn to_nautilus(self, treat_expired_as_canceled: bool) -> OrderStatus {
        match self {
            Self::New => OrderStatus::Accepted,
            Self::PartiallyFilled => OrderStatus::PartiallyFilled,
            Self::Filled | Self::NewInsurance | Self::NewAdl => OrderStatus::Filled,
            Self::Canceled => OrderStatus::Canceled,
            Self::PendingCancel => OrderStatus::PendingCancel,
            Self::Rejected => OrderStatus::Rejected,
            Self::Expired | Self::ExpiredInMatch => {
                if treat_expired_as_canceled {
                    OrderStatus::Canceled
                } else {
                    OrderStatus::Expired
                }
            }
            Self::Unknown => OrderStatus::Initialized,
        }
    }

    /// Returns whether this status is terminal (order is no longer resting on the book).
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Filled
                | Self::Canceled
                | Self::Rejected
                | Self::Expired
                | Self::ExpiredInMatch
                | Self::NewInsurance
                | Self::NewAdl
        )
    }
}

/// Aster position side.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AsterPositionSide {
    #[default]
    Both,
    Long,
    Short,
    #[serde(other)]
    Unknown,
}

/// Aster margin mode.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AsterMarginType {
    #[default]
    #[serde(alias = "cross", alias = "CROSS", alias = "CROSSED", alias = "crossed")]
    Cross,
    #[serde(alias = "isolated", alias = "ISOLATED")]
    Isolated,
    #[serde(other)]
    Unknown,
}

/// Aster user-data `ORDER_TRADE_UPDATE` execution type (`x`).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AsterExecutionType {
    New,
    Canceled,
    Calculated,
    Expired,
    Trade,
    Amendment,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Aster kline / candlestick interval strings.
#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    AsRefStr,
    StrumDisplay,
    EnumString,
    Serialize,
    Deserialize,
)]
pub enum AsterKlineInterval {
    #[serde(rename = "1m")]
    #[strum(serialize = "1m")]
    Minute1,
    #[serde(rename = "3m")]
    #[strum(serialize = "3m")]
    Minute3,
    #[serde(rename = "5m")]
    #[strum(serialize = "5m")]
    Minute5,
    #[serde(rename = "15m")]
    #[strum(serialize = "15m")]
    Minute15,
    #[serde(rename = "30m")]
    #[strum(serialize = "30m")]
    Minute30,
    #[serde(rename = "1h")]
    #[strum(serialize = "1h")]
    Hour1,
    #[serde(rename = "2h")]
    #[strum(serialize = "2h")]
    Hour2,
    #[serde(rename = "4h")]
    #[strum(serialize = "4h")]
    Hour4,
    #[serde(rename = "6h")]
    #[strum(serialize = "6h")]
    Hour6,
    #[serde(rename = "8h")]
    #[strum(serialize = "8h")]
    Hour8,
    #[serde(rename = "12h")]
    #[strum(serialize = "12h")]
    Hour12,
    #[serde(rename = "1d")]
    #[strum(serialize = "1d")]
    Day1,
    #[serde(rename = "3d")]
    #[strum(serialize = "3d")]
    Day3,
    #[serde(rename = "1w")]
    #[strum(serialize = "1w")]
    Week1,
    #[serde(rename = "1M")]
    #[strum(serialize = "1M")]
    Month1,
}

impl AsterOrderType {
    /// Returns whether this order type requires trigger semantics (`trigger_type`).
    #[must_use]
    pub const fn is_conditional(self) -> bool {
        matches!(
            self,
            Self::Stop
                | Self::StopMarket
                | Self::TakeProfit
                | Self::TakeProfitMarket
                | Self::TrailingStopMarket
        )
    }
}

/// Converts Aster `workingType` (`MARK_PRICE` / `CONTRACT_PRICE`) to Nautilus [`TriggerType`].
#[must_use]
pub fn parse_aster_trigger_type(working_type: Option<&str>) -> TriggerType {
    match working_type.map(str::trim) {
        Some("MARK_PRICE") => TriggerType::MarkPrice,
        _ => TriggerType::LastPrice,
    }
}

impl AsterKlineInterval {
    /// Converts a Nautilus [`BarSpecification`] into an Aster kline interval.
    ///
    /// Aster `/fapi/v1/klines` and `@kline_*` streams publish last-traded prices only.
    ///
    /// # Errors
    ///
    /// Returns an error if the price type is not `Last`, or if the aggregation/step is unsupported.
    pub fn try_from_bar_spec(spec: BarSpecification) -> anyhow::Result<Self> {
        anyhow::ensure!(
            spec.price_type == PriceType::Last,
            "Aster klines only support PriceType::Last, received {spec}"
        );
        let step = spec.step.get();
        match (spec.aggregation, step) {
            (BarAggregation::Minute, 1) => Ok(Self::Minute1),
            (BarAggregation::Minute, 3) => Ok(Self::Minute3),
            (BarAggregation::Minute, 5) => Ok(Self::Minute5),
            (BarAggregation::Minute, 15) => Ok(Self::Minute15),
            (BarAggregation::Minute, 30) => Ok(Self::Minute30),
            (BarAggregation::Hour, 1) => Ok(Self::Hour1),
            (BarAggregation::Hour, 2) => Ok(Self::Hour2),
            (BarAggregation::Hour, 4) => Ok(Self::Hour4),
            (BarAggregation::Hour, 6) => Ok(Self::Hour6),
            (BarAggregation::Hour, 8) => Ok(Self::Hour8),
            (BarAggregation::Hour, 12) => Ok(Self::Hour12),
            (BarAggregation::Day, 1) => Ok(Self::Day1),
            (BarAggregation::Day, 3) => Ok(Self::Day3),
            (BarAggregation::Week, 1) => Ok(Self::Week1),
            (BarAggregation::Month, 1) => Ok(Self::Month1),
            _ => anyhow::bail!("Unsupported Aster kline bar specification: {spec}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_environment_defaults_and_chain_ids() {
        assert_eq!(AsterEnvironment::default(), AsterEnvironment::Mainnet);
        assert!(!AsterEnvironment::Mainnet.is_testnet());
        assert!(AsterEnvironment::Testnet.is_testnet());
        assert_eq!(AsterEnvironment::Mainnet.chain_id(), 1666);
        assert_eq!(AsterEnvironment::Testnet.chain_id(), 714);
        assert_eq!(AsterEnvironment::Mainnet.to_string(), "Mainnet");
        assert_eq!(AsterEnvironment::Testnet.to_string(), "Testnet");
    }

    #[rstest]
    #[case(AsterOrderStatus::New, true, OrderStatus::Accepted)]
    #[case(AsterOrderStatus::PartiallyFilled, true, OrderStatus::PartiallyFilled)]
    #[case(AsterOrderStatus::Filled, true, OrderStatus::Filled)]
    #[case(AsterOrderStatus::NewAdl, true, OrderStatus::Filled)]
    #[case(AsterOrderStatus::NewInsurance, true, OrderStatus::Filled)]
    #[case(AsterOrderStatus::PendingCancel, true, OrderStatus::PendingCancel)]
    #[case(AsterOrderStatus::Expired, true, OrderStatus::Canceled)]
    #[case(AsterOrderStatus::Expired, false, OrderStatus::Expired)]
    #[case(AsterOrderStatus::ExpiredInMatch, true, OrderStatus::Canceled)]
    #[case(AsterOrderStatus::ExpiredInMatch, false, OrderStatus::Expired)]
    #[case(AsterOrderStatus::Unknown, true, OrderStatus::Initialized)]
    fn test_order_status_mapping(
        #[case] status: AsterOrderStatus,
        #[case] treat_expired_as_canceled: bool,
        #[case] expected: OrderStatus,
    ) {
        assert_eq!(status.to_nautilus(treat_expired_as_canceled), expected);
    }

    #[rstest]
    #[case(AsterOrderType::Limit, OrderType::Limit)]
    #[case(AsterOrderType::Market, OrderType::Market)]
    #[case(AsterOrderType::Stop, OrderType::StopLimit)]
    #[case(AsterOrderType::StopMarket, OrderType::StopMarket)]
    #[case(AsterOrderType::TakeProfit, OrderType::LimitIfTouched)]
    #[case(AsterOrderType::TakeProfitMarket, OrderType::MarketIfTouched)]
    #[case(AsterOrderType::TrailingStopMarket, OrderType::TrailingStopMarket)]
    #[case(AsterOrderType::Liquidation, OrderType::Market)]
    #[case(AsterOrderType::Adl, OrderType::Market)]
    #[case(AsterOrderType::Unknown, OrderType::Market)]
    fn test_order_type_mapping(#[case] input: AsterOrderType, #[case] expected: OrderType) {
        assert_eq!(OrderType::from(input), expected);
    }

    #[rstest]
    fn test_kline_interval_requires_last_price_type() {
        let last_spec = BarSpecification::new(1, BarAggregation::Minute, PriceType::Last);
        assert_eq!(
            AsterKlineInterval::try_from_bar_spec(last_spec).unwrap(),
            AsterKlineInterval::Minute1
        );

        let bid_spec = BarSpecification::new(1, BarAggregation::Minute, PriceType::Bid);
        assert!(AsterKlineInterval::try_from_bar_spec(bid_spec).is_err());

        let mid_spec = BarSpecification::new(1, BarAggregation::Minute, PriceType::Mid);
        assert!(AsterKlineInterval::try_from_bar_spec(mid_spec).is_err());
    }
}
