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

//! Backpack Exchange enumerations and Nautilus domain conversions.

use nautilus_model::enums::{OrderSide, OrderStatus, OrderType, TimeInForce};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, Display, EnumString};

/// Backpack Exchange target environment.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Display, EnumString, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
#[strum(ascii_case_insensitive, serialize_all = "snake_case")]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass_enum(module = "nautilus_trader.adapters.backpack")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        module = "nautilus_trader.adapters.backpack",
        eq,
        from_py_object,
        rename_all = "SCREAMING_SNAKE_CASE"
    )
)]
pub enum BackpackEnvironment {
    /// Backpack Exchange production mainnet.
    #[default]
    Mainnet,
}

/// Backpack wire order side (`Bid` / `Ask`).
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, AsRefStr, Display, EnumString, Serialize, Deserialize,
)]
pub enum BackpackSide {
    Bid,
    Ask,
}

impl BackpackSide {
    /// Converts a Nautilus [`OrderSide`] into a Backpack wire side.
    #[must_use]
    pub const fn from_nautilus(side: OrderSide) -> Option<Self> {
        match side {
            OrderSide::Buy => Some(Self::Bid),
            OrderSide::Sell => Some(Self::Ask),
        }
    }

    /// Converts this wire side into a Nautilus [`OrderSide`].
    #[must_use]
    pub const fn to_nautilus(self) -> OrderSide {
        match self {
            Self::Bid => OrderSide::Buy,
            Self::Ask => OrderSide::Sell,
        }
    }
}

/// Backpack wire order type (`Limit` / `Market`).
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, AsRefStr, Display, EnumString, Serialize, Deserialize,
)]
pub enum BackpackOrderType {
    #[serde(alias = "LIMIT")]
    Limit,
    #[serde(alias = "MARKET")]
    Market,
}

impl BackpackOrderType {
    /// Converts a Nautilus [`OrderType`] into a supported Backpack order type.
    #[must_use]
    pub const fn from_nautilus(order_type: OrderType) -> Option<Self> {
        match order_type {
            OrderType::Limit => Some(Self::Limit),
            OrderType::Market => Some(Self::Market),
            _ => None,
        }
    }

    /// Converts this wire order type into a Nautilus [`OrderType`].
    #[must_use]
    pub const fn to_nautilus(self) -> OrderType {
        match self {
            Self::Limit => OrderType::Limit,
            Self::Market => OrderType::Market,
        }
    }
}

/// Backpack wire time-in-force (`GTC` / `IOC` / `FOK`).
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, AsRefStr, Display, EnumString, Serialize, Deserialize,
)]
pub enum BackpackTimeInForce {
    #[serde(rename = "GTC")]
    #[strum(serialize = "GTC")]
    Gtc,
    #[serde(rename = "IOC")]
    #[strum(serialize = "IOC")]
    Ioc,
    #[serde(rename = "FOK")]
    #[strum(serialize = "FOK")]
    Fok,
}

impl BackpackTimeInForce {
    /// Converts a Nautilus [`TimeInForce`] into a supported Backpack time-in-force.
    #[must_use]
    pub const fn from_nautilus(tif: TimeInForce) -> Option<Self> {
        match tif {
            TimeInForce::Gtc => Some(Self::Gtc),
            TimeInForce::Ioc => Some(Self::Ioc),
            TimeInForce::Fok => Some(Self::Fok),
            _ => None,
        }
    }

    /// Converts this wire time-in-force into a Nautilus [`TimeInForce`].
    #[must_use]
    pub const fn to_nautilus(self) -> TimeInForce {
        match self {
            Self::Gtc => TimeInForce::Gtc,
            Self::Ioc => TimeInForce::Ioc,
            Self::Fok => TimeInForce::Fok,
        }
    }
}

/// Backpack wire order status.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, AsRefStr, Display, EnumString, Serialize, Deserialize,
)]
pub enum BackpackOrderStatus {
    New,
    PartiallyFilled,
    Filled,
    Cancelled,
    Expired,
    TriggerPending,
    TriggerFailed,
}

impl BackpackOrderStatus {
    /// Converts this wire status into a Nautilus [`OrderStatus`].
    #[must_use]
    pub const fn to_nautilus(self) -> OrderStatus {
        match self {
            Self::New | Self::TriggerPending => OrderStatus::Accepted,
            Self::PartiallyFilled => OrderStatus::PartiallyFilled,
            Self::Filled => OrderStatus::Filled,
            Self::Cancelled => OrderStatus::Canceled,
            Self::Expired => OrderStatus::Expired,
            Self::TriggerFailed => OrderStatus::Rejected,
        }
    }

    /// Returns whether this status is terminal on the venue.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Cancelled | Self::Expired | Self::TriggerFailed
        )
    }
}

/// Backpack history sort direction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, AsRefStr, Display, Serialize, Deserialize)]
pub enum BackpackSortDirection {
    Asc,
    Desc,
}
