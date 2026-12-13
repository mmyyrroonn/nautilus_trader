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

//! Environment and protocol enumerations for Arcus perpetual futures.

use serde::{Deserialize, Serialize};

use crate::common::consts::{
    ARCUS_MAINNET_HTTP_URL, ARCUS_MAINNET_WS_URL, ARCUS_TESTNET_HTTP_URL, ARCUS_TESTNET_WS_URL,
};

/// Selects the Arcus deployment and its separate credentials.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass_enum(module = "nautilus_trader.adapters.arcus")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        module = "nautilus_trader.adapters.arcus",
        frozen,
        eq,
        eq_int,
        from_py_object,
        rename_all = "SCREAMING_SNAKE_CASE"
    )
)]
pub enum ArcusEnvironment {
    /// Production deployment.
    #[default]
    Mainnet,
    /// Testnet deployment with separate API keys and paper collateral.
    Testnet,
}

impl ArcusEnvironment {
    /// Returns the REST origin.
    #[must_use]
    pub const fn http_url(self) -> &'static str {
        match self {
            Self::Mainnet => ARCUS_MAINNET_HTTP_URL,
            Self::Testnet => ARCUS_TESTNET_HTTP_URL,
        }
    }

    /// Returns the streaming URL.
    #[must_use]
    pub const fn ws_url(self) -> &'static str {
        match self {
            Self::Mainnet => ARCUS_MAINNET_WS_URL,
            Self::Testnet => ARCUS_TESTNET_WS_URL,
        }
    }

    /// Returns the environment variable prefix for credentials.
    #[must_use]
    pub const fn env_prefix(self) -> &'static str {
        match self {
            Self::Mainnet => "ARCUS",
            Self::Testnet => "ARCUS_TESTNET",
        }
    }
}

/// Wire order side accepted by Arcus REST and WebSocket endpoints.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ArcusOrderSide {
    Buy,
    Sell,
}

/// Wire order type accepted by Arcus REST and WebSocket endpoints.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ArcusOrderType {
    Limit,
    Market,
}

/// Wire time-in-force values used by Arcus orders.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ArcusTimeInForce {
    Gtt,
    Gtc,
    Ioc,
    Fok,
    Alo,
}
