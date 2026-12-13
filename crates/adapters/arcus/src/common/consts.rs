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

//! Arcus venue identity and protocol constants.

use std::sync::LazyLock;

use nautilus_model::identifiers::{ClientId, Venue};

/// Arcus venue name.
pub const ARCUS: &str = "ARCUS";
/// Arcus venue identifier.
pub static ARCUS_VENUE: LazyLock<Venue> = LazyLock::new(|| Venue::from(ARCUS));
/// Arcus default client identifier.
pub static ARCUS_CLIENT_ID: LazyLock<ClientId> = LazyLock::new(|| ClientId::from(ARCUS));

/// Mainnet REST base URL.
pub const ARCUS_MAINNET_HTTP_URL: &str = "https://api.arcus.xyz";
/// Testnet REST base URL.
pub const ARCUS_TESTNET_HTTP_URL: &str = "https://api.testnet.arcus.xyz";
/// Mainnet WebSocket URL.
pub const ARCUS_MAINNET_WS_URL: &str = "wss://api.arcus.xyz/v1/ws";
/// Testnet WebSocket URL.
pub const ARCUS_TESTNET_WS_URL: &str = "wss://api.testnet.arcus.xyz/v1/ws";

/// Maximum supported Arcus subaccount index (`0..=9`).
pub const ARCUS_MAX_SUBACCOUNT_ID: u8 = 9;
/// Maximum HTTP response payload size in bytes (16 MiB).
pub const ARCUS_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
/// Maximum WebSocket inbound message size in bytes (16 MiB).
pub const ARCUS_MAX_WS_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
/// IP-scoped HTTP read weight burst capacity.
pub const ARCUS_READ_WEIGHT_CAPACITY: f64 = 1_500.0;
/// IP-scoped HTTP read weight sustained refill rate per second.
pub const ARCUS_READ_WEIGHT_REFILL_PER_SEC: f64 = 25.0;
