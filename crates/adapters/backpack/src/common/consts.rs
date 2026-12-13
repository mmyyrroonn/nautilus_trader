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

//! Canonical Backpack Exchange adapter constants.

use std::{sync::LazyLock, time::Duration};

use nautilus_model::identifiers::{ClientId, Venue};

/// Backpack venue and adapter name.
pub const BACKPACK: &str = "BACKPACK";

/// Default Backpack client identity.
pub static BACKPACK_CLIENT_ID: LazyLock<ClientId> = LazyLock::new(|| ClientId::from(BACKPACK));

/// Canonical Backpack venue identity.
pub static BACKPACK_VENUE: LazyLock<Venue> = LazyLock::new(|| Venue::from(BACKPACK));

/// Official Backpack REST origin.
pub const BACKPACK_HTTP_URL: &str = "https://api.backpack.exchange";

/// Official Backpack WebSocket origin.
pub const BACKPACK_WS_URL: &str = "wss://ws.backpack.exchange";

/// Default Ed25519 request validity window in milliseconds.
pub const BACKPACK_DEFAULT_WINDOW_MS: u64 = 5_000;

/// Maximum Ed25519 request validity window in milliseconds.
pub const BACKPACK_MAX_WINDOW_MS: u64 = 60_000;

/// Default depth snapshot limit requested during order book synchronization.
pub const BACKPACK_DEFAULT_DEPTH_LIMIT: u32 = 100;

/// Valid depth limits accepted by `GET /api/v1/depth`.
pub const BACKPACK_VALID_DEPTH_LIMITS: &[u32] = &[5, 10, 20, 50, 100, 500, 1000];

/// Maximum page size accepted by Backpack history endpoints (`/wapi/v1/history/*`).
pub const BACKPACK_HISTORY_MAX_LIMIT: u32 = 1_000;

/// Maximum pagination pages per reconciliation query to bound latency and quota.
pub const BACKPACK_MAX_HISTORY_PAGES: usize = 20;

/// Default HTTP request timeout in seconds.
pub const BACKPACK_DEFAULT_HTTP_TIMEOUT_SECS: u64 = 30;

/// Default WebSocket timeout in seconds.
pub const BACKPACK_DEFAULT_WS_TIMEOUT_SECS: u64 = 30;

/// Server Ping interval on Backpack is 60s (120s idle close); client heartbeat stays well inside.
pub const BACKPACK_WS_HEARTBEAT_INTERVAL_SECS: u64 = 30;

/// Dead-peer read timeout in seconds (3x heartbeat interval).
pub const BACKPACK_WS_HEARTBEAT_TIMEOUT_SECS: u64 = 95;

/// Timeout waiting for graceful WebSocket task shutdown.
pub const BACKPACK_DISCONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Reconnect backoff settings.
pub const BACKPACK_RECONNECT_INITIAL_MS: u64 = 500;
pub const BACKPACK_RECONNECT_MAX_MS: u64 = 10_000;
pub const BACKPACK_RECONNECT_BACKOFF_FACTOR: f64 = 2.0;
pub const BACKPACK_RECONNECT_JITTER_MS: u64 = 250;

/// Rate-limit bucket key for standard REST endpoints.
pub const BACKPACK_RATE_LIMIT_DEFAULT: &str = "backpack:default";

/// Rate-limit bucket key for history endpoints (60 requests / 2 minutes).
pub const BACKPACK_RATE_LIMIT_HISTORY: &str = "backpack:history";

/// Socket control endpoint labels.
pub const BACKPACK_DATA_STREAM_ENDPOINT: &str = "public_ws";
pub const BACKPACK_EXEC_STREAM_ENDPOINT: &str = "private_ws";

/// Primary and fallback credential environment variable names.
pub const BACKPACK_MAINNET_API_KEY_VAR: &str = "BACKPACK_MAINNET_API_KEY";
pub const BACKPACK_MAINNET_API_SECRET_VAR: &str = "BACKPACK_MAINNET_API_SECRET";
pub const BACKPACK_API_KEY_VAR: &str = "BACKPACK_API_KEY";
pub const BACKPACK_API_SECRET_VAR: &str = "BACKPACK_API_SECRET";
