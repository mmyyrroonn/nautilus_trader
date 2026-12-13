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

//! Configuration structures for the Backpack Exchange adapter.

use nautilus_core::string::secret::SecretString;
use nautilus_live::{
    book::DEFAULT_BOOK_SNAPSHOT_TIMEOUT_SECS, node::config::InstrumentProviderConfig,
};
use nautilus_model::identifiers::AccountId;
use nautilus_network::websocket::{TransportBackend, proxy::ProxyUrl};
use serde::{Deserialize, Deserializer, Serialize};

use crate::{
    common::{
        consts::{
            BACKPACK_DEFAULT_DEPTH_LIMIT, BACKPACK_DEFAULT_HTTP_TIMEOUT_SECS,
            BACKPACK_DEFAULT_WINDOW_MS, BACKPACK_DEFAULT_WS_TIMEOUT_SECS,
            BACKPACK_VALID_DEPTH_LIMITS,
        },
        credential::BackpackCredential,
        enums::BackpackEnvironment,
        urls::{backpack_http_base_url, backpack_ws_url},
    },
    signing::BackpackReceiveWindow,
};

/// Configuration for the Backpack Exchange live data client.
#[derive(Clone, Debug, Serialize, Deserialize, bon::Builder)]
#[serde(default, deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.backpack")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.backpack", from_py_object)
)]
pub struct BackpackDataClientConfig {
    /// Target Backpack environment (defaults to Mainnet).
    #[builder(default)]
    pub environment: BackpackEnvironment,
    /// Optional REST base URL override.
    pub base_url_http: Option<String>,
    /// Optional WebSocket URL override.
    pub base_url_ws: Option<String>,
    /// Optional HTTP/HTTPS proxy URL for both transports.
    #[serde(deserialize_with = "deserialize_proxy_url")]
    pub proxy_url: Option<SecretString>,
    /// HTTP request timeout in seconds.
    #[builder(default = BACKPACK_DEFAULT_HTTP_TIMEOUT_SECS)]
    pub http_timeout_secs: u64,
    /// WebSocket connection timeout in seconds.
    #[builder(default = BACKPACK_DEFAULT_WS_TIMEOUT_SECS)]
    pub ws_timeout_secs: u64,
    /// Periodic instrument refresh interval in minutes (`0` disables refresh).
    #[builder(default = 60)]
    pub update_instruments_interval_mins: u64,
    /// Depth limit requested from `GET /api/v1/depth` during order book synchronization.
    #[builder(default = BACKPACK_DEFAULT_DEPTH_LIMIT)]
    #[serde(deserialize_with = "deserialize_depth_limit")]
    pub depth_snapshot_limit: u32,
    /// Maximum time to wait for an initial or recovery book snapshot in seconds (`0` disables).
    #[builder(default = DEFAULT_BOOK_SNAPSHOT_TIMEOUT_SECS)]
    pub book_snapshot_timeout_secs: u64,
    /// WebSocket transport backend (`Sockudo` by default).
    #[builder(default)]
    pub transport_backend: TransportBackend,
    /// Instrument provider selection (`load_all` / `load_ids`).
    #[builder(default)]
    pub instrument_provider: InstrumentProviderConfig,
}

#[cfg(feature = "python")]
nautilus_core::impl_pyo3_config_getters!(BackpackDataClientConfig {
    environment: BackpackEnvironment,
    base_url_http: Option<String>,
    base_url_ws: Option<String>,
    http_timeout_secs: u64,
    ws_timeout_secs: u64,
    update_instruments_interval_mins: u64,
    depth_snapshot_limit: u32,
    book_snapshot_timeout_secs: u64,
    transport_backend: TransportBackend,
    instrument_provider: InstrumentProviderConfig,
});

impl Default for BackpackDataClientConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl BackpackDataClientConfig {
    /// Creates a new configuration with default settings.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the resolved REST base URL.
    #[must_use]
    pub fn http_url(&self) -> String {
        self.base_url_http
            .clone()
            .unwrap_or_else(|| backpack_http_base_url(self.environment).to_string())
    }

    /// Returns the resolved WebSocket URL.
    #[must_use]
    pub fn ws_url(&self) -> String {
        self.base_url_ws
            .clone()
            .unwrap_or_else(|| backpack_ws_url(self.environment).to_string())
    }
}

/// Configuration for the Backpack Exchange live execution client.
#[derive(Clone, Debug, Serialize, Deserialize, bon::Builder)]
#[serde(default, deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.backpack")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.backpack", from_py_object)
)]
pub struct BackpackExecutionClientConfig {
    /// Target Backpack environment (defaults to Mainnet).
    #[builder(default)]
    pub environment: BackpackEnvironment,
    /// Nautilus account identifier for this client (defaults to `BACKPACK-001`).
    #[builder(default = AccountId::from("BACKPACK-001"))]
    pub account_id: AccountId,
    /// Optional base64 Ed25519 verifying key (`X-API-Key`). Falls back to
    /// `BACKPACK_MAINNET_API_KEY` / `BACKPACK_API_KEY` or is derived from `api_secret`.
    pub api_key: Option<SecretString>,
    /// Optional base64 32-byte Ed25519 seed. Falls back to
    /// `BACKPACK_MAINNET_API_SECRET` / `BACKPACK_API_SECRET`.
    pub api_secret: Option<SecretString>,
    /// Optional REST base URL override.
    pub base_url_http: Option<String>,
    /// Optional WebSocket URL override.
    pub base_url_ws: Option<String>,
    /// Optional HTTP/HTTPS proxy URL for both transports.
    #[serde(deserialize_with = "deserialize_proxy_url")]
    pub proxy_url: Option<SecretString>,
    /// HTTP request timeout in seconds.
    #[builder(default = BACKPACK_DEFAULT_HTTP_TIMEOUT_SECS)]
    pub http_timeout_secs: u64,
    /// WebSocket connection timeout in seconds.
    #[builder(default = BACKPACK_DEFAULT_WS_TIMEOUT_SECS)]
    pub ws_timeout_secs: u64,
    /// Ed25519 request validity window in milliseconds (`1..=60_000`, default `5_000`).
    #[builder(default = BACKPACK_DEFAULT_WINDOW_MS)]
    #[serde(deserialize_with = "deserialize_window_ms")]
    pub window_ms: u64,
    /// WebSocket transport backend (`Sockudo` by default).
    #[builder(default)]
    pub transport_backend: TransportBackend,
    /// Instrument provider selection (`load_all` / `load_ids`).
    #[builder(default)]
    pub instrument_provider: InstrumentProviderConfig,
}

#[cfg(feature = "python")]
nautilus_core::impl_pyo3_config_getters!(BackpackExecutionClientConfig {
    environment: BackpackEnvironment,
    account_id: AccountId,
    base_url_http: Option<String>,
    base_url_ws: Option<String>,
    http_timeout_secs: u64,
    ws_timeout_secs: u64,
    window_ms: u64,
    transport_backend: TransportBackend,
    instrument_provider: InstrumentProviderConfig,
});

impl Default for BackpackExecutionClientConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl BackpackExecutionClientConfig {
    /// Creates a new configuration with default settings.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the resolved REST base URL.
    #[must_use]
    pub fn http_url(&self) -> String {
        self.base_url_http
            .clone()
            .unwrap_or_else(|| backpack_http_base_url(self.environment).to_string())
    }

    /// Returns the resolved WebSocket URL.
    #[must_use]
    pub fn ws_url(&self) -> String {
        self.base_url_ws
            .clone()
            .unwrap_or_else(|| backpack_ws_url(self.environment).to_string())
    }

    /// Returns whether an API secret is available from config or environment variables.
    #[must_use]
    pub fn has_credentials(&self) -> bool {
        BackpackCredential::is_available(self.api_secret.as_ref())
    }
}

pub(crate) fn validate_proxy_url(value: Option<&SecretString>) -> anyhow::Result<()> {
    if let Some(value) = value {
        ProxyUrl::parse(value.expose_secret()).map_err(|_| {
            anyhow::anyhow!(
                "Backpack proxy_url must be an absolute http:// or https:// URL with a host"
            )
        })?;
    }
    Ok(())
}

pub(crate) fn validate_depth_limit(limit: u32) -> anyhow::Result<()> {
    anyhow::ensure!(
        BACKPACK_VALID_DEPTH_LIMITS.contains(&limit),
        "Backpack depth_snapshot_limit must be one of {BACKPACK_VALID_DEPTH_LIMITS:?}, was {limit}"
    );
    Ok(())
}

pub(crate) fn validate_window_ms(window_ms: u64) -> anyhow::Result<BackpackReceiveWindow> {
    BackpackReceiveWindow::new(window_ms)
}

fn deserialize_proxy_url<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SecretString>, D::Error> {
    let value = Option::<SecretString>::deserialize(deserializer)?;
    validate_proxy_url(value.as_ref()).map_err(serde::de::Error::custom)?;
    Ok(value)
}

fn deserialize_depth_limit<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    let limit = u32::deserialize(deserializer)?;
    validate_depth_limit(limit).map_err(serde::de::Error::custom)?;
    Ok(limit)
}

fn deserialize_window_ms<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let window_ms = u64::deserialize(deserializer)?;
    validate_window_ms(window_ms).map_err(serde::de::Error::custom)?;
    Ok(window_ms)
}
