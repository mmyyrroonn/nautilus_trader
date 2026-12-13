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

//! Configuration structures for the Aster adapter.

use std::any::Any;

use nautilus_common::factories::ClientConfig;
use nautilus_core::string::secret::SecretString;
use nautilus_live::config::InstrumentProviderConfig;
use nautilus_model::identifiers::{AccountId, Venue};
use nautilus_network::websocket::TransportBackend;
use serde::{Deserialize, Serialize};

use crate::common::{
    consts::{ASTER_VENUE, aster_http_base_url, aster_ws_base_url},
    enums::AsterEnvironment,
    parse::AsterInstrumentSelector,
};

/// Default HTTP request timeout in seconds.
pub const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 60;

/// Default WebSocket heartbeat interval in seconds.
pub const DEFAULT_WS_HEARTBEAT_SECS: u64 = 30;

/// Default WebSocket connection timeout in seconds.
pub const DEFAULT_WS_CONNECT_TIMEOUT_SECS: u64 = 20;

/// Configuration for the Aster live market-data client.
///
/// Aster aggressively rate-limits `GET /fapi/v1/exchangeInfo`, so `instrument_provider.load_all`
/// defaults to `false` (prefer explicit `load_ids`) and periodic instrument refresh defaults to
/// disabled (`0`).
#[derive(Clone, Debug, Serialize, Deserialize, bon::Builder)]
#[serde(default, deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.aster")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.aster", from_py_object)
)]
pub struct AsterDataClientConfig {
    /// Target environment (mainnet or testnet).
    #[builder(default)]
    pub environment: AsterEnvironment,
    /// Optional base URL override for the HTTP API.
    pub base_url_http: Option<String>,
    /// Optional base URL override for the WebSocket API (must end in `/ws`).
    pub base_url_ws: Option<String>,
    /// Instrument loading selection (prefer `load_ids` over `load_all`).
    #[builder(default)]
    pub instrument_provider: InstrumentProviderConfig,
    /// HTTP request timeout in seconds.
    #[builder(default = DEFAULT_HTTP_TIMEOUT_SECS)]
    pub http_timeout_secs: u64,
    /// WebSocket heartbeat interval in seconds.
    #[builder(default = DEFAULT_WS_HEARTBEAT_SECS)]
    pub ws_heartbeat_secs: u64,
    /// WebSocket connection timeout in seconds.
    #[builder(default = DEFAULT_WS_CONNECT_TIMEOUT_SECS)]
    pub ws_connect_timeout_secs: u64,
    /// Periodic instrument refresh interval in minutes (`0` disables polling; default `0`).
    #[builder(default = 0)]
    pub update_instruments_interval_mins: u64,
    /// Optional proxy URL for HTTP and WebSocket transports.
    pub proxy_url: Option<SecretString>,
    /// WebSocket transport backend (`Sockudo` by default).
    #[builder(default)]
    pub transport_backend: TransportBackend,
    /// Optional Nautilus venue identifier override (defaults to `ASTER`).
    pub venue: Option<Venue>,
}

#[cfg(feature = "python")]
nautilus_core::impl_pyo3_config_getters!(AsterDataClientConfig {
    environment: AsterEnvironment,
    base_url_http: Option<String>,
    base_url_ws: Option<String>,
    instrument_provider: InstrumentProviderConfig,
    http_timeout_secs: u64,
    ws_heartbeat_secs: u64,
    ws_connect_timeout_secs: u64,
    update_instruments_interval_mins: u64,
    transport_backend: TransportBackend,
    venue: Option<Venue>,
});

impl Default for AsterDataClientConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl AsterDataClientConfig {
    /// Returns the configured venue, defaulting to `ASTER`.
    #[must_use]
    pub fn resolved_venue(&self) -> Venue {
        self.venue.unwrap_or(*ASTER_VENUE)
    }

    /// Returns the resolved HTTP base URL.
    #[must_use]
    pub fn resolved_http_url(&self) -> String {
        self.base_url_http
            .clone()
            .unwrap_or_else(|| aster_http_base_url(self.environment).to_string())
    }

    /// Returns the resolved WebSocket base URL.
    #[must_use]
    pub fn resolved_ws_url(&self) -> String {
        self.base_url_ws
            .clone()
            .unwrap_or_else(|| aster_ws_base_url(self.environment).to_string())
    }

    /// Validates the configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if `instrument_provider` contains invalid or foreign-venue selections.
    pub fn validate(&self) -> anyhow::Result<()> {
        let _ = AsterInstrumentSelector::new(&self.instrument_provider, self.resolved_venue())?;
        Ok(())
    }
}

impl ClientConfig for AsterDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Configuration for the Aster live execution client (Futures V3, EIP-712 signed).
#[derive(Clone, Debug, Serialize, Deserialize, bon::Builder)]
#[serde(default, deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.aster")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.aster", from_py_object)
)]
pub struct AsterExecutionClientConfig {
    /// Account identifier for the execution client.
    #[builder(default = AccountId::from("ASTER-001"))]
    pub account_id: AccountId,
    /// Target environment (selects endpoints and EIP-712 chain ID).
    #[builder(default)]
    pub environment: AsterEnvironment,
    /// Master account wallet address (`user` in signed requests).
    pub user_address: Option<String>,
    /// Delegated API wallet address (`signer` in signed requests).
    pub signer_address: Option<String>,
    /// API wallet private key used for EIP-712 signing (redacted in `Debug`).
    pub signer_private_key: Option<SecretString>,
    /// Optional base URL override for the HTTP API.
    pub base_url_http: Option<String>,
    /// Optional base URL override for the WebSocket API (must end in `/ws`).
    pub base_url_ws: Option<String>,
    /// Instrument loading selection (prefer `load_ids` over `load_all`).
    #[builder(default)]
    pub instrument_provider: InstrumentProviderConfig,
    /// HTTP request timeout in seconds.
    #[builder(default = DEFAULT_HTTP_TIMEOUT_SECS)]
    pub http_timeout_secs: u64,
    /// WebSocket heartbeat interval in seconds.
    #[builder(default = DEFAULT_WS_HEARTBEAT_SECS)]
    pub ws_heartbeat_secs: u64,
    /// WebSocket connection timeout in seconds.
    #[builder(default = DEFAULT_WS_CONNECT_TIMEOUT_SECS)]
    pub ws_connect_timeout_secs: u64,
    /// Optional proxy URL for HTTP and WebSocket transports.
    pub proxy_url: Option<SecretString>,
    /// WebSocket transport backend (`Sockudo` by default).
    #[builder(default)]
    pub transport_backend: TransportBackend,
    /// Whether to report Aster `EXPIRED` / `EXPIRED_IN_MATCH` statuses as `Canceled`.
    #[builder(default = true)]
    pub treat_expired_as_canceled: bool,
    /// Optional Nautilus venue identifier override (defaults to `ASTER`).
    pub venue: Option<Venue>,
}

#[cfg(feature = "python")]
nautilus_core::impl_pyo3_config_getters!(AsterExecutionClientConfig {
    account_id: AccountId,
    environment: AsterEnvironment,
    user_address: Option<String>,
    signer_address: Option<String>,
    base_url_http: Option<String>,
    base_url_ws: Option<String>,
    instrument_provider: InstrumentProviderConfig,
    http_timeout_secs: u64,
    ws_heartbeat_secs: u64,
    ws_connect_timeout_secs: u64,
    transport_backend: TransportBackend,
    treat_expired_as_canceled: bool,
    venue: Option<Venue>,
});

impl Default for AsterExecutionClientConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl AsterExecutionClientConfig {
    /// Returns the configured venue, defaulting to `ASTER`.
    #[must_use]
    pub fn resolved_venue(&self) -> Venue {
        self.venue.unwrap_or(*ASTER_VENUE)
    }

    /// Returns the resolved HTTP base URL.
    #[must_use]
    pub fn resolved_http_url(&self) -> String {
        self.base_url_http
            .clone()
            .unwrap_or_else(|| aster_http_base_url(self.environment).to_string())
    }

    /// Returns the resolved WebSocket base URL.
    #[must_use]
    pub fn resolved_ws_url(&self) -> String {
        self.base_url_ws
            .clone()
            .unwrap_or_else(|| aster_ws_base_url(self.environment).to_string())
    }

    /// Returns whether a non-empty signing key was configured explicitly.
    #[must_use]
    pub fn has_explicit_credentials(&self) -> bool {
        self.signer_private_key
            .as_ref()
            .map(SecretString::expose_secret)
            .is_some_and(|v| !v.trim().is_empty())
    }

    /// Validates the configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if `instrument_provider` contains invalid or foreign-venue selections.
    pub fn validate(&self) -> anyhow::Result<()> {
        let _ = AsterInstrumentSelector::new(&self.instrument_provider, self.resolved_venue())?;
        Ok(())
    }
}

impl ClientConfig for AsterExecutionClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::string::secret::REDACTED;
    use rstest::rstest;

    use super::*;
    use crate::common::consts::{
        ASTER_HTTP_URL, ASTER_TESTNET_HTTP_URL, ASTER_TESTNET_WS_URL, ASTER_WS_URL,
    };

    #[rstest]
    fn test_data_config_defaults_avoid_exchange_info_polling() {
        let config = AsterDataClientConfig::default();
        assert_eq!(config.environment, AsterEnvironment::Mainnet);
        assert_eq!(config.resolved_venue(), *ASTER_VENUE);
        assert_eq!(config.resolved_http_url(), ASTER_HTTP_URL);
        assert_eq!(config.resolved_ws_url(), ASTER_WS_URL);
        assert!(!config.instrument_provider.load_all);
        assert_eq!(config.update_instruments_interval_mins, 0);
        assert!(config.validate().is_ok());
    }

    #[rstest]
    fn test_exec_config_defaults_and_redaction() {
        let config = AsterExecutionClientConfig {
            environment: AsterEnvironment::Testnet,
            signer_private_key: Some(SecretString::from("0x".to_string() + &"11".repeat(32))),
            proxy_url: Some(SecretString::from("http://user:pass@127.0.0.1:8888")),
            ..Default::default()
        };

        assert_eq!(config.account_id, AccountId::from("ASTER-001"));
        assert_eq!(config.resolved_http_url(), ASTER_TESTNET_HTTP_URL);
        assert_eq!(config.resolved_ws_url(), ASTER_TESTNET_WS_URL);
        assert!(config.treat_expired_as_canceled);
        assert!(config.has_explicit_credentials());

        let debug = format!("{config:?}");
        assert!(debug.contains(REDACTED), "{debug}");
        assert!(!debug.contains("1111"), "{debug}");
        assert!(!debug.contains("pass"), "{debug}");
    }

    #[rstest]
    fn test_validate_rejects_foreign_load_ids() {
        let config = AsterDataClientConfig {
            instrument_provider: InstrumentProviderConfig {
                load_all: false,
                load_ids: Some(vec!["BTCUSDT-PERP.BINANCE".to_string()]),
                ..Default::default()
            },
            ..Default::default()
        };

        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("must use venue ASTER"), "{error}");
    }
}
