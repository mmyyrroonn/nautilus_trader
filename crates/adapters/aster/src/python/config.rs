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

//! Python bindings for Aster configuration types.

use nautilus_core::{python::to_pyvalue_err, string::secret::SecretString};
use nautilus_live::config::InstrumentProviderConfig;
use nautilus_model::identifiers::{AccountId, Venue};
use nautilus_network::websocket::TransportBackend;
use pyo3::{PyResult, pymethods};

use crate::{
    common::enums::AsterEnvironment,
    config::{AsterDataClientConfig, AsterExecutionClientConfig},
};

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl AsterDataClientConfig {
    /// Configuration for the Aster live market-data client.
    #[new]
    #[pyo3(signature = (
        environment = None,
        base_url_http = None,
        base_url_ws = None,
        instrument_provider = None,
        http_timeout_secs = None,
        ws_heartbeat_secs = None,
        ws_connect_timeout_secs = None,
        update_instruments_interval_mins = None,
        proxy_url = None,
        transport_backend = None,
        venue = None,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn py_new(
        environment: Option<AsterEnvironment>,
        base_url_http: Option<String>,
        base_url_ws: Option<String>,
        instrument_provider: Option<InstrumentProviderConfig>,
        http_timeout_secs: Option<u64>,
        ws_heartbeat_secs: Option<u64>,
        ws_connect_timeout_secs: Option<u64>,
        update_instruments_interval_mins: Option<u64>,
        proxy_url: Option<String>,
        transport_backend: Option<TransportBackend>,
        venue: Option<Venue>,
    ) -> PyResult<Self> {
        let defaults = Self::default();
        let config = Self {
            environment: environment.unwrap_or(defaults.environment),
            base_url_http,
            base_url_ws,
            instrument_provider: instrument_provider.unwrap_or(defaults.instrument_provider),
            http_timeout_secs: http_timeout_secs.unwrap_or(defaults.http_timeout_secs),
            ws_heartbeat_secs: ws_heartbeat_secs.unwrap_or(defaults.ws_heartbeat_secs),
            ws_connect_timeout_secs: ws_connect_timeout_secs
                .unwrap_or(defaults.ws_connect_timeout_secs),
            update_instruments_interval_mins: update_instruments_interval_mins
                .unwrap_or(defaults.update_instruments_interval_mins),
            proxy_url: proxy_url.map(SecretString::from),
            transport_backend: transport_backend.unwrap_or(defaults.transport_backend),
            venue,
        };
        config.validate().map_err(to_pyvalue_err)?;
        Ok(config)
    }

    #[getter]
    const fn has_proxy_url(&self) -> bool {
        self.proxy_url.is_some()
    }

    fn __repr__(&self) -> String {
        stringify!(AsterDataClientConfig).to_string()
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl AsterExecutionClientConfig {
    /// Configuration for the Aster live execution client (Futures V3, EIP-712 signed).
    #[new]
    #[pyo3(signature = (
        account_id = None,
        environment = None,
        user_address = None,
        signer_address = None,
        signer_private_key = None,
        base_url_http = None,
        base_url_ws = None,
        instrument_provider = None,
        http_timeout_secs = None,
        ws_heartbeat_secs = None,
        ws_connect_timeout_secs = None,
        proxy_url = None,
        transport_backend = None,
        treat_expired_as_canceled = None,
        venue = None,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn py_new(
        account_id: Option<AccountId>,
        environment: Option<AsterEnvironment>,
        user_address: Option<String>,
        signer_address: Option<String>,
        signer_private_key: Option<String>,
        base_url_http: Option<String>,
        base_url_ws: Option<String>,
        instrument_provider: Option<InstrumentProviderConfig>,
        http_timeout_secs: Option<u64>,
        ws_heartbeat_secs: Option<u64>,
        ws_connect_timeout_secs: Option<u64>,
        proxy_url: Option<String>,
        transport_backend: Option<TransportBackend>,
        treat_expired_as_canceled: Option<bool>,
        venue: Option<Venue>,
    ) -> PyResult<Self> {
        let defaults = Self::default();
        let config = Self {
            account_id: account_id.unwrap_or(defaults.account_id),
            environment: environment.unwrap_or(defaults.environment),
            user_address,
            signer_address,
            signer_private_key: signer_private_key.map(SecretString::from),
            base_url_http,
            base_url_ws,
            instrument_provider: instrument_provider.unwrap_or(defaults.instrument_provider),
            http_timeout_secs: http_timeout_secs.unwrap_or(defaults.http_timeout_secs),
            ws_heartbeat_secs: ws_heartbeat_secs.unwrap_or(defaults.ws_heartbeat_secs),
            ws_connect_timeout_secs: ws_connect_timeout_secs
                .unwrap_or(defaults.ws_connect_timeout_secs),
            proxy_url: proxy_url.map(SecretString::from),
            transport_backend: transport_backend.unwrap_or(defaults.transport_backend),
            treat_expired_as_canceled: treat_expired_as_canceled
                .unwrap_or(defaults.treat_expired_as_canceled),
            venue,
        };
        config.validate().map_err(to_pyvalue_err)?;
        Ok(config)
    }

    #[getter]
    const fn has_proxy_url(&self) -> bool {
        self.proxy_url.is_some()
    }

    #[getter]
    #[pyo3(name = "has_explicit_credentials")]
    fn py_has_explicit_credentials(&self) -> bool {
        self.has_explicit_credentials()
    }

    fn __repr__(&self) -> String {
        stringify!(AsterExecutionClientConfig).to_string()
    }
}
