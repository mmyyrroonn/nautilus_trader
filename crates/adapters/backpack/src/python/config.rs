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

//! Python bindings for Backpack Exchange configuration types.

use nautilus_core::{python::to_pyvalue_err, string::secret::SecretString};
use nautilus_live::node::config::InstrumentProviderConfig;
use nautilus_model::identifiers::AccountId;
use nautilus_network::websocket::TransportBackend;
use pyo3::{PyResult, pymethods};

use crate::{
    common::enums::BackpackEnvironment,
    config::{
        BackpackDataClientConfig, BackpackExecutionClientConfig, validate_depth_limit,
        validate_proxy_url, validate_window_ms,
    },
};

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl BackpackDataClientConfig {
    /// Configuration for the Backpack Exchange live data client.
    #[new]
    #[pyo3(signature = (
        environment = None,
        base_url_http = None,
        base_url_ws = None,
        proxy_url = None,
        http_timeout_secs = None,
        ws_timeout_secs = None,
        update_instruments_interval_mins = None,
        depth_snapshot_limit = None,
        book_snapshot_timeout_secs = None,
        transport_backend = None,
        instrument_provider = None,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn py_new(
        environment: Option<BackpackEnvironment>,
        base_url_http: Option<String>,
        base_url_ws: Option<String>,
        proxy_url: Option<String>,
        http_timeout_secs: Option<u64>,
        ws_timeout_secs: Option<u64>,
        update_instruments_interval_mins: Option<u64>,
        depth_snapshot_limit: Option<u32>,
        book_snapshot_timeout_secs: Option<u64>,
        transport_backend: Option<TransportBackend>,
        instrument_provider: Option<InstrumentProviderConfig>,
    ) -> PyResult<Self> {
        let proxy_url = proxy_url.map(SecretString::from);
        validate_proxy_url(proxy_url.as_ref()).map_err(to_pyvalue_err)?;
        let defaults = Self::default();
        let depth_snapshot_limit = depth_snapshot_limit.unwrap_or(defaults.depth_snapshot_limit);
        validate_depth_limit(depth_snapshot_limit).map_err(to_pyvalue_err)?;
        Ok(Self {
            environment: environment.unwrap_or(defaults.environment),
            base_url_http,
            base_url_ws,
            proxy_url,
            http_timeout_secs: http_timeout_secs.unwrap_or(defaults.http_timeout_secs),
            ws_timeout_secs: ws_timeout_secs.unwrap_or(defaults.ws_timeout_secs),
            update_instruments_interval_mins: update_instruments_interval_mins
                .unwrap_or(defaults.update_instruments_interval_mins),
            depth_snapshot_limit,
            book_snapshot_timeout_secs: book_snapshot_timeout_secs
                .unwrap_or(defaults.book_snapshot_timeout_secs),
            transport_backend: transport_backend.unwrap_or(defaults.transport_backend),
            instrument_provider: instrument_provider.unwrap_or(defaults.instrument_provider),
        })
    }

    #[getter]
    const fn has_proxy_url(&self) -> bool {
        self.proxy_url.is_some()
    }

    fn __repr__(&self) -> String {
        stringify!(BackpackDataClientConfig).to_string()
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl BackpackExecutionClientConfig {
    /// Configuration for the Backpack Exchange live execution client.
    #[new]
    #[pyo3(signature = (
        account_id = None,
        api_key = None,
        api_secret = None,
        environment = None,
        base_url_http = None,
        base_url_ws = None,
        proxy_url = None,
        http_timeout_secs = None,
        ws_timeout_secs = None,
        window_ms = None,
        transport_backend = None,
        instrument_provider = None,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn py_new(
        account_id: Option<AccountId>,
        api_key: Option<String>,
        api_secret: Option<String>,
        environment: Option<BackpackEnvironment>,
        base_url_http: Option<String>,
        base_url_ws: Option<String>,
        proxy_url: Option<String>,
        http_timeout_secs: Option<u64>,
        ws_timeout_secs: Option<u64>,
        window_ms: Option<u64>,
        transport_backend: Option<TransportBackend>,
        instrument_provider: Option<InstrumentProviderConfig>,
    ) -> PyResult<Self> {
        let proxy_url = proxy_url.map(SecretString::from);
        validate_proxy_url(proxy_url.as_ref()).map_err(to_pyvalue_err)?;
        let defaults = Self::default();
        let window_ms = window_ms.unwrap_or(defaults.window_ms);
        validate_window_ms(window_ms).map_err(to_pyvalue_err)?;
        Ok(Self {
            environment: environment.unwrap_or(defaults.environment),
            account_id: account_id.unwrap_or(defaults.account_id),
            api_key: api_key.map(SecretString::from),
            api_secret: api_secret.map(SecretString::from),
            base_url_http,
            base_url_ws,
            proxy_url,
            http_timeout_secs: http_timeout_secs.unwrap_or(defaults.http_timeout_secs),
            ws_timeout_secs: ws_timeout_secs.unwrap_or(defaults.ws_timeout_secs),
            window_ms,
            transport_backend: transport_backend.unwrap_or(defaults.transport_backend),
            instrument_provider: instrument_provider.unwrap_or(defaults.instrument_provider),
        })
    }

    #[getter]
    const fn has_proxy_url(&self) -> bool {
        self.proxy_url.is_some()
    }

    fn __repr__(&self) -> String {
        stringify!(BackpackExecutionClientConfig).to_string()
    }
}
