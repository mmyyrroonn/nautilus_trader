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

//! Factories for creating Backpack Exchange data and execution clients.

use std::{any::Any, cell::RefCell, rc::Rc};

use nautilus_common::{
    cache::CacheView,
    clients::{DataClient, ExecutionClient},
    clock::Clock,
    factories::{ClientConfig, DataClientFactory, ExecutionClientFactory},
};
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    enums::{AccountType, OmsType},
    identifiers::{ClientId, TraderId},
};

use crate::{
    common::consts::{BACKPACK, BACKPACK_VENUE},
    config::{BackpackDataClientConfig, BackpackExecutionClientConfig},
    data::BackpackDataClient,
    execution::BackpackExecutionClient,
};

impl ClientConfig for BackpackDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl ClientConfig for BackpackExecutionClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Factory for creating [`BackpackDataClient`] instances.
#[derive(Clone, Debug, Default)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.backpack")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.backpack", from_py_object)
)]
pub struct BackpackDataClientFactory;

impl BackpackDataClientFactory {
    /// Creates a new [`BackpackDataClientFactory`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl DataClientFactory for BackpackDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let cfg = config
            .as_any()
            .downcast_ref::<BackpackDataClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for BackpackDataClientFactory. Expected BackpackDataClientConfig, was {config:?}"
                )
            })?
            .clone();

        let client = BackpackDataClient::new(ClientId::from(name), cfg)?;
        Ok(Box::new(client))
    }

    fn name(&self) -> &'static str {
        BACKPACK
    }

    fn config_type(&self) -> &'static str {
        "BackpackDataClientConfig"
    }
}

/// Factory for creating [`BackpackExecutionClient`] instances.
#[derive(Clone, Debug, Default)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.backpack")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.backpack", from_py_object)
)]
pub struct BackpackExecutionClientFactory;

impl BackpackExecutionClientFactory {
    /// Creates a new [`BackpackExecutionClientFactory`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl ExecutionClientFactory for BackpackExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let cfg = config
            .as_any()
            .downcast_ref::<BackpackExecutionClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for BackpackExecutionClientFactory. Expected BackpackExecutionClientConfig, was {config:?}"
                )
            })?
            .clone();

        let core = ExecutionClientCore::new(
            trader_id,
            ClientId::from(name),
            *BACKPACK_VENUE,
            OmsType::Netting,
            cfg.account_id,
            AccountType::Margin,
            None,
            cache,
        );

        let client = BackpackExecutionClient::new(core, cfg)?;
        Ok(Box::new(client))
    }

    fn name(&self) -> &'static str {
        BACKPACK
    }

    fn config_type(&self) -> &'static str {
        "BackpackExecutionClientConfig"
    }

    fn requires_order_retention_on_command_timeout(&self) -> bool {
        true
    }
}
