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

//! Factories connecting Arcus clients to `LiveNode`.

use std::{cell::RefCell, rc::Rc};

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
    common::consts::{ARCUS, ARCUS_VENUE},
    config::{ArcusDataClientConfig, ArcusExecutionClientConfig},
    data::ArcusDataClient,
    execution::ArcusExecutionClient,
};

/// Factory for creating Arcus public data clients.
#[derive(Clone, Debug, Default)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.arcus")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.arcus", from_py_object)
)]
pub struct ArcusDataClientFactory;

impl ArcusDataClientFactory {
    /// Creates a new [`ArcusDataClientFactory`] instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl DataClientFactory for ArcusDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<ArcusDataClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for ArcusDataClientFactory. Expected ArcusDataClientConfig, was {config:?}"
                )
            })?
            .clone();
        config.validate()?;
        Ok(Box::new(ArcusDataClient::new(
            ClientId::from(name),
            config,
        )?))
    }

    fn name(&self) -> &'static str {
        ARCUS
    }

    fn config_type(&self) -> &'static str {
        stringify!(ArcusDataClientConfig)
    }
}

/// Factory for creating Arcus netting margin execution clients.
#[derive(Clone, Debug, Default)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.arcus")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.arcus", from_py_object)
)]
pub struct ArcusExecutionClientFactory;

impl ArcusExecutionClientFactory {
    /// Creates a new [`ArcusExecutionClientFactory`] instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl ExecutionClientFactory for ArcusExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let config = config
            .as_any()
            .downcast_ref::<ArcusExecutionClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for ArcusExecutionClientFactory. Expected ArcusExecutionClientConfig, was {config:?}"
                )
            })?
            .clone();
        config.validate()?;
        let core = ExecutionClientCore::new(
            trader_id,
            ClientId::from(name),
            *ARCUS_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Margin,
            None,
            cache,
        );
        Ok(Box::new(ArcusExecutionClient::new(core, config)?))
    }

    fn name(&self) -> &'static str {
        ARCUS
    }

    fn config_type(&self) -> &'static str {
        stringify!(ArcusExecutionClientConfig)
    }

    fn requires_order_retention_on_command_timeout(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use nautilus_common::{
        cache::Cache,
        clock::VirtualClock,
        factories::{DataClientFactory, ExecutionClientFactory},
        live::runner::replace_data_event_sender,
        messages::DataEvent,
    };
    use nautilus_core::string::secret::SecretString;
    use nautilus_model::identifiers::{AccountId, ClientId, InstrumentId, TraderId};
    use rstest::rstest;

    use super::*;
    use crate::common::consts::{ARCUS, ARCUS_VENUE};

    fn exec_config() -> ArcusExecutionClientConfig {
        ArcusExecutionClientConfig {
            account_id: AccountId::from("ARCUS-001"),
            address: Some("0x1111111111111111111111111111111111111111".into()),
            api_secret: Some(SecretString::from("07".repeat(32))),
            ..Default::default()
        }
    }

    #[rstest]
    fn test_data_factory_constructs_and_rejects_wrong_config() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        replace_data_event_sender(tx);
        let factory = ArcusDataClientFactory::new();
        assert_eq!(factory.name(), ARCUS);
        assert_eq!(factory.config_type(), "ArcusDataClientConfig");

        let cache = Rc::new(RefCell::new(Cache::default()));
        let client = factory
            .create(
                "ARCUS",
                &ArcusDataClientConfig::default(),
                cache.clone().into(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .unwrap();
        assert_eq!(client.client_id(), ClientId::from("ARCUS"));
        assert_eq!(client.venue(), Some(*ARCUS_VENUE));
        assert!(!client.is_connected());

        let err = factory
            .create(
                "ARCUS",
                &exec_config(),
                cache.into(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .err()
            .unwrap();
        assert!(err.to_string().contains("Invalid config type"));
    }

    #[rstest]
    fn test_execution_factory_constructs_with_retention_and_rejects_wrong_config() {
        let factory = ArcusExecutionClientFactory::new();
        assert_eq!(factory.name(), ARCUS);
        assert_eq!(factory.config_type(), "ArcusExecutionClientConfig");
        assert!(factory.requires_order_retention_on_command_timeout());

        let cache = Rc::new(RefCell::new(Cache::default()));
        let client = factory
            .create(
                TraderId::from("TRADER-001"),
                "ARCUS",
                &exec_config(),
                cache.clone().into(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .unwrap();
        assert_eq!(client.client_id(), ClientId::from("ARCUS"));
        assert_eq!(client.venue(), *ARCUS_VENUE);
        assert_eq!(client.oms_type(), OmsType::Netting);
        assert!(client.retain_unresolved_submissions());
        assert!(client.requires_authoritative_fills());
        assert!(!client.provides_bulk_position_coverage(InstrumentId::from("BTC-USD-PERP.ARCUS")));

        let err = factory
            .create(
                TraderId::from("TRADER-001"),
                "ARCUS",
                &ArcusDataClientConfig::default(),
                cache.into(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .err()
            .unwrap();
        assert!(err.to_string().contains("Invalid config type"));
    }
}
