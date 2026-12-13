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

//! Factory types for creating Aster data and execution clients.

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
    common::consts::ASTER,
    config::{AsterDataClientConfig, AsterExecutionClientConfig},
    data::AsterDataClient,
    execution::AsterExecutionClient,
};

/// Factory for creating Aster live data clients.
#[derive(Clone, Debug, Default)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.aster")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.aster", from_py_object)
)]
pub struct AsterDataClientFactory;

impl AsterDataClientFactory {
    /// Creates a new [`AsterDataClientFactory`] instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl DataClientFactory for AsterDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let aster_config = config
            .as_any()
            .downcast_ref::<AsterDataClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for AsterDataClientFactory. Expected AsterDataClientConfig, was {config:?}",
                )
            })?
            .clone();

        let client_id = ClientId::from(name);
        let client = AsterDataClient::new(client_id, aster_config)?;
        Ok(Box::new(client))
    }

    fn name(&self) -> &'static str {
        ASTER
    }

    fn config_type(&self) -> &'static str {
        "AsterDataClientConfig"
    }
}

/// Factory for creating Aster live execution clients.
#[derive(Clone, Debug, Default)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.aster")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.aster", from_py_object)
)]
pub struct AsterExecutionClientFactory;

impl AsterExecutionClientFactory {
    /// Creates a new [`AsterExecutionClientFactory`] instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl ExecutionClientFactory for AsterExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let aster_config = config
            .as_any()
            .downcast_ref::<AsterExecutionClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for AsterExecutionClientFactory. Expected AsterExecutionClientConfig, was {config:?}",
                )
            })?
            .clone();

        let venue = aster_config.resolved_venue();
        let core = ExecutionClientCore::new(
            trader_id,
            ClientId::from(name),
            venue,
            OmsType::Netting,
            aster_config.account_id,
            AccountType::Margin,
            None,
            cache,
        );

        let client = AsterExecutionClient::new(core, aster_config)?;
        Ok(Box::new(client))
    }

    fn name(&self) -> &'static str {
        ASTER
    }

    fn config_type(&self) -> &'static str {
        "AsterExecutionClientConfig"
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
        factories::{ClientConfig, DataClientFactory, ExecutionClientFactory},
        live::runner::replace_data_event_sender,
        messages::DataEvent,
    };
    use nautilus_core::string::secret::SecretString;
    use nautilus_model::identifiers::{AccountId, ClientId, TraderId, Venue};
    use rstest::rstest;

    use super::*;
    use crate::common::consts::{ASTER_CLIENT_ID, ASTER_VENUE};

    const TEST_PRIVATE_KEY: &str =
        "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const TEST_SIGNER: &str = "0xFCAd0B19bB29D4674531d6f115237E16AfCE377c";
    const TEST_USER: &str = "0x1111111111111111111111111111111111111111";

    fn exec_config() -> AsterExecutionClientConfig {
        AsterExecutionClientConfig {
            account_id: AccountId::from("ASTER-001"),
            user_address: Some(TEST_USER.to_string()),
            signer_address: Some(TEST_SIGNER.to_string()),
            signer_private_key: Some(SecretString::from(TEST_PRIVATE_KEY)),
            ..Default::default()
        }
    }

    #[rstest]
    fn test_factory_metadata() {
        let data_factory = AsterDataClientFactory::new();
        assert_eq!(data_factory.name(), ASTER);
        assert_eq!(data_factory.config_type(), "AsterDataClientConfig");

        let exec_factory = AsterExecutionClientFactory::new();
        assert_eq!(exec_factory.name(), ASTER);
        assert_eq!(exec_factory.config_type(), "AsterExecutionClientConfig");
        assert!(exec_factory.requires_order_retention_on_command_timeout());
    }

    #[rstest]
    fn test_data_factory_constructs_and_rejects_wrong_config() {
        let (data_tx, _data_rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        replace_data_event_sender(data_tx);

        let factory = AsterDataClientFactory::new();
        let cache = Rc::new(RefCell::new(Cache::default()));
        let clock = Rc::new(RefCell::new(VirtualClock::new()));

        let data_client = factory
            .create(
                ASTER_CLIENT_ID.as_str(),
                &AsterDataClientConfig::default(),
                cache.clone().into(),
                clock.clone(),
            )
            .expect("data client should construct");
        assert_eq!(data_client.client_id(), *ASTER_CLIENT_ID);
        assert_eq!(data_client.venue(), Some(*ASTER_VENUE));
        assert!(!data_client.is_connected());

        let wrong_err = factory
            .create(
                ASTER_CLIENT_ID.as_str(),
                &exec_config(),
                cache.into(),
                clock,
            )
            .err()
            .expect("wrong config type must fail");
        assert!(wrong_err.to_string().contains("Invalid config type"));
    }

    #[rstest]
    fn test_exec_factory_constructs_and_rejects_wrong_config() {
        let factory = AsterExecutionClientFactory::new();
        let cache = Rc::new(RefCell::new(Cache::default()));

        let client = factory
            .create(
                TraderId::from("TRADER-001"),
                ASTER_CLIENT_ID.as_str(),
                &exec_config(),
                cache.clone().into(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .expect("execution client should construct");

        assert_eq!(client.client_id(), *ASTER_CLIENT_ID);
        assert_eq!(client.venue(), *ASTER_VENUE);
        assert_eq!(client.account_id(), AccountId::from("ASTER-001"));
        assert!(!client.is_connected());

        let wrong_err = factory
            .create(
                TraderId::from("TRADER-001"),
                ASTER_CLIENT_ID.as_str(),
                &AsterDataClientConfig::default(),
                cache.into(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .err()
            .expect("wrong config type must fail");
        assert!(wrong_err.to_string().contains("Invalid config type"));
    }

    #[rstest]
    fn test_factories_respect_custom_venue_and_client_id() {
        let (data_tx, _data_rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        replace_data_event_sender(data_tx);

        let venue = Venue::from("ASTER_CUSTOM");
        let data_config = AsterDataClientConfig {
            venue: Some(venue),
            ..Default::default()
        };
        let mut execution_config = exec_config();
        execution_config.venue = Some(venue);
        execution_config.account_id = AccountId::from("ASTER_CUSTOM-001");

        let cache = Rc::new(RefCell::new(Cache::default()));
        let data_client = AsterDataClientFactory::new()
            .create(
                "ASTER-DATA-CUSTOM",
                &data_config,
                cache.clone().into(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .expect("custom data client should construct");
        let exec_client = AsterExecutionClientFactory::new()
            .create(
                TraderId::from("TRADER-001"),
                "ASTER-EXEC-CUSTOM",
                &execution_config,
                cache.into(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .expect("custom execution client should construct");

        assert_eq!(data_client.client_id(), ClientId::from("ASTER-DATA-CUSTOM"));
        assert_eq!(data_client.venue(), Some(venue));
        assert_eq!(exec_client.client_id(), ClientId::from("ASTER-EXEC-CUSTOM"));
        assert_eq!(exec_client.venue(), venue);
        assert_eq!(
            exec_client.account_id(),
            AccountId::from("ASTER_CUSTOM-001")
        );
    }

    #[rstest]
    fn test_config_implements_client_config() {
        let boxed: Box<dyn ClientConfig> = Box::new(exec_config());
        assert!(
            boxed
                .as_any()
                .downcast_ref::<AsterExecutionClientConfig>()
                .is_some()
        );
    }
}
