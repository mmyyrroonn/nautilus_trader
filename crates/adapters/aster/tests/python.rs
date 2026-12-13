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

//! Offline PyO3 surface tests for `nautilus_trader.adapters.aster`.

#![cfg(feature = "python")]

use nautilus_aster::{
    common::{
        consts::{ASTER, ASTER_CLIENT_ID, ASTER_VENUE},
        enums::AsterEnvironment,
    },
    config::{AsterDataClientConfig, AsterExecutionClientConfig},
    factories::{AsterDataClientFactory, AsterExecutionClientFactory},
};
use nautilus_common::{live::runner::replace_data_event_sender, messages::DataEvent};
use nautilus_live::config::InstrumentProviderConfig;
use nautilus_model::identifiers::{ClientId, Venue};
use nautilus_system::get_global_pyo3_registry;
use pyo3::{
    Bound, Python,
    exceptions::PyValueError,
    types::{PyAnyMethods, PyDict, PyDictMethods, PyModule, PyModuleMethods},
};
use rstest::rstest;

fn scratch_module(py: Python<'_>) -> Bound<'_, PyModule> {
    let module = PyModule::new(py, "aster").expect("scratch module");
    module.add_class::<AsterEnvironment>().unwrap();
    module.add_class::<AsterDataClientConfig>().unwrap();
    module.add_class::<AsterDataClientFactory>().unwrap();
    module.add_class::<AsterExecutionClientConfig>().unwrap();
    module.add_class::<AsterExecutionClientFactory>().unwrap();
    module
}

#[rstest]
fn test_python_module_registers_surface_and_global_extractors() {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);

    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "aster").expect("aster module");
        nautilus_aster::python::aster(&module).expect("aster pymodule registers");

        assert_eq!(
            module
                .getattr("ASTER")
                .unwrap()
                .extract::<String>()
                .unwrap(),
            ASTER
        );
        assert_eq!(
            module
                .getattr("ASTER_CLIENT_ID")
                .unwrap()
                .extract::<ClientId>()
                .unwrap(),
            *ASTER_CLIENT_ID
        );
        assert_eq!(
            module
                .getattr("ASTER_VENUE")
                .unwrap()
                .extract::<Venue>()
                .unwrap(),
            *ASTER_VENUE
        );

        let registry = get_global_pyo3_registry();
        let data_factory_py = module
            .getattr("AsterDataClientFactory")
            .unwrap()
            .call0()
            .unwrap();
        let exec_factory_py = module
            .getattr("AsterExecutionClientFactory")
            .unwrap()
            .call0()
            .unwrap();
        let data_config_py = module
            .getattr("AsterDataClientConfig")
            .unwrap()
            .call0()
            .unwrap();
        let exec_config_py = module
            .getattr("AsterExecutionClientConfig")
            .unwrap()
            .call0()
            .unwrap();

        let data_factory = registry
            .extract_factory(py, data_factory_py.unbind())
            .expect("data factory extracted");
        assert_eq!(data_factory.name(), ASTER);

        let exec_factory = registry
            .extract_exec_factory(py, exec_factory_py.unbind())
            .expect("exec factory extracted");
        assert_eq!(exec_factory.name(), ASTER);
        assert!(exec_factory.requires_order_retention_on_command_timeout());

        let data_config = registry
            .extract_config(py, data_config_py.unbind())
            .expect("data config extracted");
        assert!(
            data_config
                .as_any()
                .downcast_ref::<AsterDataClientConfig>()
                .is_some()
        );

        let exec_config = registry
            .extract_config(py, exec_config_py.unbind())
            .expect("exec config extracted");
        assert!(
            exec_config
                .as_any()
                .downcast_ref::<AsterExecutionClientConfig>()
                .is_some()
        );
    });
}

#[rstest]
fn test_python_configs_defaults_redaction_and_validation() {
    Python::initialize();
    Python::attach(|py| {
        let module = scratch_module(py);

        let data_cfg = module
            .getattr("AsterDataClientConfig")
            .unwrap()
            .call0()
            .unwrap();
        assert_eq!(
            data_cfg
                .getattr("environment")
                .unwrap()
                .extract::<AsterEnvironment>()
                .unwrap(),
            AsterEnvironment::Mainnet
        );
        assert_eq!(
            data_cfg
                .getattr("update_instruments_interval_mins")
                .unwrap()
                .extract::<u64>()
                .unwrap(),
            0
        );
        assert!(
            !data_cfg
                .getattr("has_proxy_url")
                .unwrap()
                .extract::<bool>()
                .unwrap()
        );

        // Secrets must never appear in __repr__ and must not be exposed via getters.
        let kwargs = PyDict::new(py);
        kwargs
            .set_item("signer_private_key", "0xdeadbeefdeadbeefdeadbeef")
            .unwrap();
        kwargs
            .set_item("proxy_url", "http://user:supersecret@127.0.0.1:8080")
            .unwrap();
        let exec_cfg = module
            .getattr("AsterExecutionClientConfig")
            .unwrap()
            .call((), Some(&kwargs))
            .unwrap();
        assert!(
            exec_cfg
                .getattr("has_explicit_credentials")
                .unwrap()
                .extract::<bool>()
                .unwrap()
        );
        assert!(
            exec_cfg
                .getattr("has_proxy_url")
                .unwrap()
                .extract::<bool>()
                .unwrap()
        );
        let repr = exec_cfg.repr().unwrap().to_string();
        assert!(!repr.contains("deadbeef"), "{repr}");
        assert!(!repr.contains("supersecret"), "{repr}");
        assert!(exec_cfg.getattr("signer_private_key").is_err());

        // Foreign venue in load_ids raises ValueError on construction.
        let bad_provider = InstrumentProviderConfig {
            load_all: false,
            load_ids: Some(vec!["BTCUSDT-PERP.BINANCE".to_string()]),
            ..Default::default()
        };
        let bad_kwargs = PyDict::new(py);
        bad_kwargs
            .set_item("instrument_provider", bad_provider)
            .unwrap();
        let err = module
            .getattr("AsterDataClientConfig")
            .unwrap()
            .call((), Some(&bad_kwargs))
            .expect_err("foreign load_ids must fail");
        assert!(err.is_instance_of::<PyValueError>(py));

        // Factories return "ASTER" from .name().
        let df = module
            .getattr("AsterDataClientFactory")
            .unwrap()
            .call0()
            .unwrap();
        let ef = module
            .getattr("AsterExecutionClientFactory")
            .unwrap()
            .call0()
            .unwrap();
        assert_eq!(
            df.call_method0("name")
                .unwrap()
                .extract::<String>()
                .unwrap(),
            ASTER
        );
        assert_eq!(
            ef.call_method0("name")
                .unwrap()
                .extract::<String>()
                .unwrap(),
            ASTER
        );
    });
}
