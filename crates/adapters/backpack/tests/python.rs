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

#![cfg(feature = "python")]

use nautilus_backpack::python::backpack;
use pyo3::{prelude::*, types::PyDict};

#[test]
fn test_python_module_exports_and_config_validation() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "backpack").unwrap();
        backpack(&module).unwrap();

        assert_eq!(
            module
                .getattr("BACKPACK")
                .unwrap()
                .extract::<String>()
                .unwrap(),
            "BACKPACK"
        );
        assert!(module.getattr("BACKPACK_CLIENT_ID").is_ok());
        assert!(module.getattr("BACKPACK_VENUE").is_ok());

        let env_cls = module.getattr("BackpackEnvironment").unwrap();
        assert!(env_cls.getattr("MAINNET").is_ok());

        let data_cfg_cls = module.getattr("BackpackDataClientConfig").unwrap();
        let data_cfg = data_cfg_cls.call0().unwrap();
        assert_eq!(
            data_cfg
                .getattr("depth_snapshot_limit")
                .unwrap()
                .extract::<u32>()
                .unwrap(),
            100
        );

        let bad_kwargs = PyDict::new(py);
        bad_kwargs.set_item("depth_snapshot_limit", 7).unwrap();
        assert!(data_cfg_cls.call((), Some(&bad_kwargs)).is_err());

        let exec_cfg_cls = module.getattr("BackpackExecutionClientConfig").unwrap();
        let exec_cfg = exec_cfg_cls.call0().unwrap();
        assert_eq!(
            exec_cfg
                .getattr("window_ms")
                .unwrap()
                .extract::<u64>()
                .unwrap(),
            5_000
        );

        let bad_win = PyDict::new(py);
        bad_win.set_item("window_ms", 60_001).unwrap();
        assert!(exec_cfg_cls.call((), Some(&bad_win)).is_err());

        let data_factory = module
            .getattr("BackpackDataClientFactory")
            .unwrap()
            .call0()
            .unwrap();
        assert_eq!(
            data_factory
                .call_method0("name")
                .unwrap()
                .extract::<String>()
                .unwrap(),
            "BACKPACK"
        );

        let exec_factory = module
            .getattr("BackpackExecutionClientFactory")
            .unwrap()
            .call0()
            .unwrap();
        assert_eq!(
            exec_factory
                .call_method0("name")
                .unwrap()
                .extract::<String>()
                .unwrap(),
            "BACKPACK"
        );
    });
}
