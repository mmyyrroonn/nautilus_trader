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

//! Python bindings for the Backpack Exchange adapter.

#![expect(
    clippy::missing_errors_doc,
    reason = "errors documented on underlying Rust methods"
)]

pub mod config;
pub mod factories;

use nautilus_common::factories::{ClientConfig, DataClientFactory, ExecutionClientFactory};
use nautilus_core::{
    python::{to_pyruntime_err, to_pyvalue_err},
    register_pyo3_constants,
};
use nautilus_system::get_global_pyo3_registry;
use pyo3::prelude::*;

use crate::{
    common::{
        consts::{BACKPACK, BACKPACK_CLIENT_ID, BACKPACK_VENUE},
        enums::BackpackEnvironment,
    },
    config::{BackpackDataClientConfig, BackpackExecutionClientConfig},
    factories::{BackpackDataClientFactory, BackpackExecutionClientFactory},
};

#[expect(clippy::needless_pass_by_value)]
fn extract_backpack_data_factory(
    py: Python<'_>,
    factory: Py<PyAny>,
) -> PyResult<Box<dyn DataClientFactory>> {
    match factory.extract::<BackpackDataClientFactory>(py) {
        Ok(f) => Ok(Box::new(f)),
        Err(e) => Err(to_pyvalue_err(format!(
            "Failed to extract BackpackDataClientFactory: {e}"
        ))),
    }
}

#[expect(clippy::needless_pass_by_value)]
fn extract_backpack_exec_factory(
    py: Python<'_>,
    factory: Py<PyAny>,
) -> PyResult<Box<dyn ExecutionClientFactory>> {
    match factory.extract::<BackpackExecutionClientFactory>(py) {
        Ok(f) => Ok(Box::new(f)),
        Err(e) => Err(to_pyvalue_err(format!(
            "Failed to extract BackpackExecutionClientFactory: {e}"
        ))),
    }
}

#[expect(clippy::needless_pass_by_value)]
fn extract_backpack_data_config(
    py: Python<'_>,
    config: Py<PyAny>,
) -> PyResult<Box<dyn ClientConfig>> {
    match config.extract::<BackpackDataClientConfig>(py) {
        Ok(c) => Ok(Box::new(c)),
        Err(e) => Err(to_pyvalue_err(format!(
            "Failed to extract BackpackDataClientConfig: {e}"
        ))),
    }
}

#[expect(clippy::needless_pass_by_value)]
fn extract_backpack_exec_config(
    py: Python<'_>,
    config: Py<PyAny>,
) -> PyResult<Box<dyn ClientConfig>> {
    match config.extract::<BackpackExecutionClientConfig>(py) {
        Ok(c) => Ok(Box::new(c)),
        Err(e) => Err(to_pyvalue_err(format!(
            "Failed to extract BackpackExecutionClientConfig: {e}"
        ))),
    }
}

/// Exposed through `nautilus_trader.adapters.backpack`.
#[pymodule]
pub fn backpack(m: &Bound<'_, PyModule>) -> PyResult<()> {
    register_pyo3_constants!(
        "nautilus_trader.adapters.backpack",
        m,
        BACKPACK,
        BACKPACK_CLIENT_ID = *BACKPACK_CLIENT_ID,
        BACKPACK_VENUE = *BACKPACK_VENUE,
    );
    m.add_class::<BackpackEnvironment>()?;
    m.add_class::<BackpackDataClientConfig>()?;
    m.add_class::<BackpackDataClientFactory>()?;
    m.add_class::<BackpackExecutionClientConfig>()?;
    m.add_class::<BackpackExecutionClientFactory>()?;

    let registry = get_global_pyo3_registry();

    if let Err(e) =
        registry.register_factory_extractor(BACKPACK.to_string(), extract_backpack_data_factory)
    {
        return Err(to_pyruntime_err(format!(
            "Failed to register Backpack data factory extractor: {e}"
        )));
    }

    if let Err(e) = registry
        .register_exec_factory_extractor(BACKPACK.to_string(), extract_backpack_exec_factory)
    {
        return Err(to_pyruntime_err(format!(
            "Failed to register Backpack exec factory extractor: {e}"
        )));
    }

    if let Err(e) = registry.register_config_extractor(
        "BackpackDataClientConfig".to_string(),
        extract_backpack_data_config,
    ) {
        return Err(to_pyruntime_err(format!(
            "Failed to register Backpack data config extractor: {e}"
        )));
    }

    if let Err(e) = registry.register_config_extractor(
        "BackpackExecutionClientConfig".to_string(),
        extract_backpack_exec_config,
    ) {
        return Err(to_pyruntime_err(format!(
            "Failed to register Backpack exec config extractor: {e}"
        )));
    }

    Ok(())
}
