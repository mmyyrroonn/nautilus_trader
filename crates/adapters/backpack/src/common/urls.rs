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

//! Backpack Exchange URL resolution helpers.

use crate::common::{
    consts::{BACKPACK_HTTP_URL, BACKPACK_WS_URL},
    enums::BackpackEnvironment,
};

/// Returns the official REST base URL for the selected environment.
#[must_use]
pub const fn backpack_http_base_url(environment: BackpackEnvironment) -> &'static str {
    match environment {
        BackpackEnvironment::Mainnet => BACKPACK_HTTP_URL,
    }
}

/// Returns the official WebSocket URL for the selected environment.
#[must_use]
pub const fn backpack_ws_url(environment: BackpackEnvironment) -> &'static str {
    match environment {
        BackpackEnvironment::Mainnet => BACKPACK_WS_URL,
    }
}
