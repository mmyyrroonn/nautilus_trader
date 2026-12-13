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

//! WebSocket error types for Backpack Exchange.

use nautilus_network::error::SendError;
use thiserror::Error;

/// Errors produced by the Backpack WebSocket client and feed handler.
#[derive(Debug, Error)]
pub enum BackpackWsError {
    #[error("Backpack WebSocket client error: {0}")]
    Client(String),
    #[error("Backpack WebSocket transport send error: {0}")]
    Transport(#[from] SendError),
    #[error("Backpack WebSocket signing error: {0}")]
    Signing(String),
    #[error("Backpack WebSocket decode error: {0}")]
    Decode(String),
    #[error("Backpack WebSocket control timeout: {0}")]
    Timeout(String),
}
