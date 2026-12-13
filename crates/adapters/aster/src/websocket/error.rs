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

//! Aster WebSocket error types.

use thiserror::Error;

/// Error returned by Aster WebSocket operations.
#[derive(Debug, Error)]
pub enum AsterWsError {
    /// Transport or connection failure.
    #[error("Aster WebSocket transport error: {0}")]
    Transport(String),
    /// Message serialization or deserialization failure.
    #[error("Aster WebSocket parse error: {0}")]
    Parse(String),
    /// WebSocket send failure.
    #[error("Aster WebSocket send error: {0}")]
    Send(String),
    /// Client not connected.
    #[error("Aster WebSocket client is not connected")]
    NotConnected,
    /// Upstream HTTP failure (e.g. listen key lifecycle).
    #[error("Aster HTTP error: {0}")]
    Http(#[from] crate::http::AsterHttpError),
}

/// Result alias for Aster WebSocket operations.
pub type AsterWsResult<T> = Result<T, AsterWsError>;
