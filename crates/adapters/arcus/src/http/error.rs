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

//! Error types for the Arcus REST transport.

/// Distinguishes definite rejections from writes whose outcome requires reconciliation.
#[derive(Debug, thiserror::Error)]
pub enum ArcusHttpError {
    #[error("Arcus request rejected ({status}): {message}")]
    Rejected { status: u16, message: String },
    #[error("Arcus rate limited; retry after {retry_after_ms} ms ({reason})")]
    RateLimited { retry_after_ms: u64, reason: String },
    #[error("Arcus write outcome is unknown: {0}")]
    UnknownOutcome(String),
    #[error("Arcus transport failed: {0}")]
    Transport(String),
    #[error("Arcus response decoding failed: {0}")]
    Decode(String),
    #[error("Arcus request validation failed: {0}")]
    Validation(String),
    #[error("Arcus reconciliation incomplete: {0}")]
    Incomplete(String),
}

/// Result returned by the Arcus REST transport.
pub type ArcusHttpResult<T> = Result<T, ArcusHttpError>;
