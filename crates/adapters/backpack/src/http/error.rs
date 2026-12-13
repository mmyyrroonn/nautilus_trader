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

//! HTTP error classification for Backpack Exchange REST calls.

use std::time::Duration;

use nautilus_network::http::HttpClientError;
use thiserror::Error;

/// Result alias for Backpack HTTP operations.
pub type BackpackHttpResult<T> = Result<T, BackpackHttpError>;

/// Errors returned by the Backpack Exchange REST client.
#[derive(Clone, Debug, Error)]
pub enum BackpackHttpError {
    /// Missing or invalid local credentials.
    #[error("Backpack credentials error: {0}")]
    Credentials(String),
    /// Local parameter or domain validation error before transport dispatch.
    #[error("Backpack request validation error: {0}")]
    Validation(String),
    /// Network or transport layer error (outcome may be ambiguous for mutations).
    #[error("Backpack HTTP transport error: {message}")]
    Transport { message: String, retryable: bool },
    /// Venue returned a non-success HTTP status.
    #[error("Backpack API error (status={status}, code={code:?}): {message}")]
    Venue {
        status: u16,
        code: Option<String>,
        message: String,
        retry_after: Option<Duration>,
    },
    /// Response JSON or domain decoding failed.
    #[error("Backpack response decode error: {0}")]
    Decode(String),
    /// Request exceeded retry budget or was canceled.
    #[error("Backpack HTTP request failed: {0}")]
    Timeout(String),
}

impl From<HttpClientError> for BackpackHttpError {
    fn from(err: HttpClientError) -> Self {
        let retryable = matches!(
            err,
            HttpClientError::TimeoutError(_) | HttpClientError::TransportError(_)
        );
        Self::Transport {
            message: err.to_string(),
            retryable,
        }
    }
}

impl BackpackHttpError {
    /// Returns whether this error is safe to retry for idempotent read operations.
    #[must_use]
    pub fn is_retryable_read(&self) -> bool {
        match self {
            Self::Transport { retryable, .. } => *retryable,
            Self::Venue { status, code, .. } => {
                *status == 429
                    || *status == 408
                    || (500..600).contains(status)
                    || matches!(
                        code.as_deref(),
                        Some("TOO_MANY_REQUESTS" | "SERVER_ERROR" | "TIMEOUT" | "MAINTENANCE")
                    )
            }
            _ => false,
        }
    }

    /// Returns whether the venue definitively rejected the command (as opposed to an
    /// ambiguous transport/408/5xx failure whose execution outcome is unknown).
    ///
    /// Backpack rate-limit (`429 / TOO_MANY_REQUESTS`) responses reject before order
    /// processing, so they are definitive rejections for mutations.
    #[must_use]
    pub fn is_definitive_rejection(&self) -> bool {
        match self {
            Self::Venue { status, code, .. } => {
                ((400..500).contains(status) && *status != 408)
                    || matches!(code.as_deref(), Some("TOO_MANY_REQUESTS"))
            }
            _ => false,
        }
    }

    /// Returns whether the venue indicated a resource was not found (e.g. resting order already closed).
    #[must_use]
    pub fn is_not_found(&self) -> bool {
        match self {
            Self::Venue { status: 404, .. } => true,
            Self::Venue {
                code: Some(code), ..
            } => code == "RESOURCE_NOT_FOUND",
            _ => false,
        }
    }

    /// Returns whether a venue order rejection was caused by `postOnly` crossing the book.
    #[must_use]
    pub fn is_post_only_rejection(&self) -> bool {
        match self {
            Self::Venue { code, message, .. } => {
                let msg = message.to_ascii_lowercase();
                msg.contains("post only")
                    || msg.contains("post_only")
                    || msg.contains("postonly")
                    || msg.contains("immediately match")
                    || msg.contains("would match")
                    || matches!(code.as_deref(), Some("INVALID_ORDER") if msg.contains("maker"))
            }
            _ => false,
        }
    }

    /// Returns any explicit `Retry-After` delay supplied by the venue.
    #[must_use]
    pub const fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Venue { retry_after, .. } => *retry_after,
            _ => None,
        }
    }
}

/// Parses Backpack API error payloads (`{"code": "...", "message": "..."}`).
#[must_use]
pub fn parse_venue_error(
    status: u16,
    body: &[u8],
    retry_after: Option<Duration>,
) -> BackpackHttpError {
    #[derive(serde::Deserialize)]
    struct ApiErrorBody {
        code: Option<String>,
        message: Option<String>,
    }

    if let Ok(parsed) = serde_json::from_slice::<ApiErrorBody>(body) {
        let message = parsed.message.filter(|m| !m.is_empty()).unwrap_or_else(|| {
            parsed
                .code
                .clone()
                .unwrap_or_else(|| format!("HTTP {status}"))
        });
        return BackpackHttpError::Venue {
            status,
            code: parsed.code,
            message,
            retry_after,
        };
    }

    let raw = String::from_utf8_lossy(body);
    let snippet: String = raw.chars().take(256).collect();
    BackpackHttpError::Venue {
        status,
        code: None,
        message: if snippet.is_empty() {
            format!("HTTP {status}")
        } else {
            snippet
        },
        retry_after,
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_definitive_rejection_classifies_429_as_rejected_and_408_5xx_as_ambiguous() {
        let rate_limited = parse_venue_error(
            429,
            br#"{"code":"TOO_MANY_REQUESTS","message":"Rate limit exceeded"}"#,
            None,
        );
        assert!(rate_limited.is_definitive_rejection());
        assert!(rate_limited.is_retryable_read());

        let timeout = parse_venue_error(408, br#"{"code":"TIMEOUT","message":"Timed out"}"#, None);
        assert!(!timeout.is_definitive_rejection());

        let server_err = parse_venue_error(503, br#"{"message":"unavailable"}"#, None);
        assert!(!server_err.is_definitive_rejection());

        let transport = BackpackHttpError::Transport {
            message: "connection reset".to_string(),
            retryable: true,
        };
        assert!(!transport.is_definitive_rejection());
    }

    #[rstest]
    fn test_mainnet_wire_error_fixtures_classification() {
        // Observed live on Backpack mainnet for crossed postOnly=true LIMIT GTC.
        let crossed_post_only = parse_venue_error(
            400,
            br#"{"code":"INVALID_ORDER","message":"Order would immediately match and take"}"#,
            None,
        );
        assert!(crossed_post_only.is_definitive_rejection());
        assert!(crossed_post_only.is_post_only_rejection());
        assert!(!crossed_post_only.is_not_found());

        // Observed live on Backpack mainnet for duplicate DELETE /api/v1/order.
        let dup_cancel = parse_venue_error(
            400,
            br#"{"code":"INVALID_CLIENT_REQUEST","message":"Order not found"}"#,
            None,
        );
        assert!(dup_cancel.is_definitive_rejection());
        assert!(!dup_cancel.is_post_only_rejection());
        assert!(!dup_cancel.is_not_found());

        // Observed live on Backpack mainnet for GET /api/v1/order on a closed order.
        let closed_query = parse_venue_error(
            404,
            br#"{"code":"RESOURCE_NOT_FOUND","message":"Not Found"}"#,
            None,
        );
        assert!(closed_query.is_not_found());
        assert!(closed_query.is_definitive_rejection());
    }
}
