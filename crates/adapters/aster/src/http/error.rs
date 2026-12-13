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

//! Aster HTTP error types and venue code classifiers.

use std::fmt::Display;

use nautilus_network::http::error::HttpClientError;

/// Rate limit exceeded (`TOO_MANY_REQUESTS`).
pub const ASTER_CODE_TOO_MANY_REQUESTS: i64 = -1003;
/// Execution status unknown (`UNEXPECTED_RESP`).
pub const ASTER_CODE_UNEXPECTED_RESP: i64 = -1006;
/// Execution status unknown (`TIMEOUT`).
pub const ASTER_CODE_TIMEOUT: i64 = -1007;
/// Signature rejected (`INVALID_SIGNATURE`).
pub const ASTER_CODE_INVALID_SIGNATURE: i64 = -1022;
/// Listen key rejected (`INVALID_LISTEN_KEY`).
pub const ASTER_CODE_INVALID_LISTEN_KEY: i64 = -1125;
/// New order rejected (`NEW_ORDER_REJECTED`).
pub const ASTER_CODE_NEW_ORDER_REJECTED: i64 = -2010;
/// Cancel rejected (`CANCEL_REJECTED`).
pub const ASTER_CODE_CANCEL_REJECTED: i64 = -2011;
/// Order does not exist (`NO_SUCH_ORDER`).
pub const ASTER_CODE_NO_SUCH_ORDER: i64 = -2013;
/// Balance insufficient (`BALANCE_NOT_SUFFICIENT`).
pub const ASTER_CODE_BALANCE_NOT_SUFFICIENT: i64 = -2018;
/// Margin insufficient (`MARGIN_NOT_SUFFICIENT`).
pub const ASTER_CODE_MARGIN_NOT_SUFFICIENT: i64 = -2019;
/// Order would immediately trigger / match (`ORDER_WOULD_IMMEDIATELY_TRIGGER`).
pub const ASTER_CODE_ORDER_WOULD_IMMEDIATELY_TRIGGER: i64 = -2021;
/// Order notional below minimum (`MIN_NOTIONAL`).
pub const ASTER_CODE_MIN_NOTIONAL: i64 = -4164;
/// Nonce outside accepted window or already used (`Nonce Expired`).
pub const ASTER_CODE_NONCE_EXPIRED: i64 = -4225;
/// Post-only order would execute as taker (`POST_ONLY_REJECTED`).
pub const ASTER_CODE_POST_ONLY_REJECTED: i64 = -5022;
/// Master wallet has never deposited (`UNFUNDED_WALLET`).
pub const ASTER_CODE_UNFUNDED_WALLET: i64 = -5050;

/// Aster error codes documented as "execution status unknown".
pub const ASTER_EXECUTION_STATUS_UNKNOWN_CODES: [i64; 2] =
    [ASTER_CODE_UNEXPECTED_RESP, ASTER_CODE_TIMEOUT];

/// Aster HTTP client error.
#[derive(Debug)]
pub enum AsterHttpError {
    /// No signing credentials were configured for an authenticated request.
    MissingCredentials,
    /// Structured `{code, msg}` error payload returned by Aster.
    ///
    /// Display preserves `"Aster error {code}: ..."` / `"Aster error {code} (HTTP {status}): ..."`
    /// so downstream rejection classifiers can extract the exact negative venue code.
    AsterError {
        /// Negative Aster error code.
        code: i64,
        /// Error message from Aster.
        message: String,
        /// Non-2xx HTTP status if applicable.
        status: Option<u16>,
    },
    /// Request signing failed before dispatch.
    SigningError(String),
    /// JSON parsing or serialization error.
    JsonError(String),
    /// Local request validation error raised before dispatch.
    ValidationError(String),
    /// Network or connection error.
    NetworkError(String),
    /// Request timed out.
    Timeout(String),
    /// Unexpected HTTP status without a structured Aster error body.
    UnexpectedStatus {
        /// HTTP status code.
        status: u16,
        /// Truncated response body.
        body: String,
    },
}

impl Display for AsterHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingCredentials => write!(f, "Missing Aster signing credentials"),
            Self::AsterError {
                code,
                message,
                status: Some(status),
            } => write!(f, "Aster error {code} (HTTP {status}): {message}"),
            Self::AsterError { code, message, .. } => write!(f, "Aster error {code}: {message}"),
            Self::SigningError(msg) => write!(f, "Signing error: {msg}"),
            Self::JsonError(msg) => write!(f, "JSON error: {msg}"),
            Self::ValidationError(msg) => write!(f, "Validation error: {msg}"),
            Self::NetworkError(msg) => write!(f, "Network error: {msg}"),
            Self::Timeout(msg) => write!(f, "Timeout: {msg}"),
            Self::UnexpectedStatus { status, body } => {
                write!(f, "Unexpected status {status}: {body}")
            }
        }
    }
}

impl std::error::Error for AsterHttpError {}

impl AsterHttpError {
    /// Returns the negative Aster error code when present.
    #[must_use]
    pub const fn code(&self) -> Option<i64> {
        match self {
            Self::AsterError { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// Returns whether the venue explicitly reported "execution status unknown".
    #[must_use]
    pub fn is_execution_status_unknown(&self) -> bool {
        self.code()
            .is_some_and(|code| ASTER_EXECUTION_STATUS_UNKNOWN_CODES.contains(&code))
    }

    /// Returns whether the outcome of a non-idempotent mutation (POST/DELETE) is ambiguous.
    ///
    /// True for transport faults, timeouts, undecodable responses, `5xx`/`408` statuses (even
    /// carrying a structured JSON body), and `-1006`/`-1007`. Ambiguous submissions must never
    /// be terminalized locally as rejected and must never be automatically resent.
    #[must_use]
    pub fn is_ambiguous_execution(&self) -> bool {
        match self {
            Self::NetworkError(_) | Self::Timeout(_) | Self::JsonError(_) => true,
            Self::UnexpectedStatus { status, .. } => *status >= 500 || *status == 408,
            Self::AsterError {
                status: Some(status),
                ..
            } if *status >= 500 || *status == 408 => true,
            Self::AsterError { .. } => self.is_execution_status_unknown(),
            Self::MissingCredentials | Self::SigningError(_) | Self::ValidationError(_) => false,
        }
    }

    /// Returns whether the error failed locally before leaving the process.
    #[must_use]
    pub const fn is_local_failure(&self) -> bool {
        matches!(
            self,
            Self::MissingCredentials | Self::SigningError(_) | Self::ValidationError(_)
        )
    }

    /// Returns whether Aster returned a definitive non-ambiguous rejection.
    #[must_use]
    pub fn is_venue_rejection(&self) -> bool {
        matches!(self, Self::AsterError { .. }) && !self.is_ambiguous_execution()
    }

    /// Returns whether the venue rate-limited the request.
    #[must_use]
    pub fn is_rate_limited(&self) -> bool {
        self.code() == Some(ASTER_CODE_TOO_MANY_REQUESTS)
            || matches!(self, Self::UnexpectedStatus { status: 429, .. })
    }

    /// Returns whether the request failed authentication.
    #[must_use]
    pub fn is_auth_failure(&self) -> bool {
        matches!(
            self.code(),
            Some(
                ASTER_CODE_NONCE_EXPIRED
                    | ASTER_CODE_INVALID_SIGNATURE
                    | ASTER_CODE_INVALID_LISTEN_KEY
                    | ASTER_CODE_UNFUNDED_WALLET
            )
        )
    }

    /// Returns whether the venue reported the order as unknown.
    #[must_use]
    pub fn is_unknown_order(&self) -> bool {
        matches!(
            self.code(),
            Some(ASTER_CODE_CANCEL_REJECTED | ASTER_CODE_NO_SUCH_ORDER)
        )
    }

    /// Returns whether the error indicates a post-only order would have crossed immediately.
    ///
    /// Callers must combine this with `order.is_post_only()` because `-2021` is shared with
    /// immediate-trigger rejections on conditional orders.
    #[must_use]
    pub fn is_post_only_code(&self) -> bool {
        matches!(
            self.code(),
            Some(ASTER_CODE_ORDER_WOULD_IMMEDIATELY_TRIGGER | ASTER_CODE_POST_ONLY_REJECTED)
        )
    }

    /// Returns whether the error is a transient transport failure safe to retry on `GET`.
    #[must_use]
    pub const fn is_retryable_transport(&self) -> bool {
        matches!(self, Self::NetworkError(_) | Self::Timeout(_))
    }

    /// Returns whether the error is safe to retry on an idempotent signed `GET` (which re-signs
    /// with a fresh nonce per attempt).
    #[must_use]
    pub const fn is_retryable_signed_get(&self) -> bool {
        self.is_retryable_transport()
            || matches!(
                self,
                Self::AsterError {
                    code: ASTER_CODE_NONCE_EXPIRED,
                    ..
                }
            )
    }
}

impl From<serde_json::Error> for AsterHttpError {
    fn from(err: serde_json::Error) -> Self {
        Self::JsonError(err.to_string())
    }
}

impl From<HttpClientError> for AsterHttpError {
    fn from(err: HttpClientError) -> Self {
        match err {
            HttpClientError::TimeoutError(msg) => Self::Timeout(msg),
            HttpClientError::InvalidProxy(msg)
            | HttpClientError::ClientBuildError(msg)
            | HttpClientError::TransportError(msg)
            | HttpClientError::Error(msg) => Self::NetworkError(msg),
        }
    }
}

/// Result alias for Aster HTTP operations.
pub type AsterHttpResult<T> = Result<T, AsterHttpError>;

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn venue_error(code: i64, status: Option<u16>) -> AsterHttpError {
        AsterHttpError::AsterError {
            code,
            message: "test".to_string(),
            status,
        }
    }

    #[rstest]
    fn test_display_preserves_consumer_error_envelope() {
        let e1 = AsterHttpError::AsterError {
            code: -2027,
            message: "Exceeded the maximum allowable position at current leverage.".to_string(),
            status: None,
        };
        assert_eq!(
            e1.to_string(),
            "Aster error -2027: Exceeded the maximum allowable position at current leverage."
        );

        let e2 = AsterHttpError::AsterError {
            code: -4028,
            message: "Leverage not valid.".to_string(),
            status: Some(400),
        };
        assert_eq!(
            e2.to_string(),
            "Aster error -4028 (HTTP 400): Leverage not valid."
        );
    }

    #[rstest]
    #[case(ASTER_CODE_UNEXPECTED_RESP)]
    #[case(ASTER_CODE_TIMEOUT)]
    fn test_execution_status_unknown_is_ambiguous_not_rejection(#[case] code: i64) {
        let err = venue_error(code, Some(400));
        assert!(err.is_execution_status_unknown());
        assert!(err.is_ambiguous_execution());
        assert!(!err.is_venue_rejection());
        assert!(!err.is_retryable_transport());
    }

    #[rstest]
    #[case(500, true)]
    #[case(502, true)]
    #[case(503, true)]
    #[case(408, true)]
    #[case(400, false)]
    #[case(429, false)]
    fn test_structured_error_under_5xx_or_408_is_ambiguous(
        #[case] status: u16,
        #[case] expected: bool,
    ) {
        let err = venue_error(-1000, Some(status));
        assert_eq!(err.is_ambiguous_execution(), expected);
        assert_eq!(err.is_venue_rejection(), !expected);
    }

    #[rstest]
    fn test_local_failures_are_not_ambiguous() {
        assert!(!AsterHttpError::MissingCredentials.is_ambiguous_execution());
        assert!(!AsterHttpError::SigningError("bad".to_string()).is_ambiguous_execution());
        assert!(!AsterHttpError::ValidationError("bad".to_string()).is_ambiguous_execution());
        assert!(AsterHttpError::ValidationError("bad".to_string()).is_local_failure());
    }

    #[rstest]
    fn test_post_only_and_auth_and_unknown_order_classifiers() {
        assert!(
            venue_error(ASTER_CODE_ORDER_WOULD_IMMEDIATELY_TRIGGER, Some(400)).is_post_only_code()
        );
        assert!(venue_error(ASTER_CODE_POST_ONLY_REJECTED, Some(400)).is_post_only_code());
        assert!(venue_error(ASTER_CODE_NONCE_EXPIRED, Some(400)).is_auth_failure());
        assert!(venue_error(ASTER_CODE_UNFUNDED_WALLET, Some(400)).is_auth_failure());
        assert!(venue_error(ASTER_CODE_CANCEL_REJECTED, Some(400)).is_unknown_order());
        assert!(venue_error(ASTER_CODE_NO_SUCH_ORDER, Some(400)).is_unknown_order());
    }
}
