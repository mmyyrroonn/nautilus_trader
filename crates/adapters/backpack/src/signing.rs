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

//! Canonical Ed25519 signing payload builders for Backpack Exchange REST and WebSocket requests.

use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde_json::{Map, Value};

use crate::common::consts::{BACKPACK_DEFAULT_WINDOW_MS, BACKPACK_MAX_WINDOW_MS};

/// Validated Backpack Ed25519 request validity window in milliseconds (`1..=60_000`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackpackReceiveWindow(u64);

impl Default for BackpackReceiveWindow {
    fn default() -> Self {
        Self(BACKPACK_DEFAULT_WINDOW_MS)
    }
}

impl BackpackReceiveWindow {
    /// Creates a validated receive window in milliseconds.
    ///
    /// # Errors
    ///
    /// Returns an error if `ms` is `0` or exceeds `60_000`.
    pub fn new(ms: u64) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (1..=BACKPACK_MAX_WINDOW_MS).contains(&ms),
            "Backpack receive window must be in 1..={BACKPACK_MAX_WINDOW_MS}ms, was {ms}"
        );
        Ok(Self(ms))
    }

    /// Returns the validity window in milliseconds.
    #[must_use]
    pub const fn milliseconds(self) -> u64 {
        self.0
    }
}

/// Scalar wire parameter whose canonical signing text and JSON body share identical values.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackpackScalar {
    Token(String),
    Unsigned(u64),
    Signed(i64),
    Boolean(bool),
    Decimal(Decimal),
}

impl BackpackScalar {
    /// Renders the canonical query/signing value text.
    #[must_use]
    pub fn text(&self) -> String {
        match self {
            Self::Token(v) => v.clone(),
            Self::Unsigned(v) => v.to_string(),
            Self::Signed(v) => v.to_string(),
            Self::Boolean(v) => v.to_string(),
            Self::Decimal(v) => v.to_string(),
        }
    }

    /// Renders the JSON body value matching [`Self::text`].
    #[must_use]
    pub fn json(&self) -> Value {
        match self {
            Self::Token(v) => Value::String(v.clone()),
            Self::Unsigned(v) => Value::from(*v),
            Self::Signed(v) => Value::from(*v),
            Self::Boolean(v) => Value::Bool(*v),
            Self::Decimal(v) => Value::String(v.to_string()),
        }
    }
}

/// Alphabetically sorted request parameters used identically for query strings, JSON bodies,
/// and canonical Ed25519 signing strings.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BackpackParameters(BTreeMap<String, BackpackScalar>);

impl BackpackParameters {
    /// Inserts an optional parameter, validating key syntax, rejecting reserved auth keys and
    /// duplicates, and rejecting ambiguous delimiter characters in string tokens.
    ///
    /// # Errors
    ///
    /// Returns an error if `key` is reserved, malformed, duplicated, or if a token contains
    /// characters outside `[A-Za-z0-9_.-]`.
    pub fn insert(&mut self, key: &str, value: Option<BackpackScalar>) -> anyhow::Result<()> {
        anyhow::ensure!(
            !key.is_empty()
                && key.bytes().all(|b| b.is_ascii_alphanumeric())
                && !matches!(key, "instruction" | "timestamp" | "window"),
            "invalid Backpack signing parameter key: {key}"
        );
        anyhow::ensure!(
            !self.0.contains_key(key),
            "duplicate Backpack signing parameter key: {key}"
        );
        if let Some(value) = value {
            if let BackpackScalar::Token(ref token) = value {
                anyhow::ensure!(
                    !token.is_empty()
                        && token
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b)),
                    "invalid Backpack token value for key {key}"
                );
            }
            self.0.insert(key.to_string(), value);
        }
        Ok(())
    }

    /// Returns `true` if no parameters are set.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the alphabetically sorted `k=v&...` query string excluding auth fields.
    #[must_use]
    pub fn query_string(&self) -> String {
        self.0
            .iter()
            .map(|(k, v)| format!("{k}={}", v.text()))
            .collect::<Vec<_>>()
            .join("&")
    }

    /// Returns a JSON object body built from the same scalar values.
    #[must_use]
    pub fn json_body(&self) -> Value {
        Value::Object(
            self.0
                .iter()
                .map(|(k, v)| (k.clone(), v.json()))
                .collect::<Map<_, _>>(),
        )
    }

    /// Serializes [`Self::json_body`] to UTF-8 JSON bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if JSON serialization fails.
    pub fn json_bytes(&self) -> anyhow::Result<Vec<u8>> {
        serde_json::to_vec(&self.json_body()).map_err(Into::into)
    }
}

/// Builds the canonical REST signing payload:
/// `instruction=<name>[&<sorted_k=v...>]&timestamp=<ms>&window=<ms>`.
#[must_use]
pub fn canonical_rest_payload(
    instruction: &str,
    parameters: &BackpackParameters,
    timestamp_ms: u64,
    window: BackpackReceiveWindow,
) -> String {
    let query = parameters.query_string();
    let sep = if query.is_empty() { "" } else { "&" };
    format!(
        "instruction={instruction}{sep}{query}&timestamp={timestamp_ms}&window={}",
        window.milliseconds()
    )
}

/// Builds the canonical WebSocket subscribe signing payload:
/// `instruction=subscribe&timestamp=<ms>&window=<ms>`.
#[must_use]
pub fn canonical_ws_subscribe_payload(timestamp_ms: u64, window: BackpackReceiveWindow) -> String {
    format!(
        "instruction=subscribe&timestamp={timestamp_ms}&window={}",
        window.milliseconds()
    )
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_official_cancel_canonical_vector() {
        // Official Backpack docs vector: https://docs.backpack.exchange/#section/Authentication
        let mut params = BackpackParameters::default();
        params
            .insert("symbol", Some(BackpackScalar::Token("BTC_USDT".into())))
            .unwrap();
        params
            .insert("orderId", Some(BackpackScalar::Unsigned(28)))
            .unwrap();
        assert_eq!(
            canonical_rest_payload(
                "orderCancel",
                &params,
                1_614_550_000_000,
                BackpackReceiveWindow::default(),
            ),
            "instruction=orderCancel&orderId=28&symbol=BTC_USDT&timestamp=1614550000000&window=5000"
        );
    }

    #[rstest]
    fn test_empty_params_rest_and_ws_canonical_payloads() {
        let params = BackpackParameters::default();
        assert_eq!(
            canonical_rest_payload(
                "balanceQuery",
                &params,
                1_614_550_000_000,
                BackpackReceiveWindow::default(),
            ),
            "instruction=balanceQuery&timestamp=1614550000000&window=5000"
        );
        assert_eq!(
            canonical_ws_subscribe_payload(1_614_550_000_000, BackpackReceiveWindow::default()),
            "instruction=subscribe&timestamp=1614550000000&window=5000"
        );
    }

    #[rstest]
    fn test_scalar_wire_and_canonical_match() {
        let mut params = BackpackParameters::default();
        params
            .insert(
                "price",
                Some(BackpackScalar::Decimal(Decimal::new(12300, 3))),
            )
            .unwrap();
        params
            .insert("postOnly", Some(BackpackScalar::Boolean(false)))
            .unwrap();
        params
            .insert("clientId", Some(BackpackScalar::Unsigned(u32::MAX.into())))
            .unwrap();
        params
            .insert(
                "symbol",
                Some(BackpackScalar::Token("NVDA.US_USDC_PERP".into())),
            )
            .unwrap();
        params.insert("quantity", None).unwrap();

        assert_eq!(
            params.query_string(),
            "clientId=4294967295&postOnly=false&price=12.300&symbol=NVDA.US_USDC_PERP"
        );
        assert_eq!(
            params.json_body(),
            serde_json::json!({
                "clientId": 4_294_967_295_u64,
                "postOnly": false,
                "price": "12.300",
                "symbol": "NVDA.US_USDC_PERP",
            })
        );
    }

    #[rstest]
    #[case(0)]
    #[case(60_001)]
    #[case(u64::MAX)]
    fn test_invalid_window_rejected(#[case] ms: u64) {
        assert!(BackpackReceiveWindow::new(ms).is_err());
    }

    #[rstest]
    #[case(1)]
    #[case(5_000)]
    #[case(60_000)]
    fn test_window_boundaries_accepted(#[case] ms: u64) {
        assert_eq!(BackpackReceiveWindow::new(ms).unwrap().milliseconds(), ms);
    }

    #[rstest]
    #[case("")]
    #[case("a&b")]
    #[case("a=b")]
    #[case("a b")]
    #[case("a%20")]
    #[case("a+b")]
    #[case("a/b")]
    #[case("\n")]
    fn test_ambiguous_tokens_refused(#[case] token: &str) {
        let mut params = BackpackParameters::default();
        assert!(
            params
                .insert("symbol", Some(BackpackScalar::Token(token.into())))
                .is_err()
        );
    }

    #[rstest]
    fn test_duplicate_and_reserved_keys_refused() {
        let mut params = BackpackParameters::default();
        params
            .insert("limit", Some(BackpackScalar::Unsigned(10)))
            .unwrap();
        assert!(
            params
                .insert("limit", Some(BackpackScalar::Unsigned(20)))
                .is_err()
        );
        for key in ["instruction", "timestamp", "window", "bad-key", ""] {
            assert!(params.insert(key, None).is_err());
        }
    }
}
