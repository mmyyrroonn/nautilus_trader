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

//! Bounded asynchronous REST transport built on `nautilus-network::http::HttpClient`.
//!
//! Adapter-level writes are single-shot (no `RetryManager`). Note that the underlying
//! `nautilus-network` HTTP/2 transport retains RFC 9113 unprocessed-stream retries for
//! remote `GOAWAY(NO_ERROR)` and `RST_STREAM(REFUSED_STREAM)`.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use nautilus_network::http::{
    HttpClient, HttpClientError, HttpRedirectPolicy, Method, create_standard_nautilus_headers,
    parse_retry_after,
};
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use serde_json::json;
use url::Url;

use crate::{
    common::{
        consts::{
            ARCUS_MAX_RESPONSE_BYTES, ARCUS_READ_WEIGHT_CAPACITY, ARCUS_READ_WEIGHT_REFILL_PER_SEC,
        },
        credential::validate_address,
    },
    http::{
        error::{ArcusHttpError, ArcusHttpResult},
        models::*,
    },
    signing::ArcusSigner,
};

pub(crate) const MAX_PAGES: usize = 64;
pub(crate) const PAGE_SIZE: usize = 1_000;
const HEADER_RETRY_AFTER: &str = "retry-after";

#[derive(Debug)]
struct WeightedState {
    tokens: f64,
    updated: tokio::time::Instant,
}

#[derive(Debug)]
struct WeightedLimiter {
    capacity: f64,
    refill_per_sec: f64,
    state: Mutex<WeightedState>,
}

impl WeightedLimiter {
    fn new(capacity: f64, refill_per_sec: f64) -> Self {
        Self {
            capacity,
            refill_per_sec,
            state: Mutex::new(WeightedState {
                tokens: capacity,
                updated: tokio::time::Instant::now(),
            }),
        }
    }

    fn is_full(&self) -> bool {
        let mut state = self.state.lock();
        let now = tokio::time::Instant::now();
        let elapsed = now.duration_since(state.updated).as_secs_f64();
        state.tokens = (state.tokens + elapsed * self.refill_per_sec).min(self.capacity);
        state.updated = now;
        state.tokens >= self.capacity
    }

    async fn reserve(&self, mut weight: u32) {
        let cap_u32 = self.capacity as u32;
        loop {
            let portion = weight.min(cap_u32);
            let delay = {
                let mut state = self.state.lock();
                let now = tokio::time::Instant::now();
                let elapsed = now.duration_since(state.updated).as_secs_f64();
                state.tokens = (state.tokens + elapsed * self.refill_per_sec).min(self.capacity);
                state.updated = now;

                if state.tokens >= f64::from(portion) {
                    state.tokens -= f64::from(portion);
                    weight -= portion;

                    if weight == 0 {
                        return;
                    }
                    continue;
                }
                Duration::from_secs_f64((f64::from(portion) - state.tokens) / self.refill_per_sec)
            };
            tokio::time::sleep(delay).await;
        }
    }
}

type OriginLimiterRegistry = Mutex<HashMap<String, Arc<WeightedLimiter>>>;

static ORIGIN_READ_LIMITERS: LazyLock<OriginLimiterRegistry> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn shared_read_limiter(base_url: &Url) -> Arc<WeightedLimiter> {
    let origin = base_url.origin().ascii_serialization();
    let mut registry = ORIGIN_READ_LIMITERS.lock();
    registry.retain(|_, limiter| Arc::strong_count(limiter) > 1 || !limiter.is_full());

    if let Some(limiter) = registry.get(&origin) {
        return Arc::clone(limiter);
    }

    let limiter = Arc::new(WeightedLimiter::new(
        ARCUS_READ_WEIGHT_CAPACITY,
        ARCUS_READ_WEIGHT_REFILL_PER_SEC,
    ));
    registry.insert(origin, Arc::clone(&limiter));
    limiter
}

/// Shares a pooled `nautilus-network` HTTP client and origin-scoped IP read budget across clones.
#[derive(Clone, Debug)]
pub struct ArcusHttpClient {
    client: HttpClient,
    base_url: Url,
    signer: Option<Arc<ArcusSigner>>,
    read_budget: Arc<WeightedLimiter>,
}

impl ArcusHttpClient {
    /// Creates a bounded HTTP client with redirects rejected and a 16 MiB response cap.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid URLs, nonpositive timeouts, or transport initialization.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "Adapter factories pass owned resolved URL configuration"
    )]
    pub fn new(
        base_url: String,
        timeout_secs: u64,
        signer: Option<Arc<ArcusSigner>>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(timeout_secs > 0, "Arcus HTTP timeout must be positive");
        let base_url = Url::parse(base_url.trim_end_matches('/'))?;
        anyhow::ensure!(
            matches!(base_url.scheme(), "https" | "http"),
            "Invalid Arcus HTTP URL scheme"
        );
        anyhow::ensure!(
            base_url.username().is_empty() && base_url.password().is_none(),
            "Arcus URL must not contain credentials"
        );
        let client = HttpClient::builder()
            .redirect_policy(HttpRedirectPolicy::Reject)
            .header_keys(vec![HEADER_RETRY_AFTER.to_string()])
            .headers(create_standard_nautilus_headers().into_iter().collect())
            .timeout_secs(timeout_secs)
            .max_response_bytes(ARCUS_MAX_RESPONSE_BYTES)
            .redact_url(true)
            .build()?;
        let read_budget = shared_read_limiter(&base_url);
        Ok(Self {
            client,
            base_url,
            signer,
            read_budget,
        })
    }

    pub(crate) async fn request<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        body: Option<serde_json::Value>,
        signature: Option<(u64, String)>,
        weight: u32,
    ) -> ArcusHttpResult<T> {
        let is_write = method != Method::GET;

        if !is_write && weight > 0 {
            self.read_budget.reserve(weight).await;
        }

        // Validate URL, headers, and serialized JSON body before invoking transport so
        // pre-dispatch errors map cleanly to Validation rather than UnknownOutcome.
        let url = self
            .base_url
            .join(path)
            .map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        let mut headers = HashMap::new();
        let body_bytes = match body {
            Some(value) => {
                headers.insert("content-type".to_string(), "application/json".to_string());
                Some(
                    serde_json::to_vec(&value)
                        .map_err(|e| ArcusHttpError::Validation(e.to_string()))?,
                )
            }
            None => None,
        };

        if let Some((timestamp, signature)) = signature {
            let signer = self.signer()?;
            headers.insert("X-API-Key".to_string(), signer.api_key().to_owned());
            headers.insert("X-Timestamp".to_string(), timestamp.to_string());
            headers.insert("X-Signature".to_string(), signature);
        }

        let query_opt = (!query.is_empty()).then_some(&query);
        let headers_opt = (!headers.is_empty()).then_some(headers);

        let response = self
            .client
            .request_with_params(
                method,
                url.to_string(),
                query_opt,
                headers_opt,
                body_bytes,
                None,
                None,
            )
            .await
            .map_err(|e| classify_client_error(e, is_write))?;

        let status = response.status.as_u16();
        let retry_after_ms = response
            .headers
            .get(HEADER_RETRY_AFTER)
            .and_then(|v| parse_retry_after(v, jiff::Timestamp::now()))
            .map_or(1_000, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        let bytes = response.body;

        if !response.status.is_success() {
            let error = serde_json::from_slice::<ArcusApiError>(&bytes).ok();

            if status == 429 {
                return Err(ArcusHttpError::RateLimited {
                    retry_after_ms: error
                        .as_ref()
                        .and_then(|e| e.retry_after_ms)
                        .unwrap_or(retry_after_ms),
                    reason: error
                        .as_ref()
                        .and_then(|e| e.reason.clone())
                        .unwrap_or_else(|| "ip".into()),
                });
            }

            let message = error.as_ref().map_or_else(
                || format!("HTTP {status}"),
                |e| {
                    format!(
                        "{} ({})",
                        e.error,
                        e.error_type.as_deref().unwrap_or("unspecified")
                    )
                },
            );

            if is_write
                && (response.status.is_server_error() || status == 408)
                && !error
                    .as_ref()
                    .is_some_and(|e| e.error_type.as_deref() == Some("Transmission"))
            {
                return Err(ArcusHttpError::UnknownOutcome(message));
            }
            return Err(ArcusHttpError::Rejected { status, message });
        }

        serde_json::from_slice(&bytes).map_err(|e| {
            if is_write {
                ArcusHttpError::UnknownOutcome(format!(
                    "Accepted response could not be decoded: {e}"
                ))
            } else {
                ArcusHttpError::Decode(e.to_string())
            }
        })
    }

    fn account_query(address: &str, account_index: u8) -> ArcusHttpResult<Vec<(String, String)>> {
        validate_address(address, account_index)
            .map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        Ok(vec![
            ("address".into(), address.to_ascii_lowercase()),
            ("accountIndex".into(), account_index.to_string()),
        ])
    }

    /// Retrieves all perpetual market definitions with exact decimal fields.
    ///
    /// # Errors
    ///
    /// Returns a transport, rate-limit, rejection, or response-decoding error.
    pub async fn markets(&self) -> ArcusHttpResult<Vec<ArcusMarket>> {
        let markets = self
            .request::<ArcusMarketsResponse>(Method::GET, "/v1/markets", &[], None, None, 20)
            .await?
            .markets;
        let extra = u32::try_from(markets.len() / 20).unwrap_or(u32::MAX);
        if extra > 0 {
            self.read_budget.reserve(extra).await;
        }
        Ok(markets)
    }

    /// Retrieves the account state for one master address and subaccount.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid identity, an inactive account, or failed response retrieval.
    pub async fn account(&self, address: &str, account_index: u8) -> ArcusHttpResult<ArcusAccount> {
        self.request(
            Method::GET,
            "/v1/account",
            &Self::account_query(address, account_index)?,
            None,
            None,
            2,
        )
        .await
    }

    /// Retrieves a complete open-position snapshot for one subaccount.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid identity or failed response retrieval.
    pub async fn positions(
        &self,
        address: &str,
        account_index: u8,
    ) -> ArcusHttpResult<Vec<ArcusPosition>> {
        Ok(self
            .request::<ArcusPositionsResponse>(
                Method::GET,
                "/v1/positions",
                &Self::account_query(address, account_index)?,
                None,
                None,
                2,
            )
            .await?
            .positions
            .into_values()
            .collect())
    }

    /// Retrieves an order using its server identifier and owning subaccount.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid identity, an unknown order, or failed response retrieval.
    pub async fn order_status(
        &self,
        address: &str,
        account_index: u8,
        order_id: &str,
    ) -> ArcusHttpResult<ArcusOrder> {
        let digits = order_id
            .strip_prefix("0x")
            .or_else(|| order_id.strip_prefix("0X"))
            .unwrap_or(order_id);

        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ArcusHttpError::Validation(
                "Server order ID must be hexadecimal".into(),
            ));
        }
        self.request(
            Method::GET,
            &format!("/v1/order/{order_id}"),
            &Self::account_query(address, account_index)?,
            None,
            None,
            2,
        )
        .await
    }

    fn history_query(
        address: &str,
        account_index: u8,
        market: Option<&str>,
        from: Option<u64>,
        to: Option<u64>,
    ) -> ArcusHttpResult<Vec<(String, String)>> {
        let mut query = Self::account_query(address, account_index)?;
        query.push(("limit".into(), PAGE_SIZE.to_string()));

        if let Some(market) = market {
            query.push(("market".into(), market.into()));
        }

        if let Some(from) = from {
            query.push(("from".into(), from.to_string()));
        }

        if let Some(to) = to {
            query.push(("to".into(), to.to_string()));
        }
        Ok(query)
    }

    /// Retrieves bounded order history, deduplicating overlapping microsecond page boundaries.
    ///
    /// # Errors
    ///
    /// Returns an error if retrieval fails, pagination stalls, or history exceeds 64 pages.
    pub async fn orders(
        &self,
        address: &str,
        account_index: u8,
        market: Option<&str>,
        from: Option<u64>,
        mut to: Option<u64>,
    ) -> ArcusHttpResult<Vec<ArcusOrder>> {
        let mut result = Vec::new();
        let mut seen = HashSet::new();

        for _ in 0..MAX_PAGES {
            let query = Self::history_query(address, account_index, market, from, to)?;
            let page = self
                .request::<ArcusOrdersResponse>(Method::GET, "/v1/orders", &query, None, None, 70)
                .await?
                .orders;
            let complete = page.len() < PAGE_SIZE;
            let oldest = page.iter().map(|o| o.updated_at).min();

            for order in page {
                if seen.insert(order.order_id.clone()) {
                    result.push(order);
                }
            }

            if complete {
                return Ok(result);
            }
            let oldest =
                oldest.ok_or_else(|| ArcusHttpError::Incomplete("Empty full order page".into()))?;

            if to.is_some_and(|bound| oldest >= bound) {
                return Err(ArcusHttpError::Incomplete(
                    "Order pagination saturated a microsecond boundary".into(),
                ));
            }
            to = Some(oldest);
        }
        Err(ArcusHttpError::Incomplete(
            "Order history exceeded 64 pages; narrow the time range".into(),
        ))
    }

    /// Retrieves every live order, paging by placement time rather than update time.
    ///
    /// # Errors
    ///
    /// Returns an error for retrieval failures, missing cursor timestamps, or incomplete pagination.
    pub async fn open_orders(
        &self,
        address: &str,
        account_index: u8,
    ) -> ArcusHttpResult<Vec<ArcusOrder>> {
        let mut result = Vec::new();
        let mut seen = HashSet::new();
        let mut to = None;

        for _ in 0..MAX_PAGES {
            let query = Self::history_query(address, account_index, None, None, to)?;
            let page = self
                .request::<ArcusOrdersResponse>(
                    Method::GET,
                    "/v1/openOrders",
                    &query,
                    None,
                    None,
                    70,
                )
                .await?
                .orders;
            let complete = page.len() < PAGE_SIZE;
            let mut oldest = None;

            for order in page {
                let created_at = order.created_at.ok_or_else(|| {
                    ArcusHttpError::Incomplete(
                        "Open order omitted the createdAt pagination cursor".into(),
                    )
                })?;
                oldest = Some(oldest.map_or(created_at, |previous: u64| previous.min(created_at)));

                if seen.insert(order.order_id.clone()) {
                    result.push(order);
                }
            }

            if complete {
                return Ok(result);
            }
            let oldest = oldest
                .ok_or_else(|| ArcusHttpError::Incomplete("Empty full open-order page".into()))?;

            if to.is_some_and(|bound| oldest >= bound) {
                return Err(ArcusHttpError::Incomplete(
                    "Open-order pagination saturated a microsecond boundary".into(),
                ));
            }
            to = Some(oldest);
        }
        Err(ArcusHttpError::Incomplete(
            "Open orders exceeded 64 pages".into(),
        ))
    }

    /// Retrieves fills with bounded pagination and stable trade/order identity deduplication.
    ///
    /// # Errors
    ///
    /// Returns an error if retrieval fails, pagination stalls, or history exceeds 64 pages.
    pub async fn fills(
        &self,
        address: &str,
        account_index: u8,
        market: Option<&str>,
        from: Option<u64>,
        mut to: Option<u64>,
    ) -> ArcusHttpResult<Vec<ArcusFill>> {
        let mut result = Vec::new();
        let mut seen = HashSet::new();

        for _ in 0..MAX_PAGES {
            let query = Self::history_query(address, account_index, market, from, to)?;
            let page = self
                .request::<ArcusFillsResponse>(Method::GET, "/v1/fills", &query, None, None, 70)
                .await?
                .fills;
            let complete = page.len() < PAGE_SIZE;
            let oldest = page.iter().map(|f| f.created_at).min();

            for fill in page {
                if seen.insert((fill.trade_id.clone(), fill.order_id.clone())) {
                    result.push(fill);
                }
            }

            if complete {
                return Ok(result);
            }
            let oldest =
                oldest.ok_or_else(|| ArcusHttpError::Incomplete("Empty full fill page".into()))?;

            if to.is_some_and(|bound| oldest >= bound) {
                return Err(ArcusHttpError::Incomplete(
                    "Fill pagination saturated a microsecond boundary".into(),
                ));
            }
            to = Some(oldest);
        }
        Err(ArcusHttpError::Incomplete(
            "Fill history exceeded 64 pages; narrow the time range".into(),
        ))
    }

    fn signer(&self) -> ArcusHttpResult<&ArcusSigner> {
        self.signer
            .as_deref()
            .ok_or_else(|| ArcusHttpError::Validation("Signing key is required".into()))
    }

    /// Validates, signs, and transmits an order without adapter-level retry.
    ///
    /// # Errors
    ///
    /// Returns validation or definite rejection errors, or an uncertain-outcome error.
    pub async fn place_order(
        &self,
        order: &ArcusOrderRequest,
        market: &ArcusMarket,
    ) -> ArcusHttpResult<ArcusOrderResponse> {
        let signature = self
            .signer()?
            .sign_order(order, market, order.timestamp)
            .map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        let body =
            serde_json::to_value(order).map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        self.request(
            Method::POST,
            "/v1/placeOrder",
            &Self::account_query(&order.address, order.account_index)?,
            Some(body),
            Some((order.timestamp, signature)),
            0,
        )
        .await
    }

    /// Signs and transmits a single cancellation without adapter-level retry.
    ///
    /// # Errors
    ///
    /// Returns validation or definite rejection errors, or an uncertain-outcome error.
    pub async fn cancel_order(
        &self,
        order: &ArcusCancelRequest,
    ) -> ArcusHttpResult<ArcusOrderResponse> {
        let signature = self
            .signer()?
            .sign_cancel(order, order.timestamp)
            .map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        let body =
            serde_json::to_value(order).map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        self.request(
            Method::POST,
            "/v1/cancelOrder",
            &Self::account_query(&order.address, order.account_index)?,
            Some(body),
            Some((order.timestamp, signature)),
            0,
        )
        .await
    }

    /// Signs and transmits a modify without adapter-level retry; acknowledgments are not updates.
    ///
    /// # Errors
    ///
    /// Returns validation or definite rejection errors, or an uncertain-outcome error.
    pub async fn modify_order(
        &self,
        order: &ArcusModifyRequest,
        market: &ArcusMarket,
    ) -> ArcusHttpResult<ArcusOrderResponse> {
        let timestamp = order
            .client_time
            .parse::<u64>()
            .map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        let signature = self
            .signer()?
            .sign_modify(order, market, timestamp)
            .map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        let body =
            serde_json::to_value(order).map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        self.request(
            Method::POST,
            "/v1/modifyOrder",
            &Self::account_query(&order.address, order.account_index)?,
            Some(body),
            Some((timestamp, signature)),
            0,
        )
        .await
    }

    /// Requests account-wide cancellation; its acknowledgment is not terminal order state.
    ///
    /// # Errors
    ///
    /// Returns validation or definite rejection errors, or an uncertain-outcome error.
    pub async fn cancel_all(
        &self,
        address: &str,
        account_index: u8,
    ) -> ArcusHttpResult<ArcusOrderResponse> {
        self.cancel_scope(address, account_index, None).await
    }

    /// Requests cancellation of every order on a single market without scanning history.
    ///
    /// # Errors
    ///
    /// Returns validation or definite rejection errors, or an uncertain-outcome error.
    pub async fn cancel_market(
        &self,
        address: &str,
        account_index: u8,
        market_id: u16,
    ) -> ArcusHttpResult<ArcusOrderResponse> {
        self.cancel_scope(address, account_index, Some(market_id))
            .await
    }

    async fn cancel_scope(
        &self,
        address: &str,
        account_index: u8,
        market_id: Option<u16>,
    ) -> ArcusHttpResult<ArcusOrderResponse> {
        validate_address(address, account_index)
            .map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| ArcusHttpError::Validation(e.to_string()))?
            .as_nanos()
            .try_into()
            .map_err(|_| ArcusHttpError::Validation("Clock overflows nanoseconds".into()))?;
        let mut body = json!({ "address": address, "accountIndex": account_index });

        if let Some(market_id) = market_id {
            body["marketId"] = market_id.into();
        }
        let signature = self
            .signer()?
            .sign_legacy("cancelAllOrders", &body, timestamp)
            .map_err(|e| ArcusHttpError::Validation(e.to_string()))?;
        self.request(
            Method::POST,
            "/v1/cancelAllOrders",
            &Self::account_query(address, account_index)?,
            Some(body),
            Some((timestamp, signature)),
            0,
        )
        .await
    }
}

fn classify_client_error(error: HttpClientError, is_write: bool) -> ArcusHttpError {
    if is_write {
        // Every post-validation transport/timeout/decoding/size error on a write is treated as
        // UnknownOutcome so reconciliation resolves the order rather than falsely rejecting it.
        return ArcusHttpError::UnknownOutcome(error.to_string());
    }

    match error {
        HttpClientError::TimeoutError(message) | HttpClientError::TransportError(message) => {
            ArcusHttpError::Transport(message)
        }
        HttpClientError::Error(message) => ArcusHttpError::Decode(message),
        HttpClientError::InvalidProxy(message) | HttpClientError::ClientBuildError(message) => {
            ArcusHttpError::Validation(message)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn origin_read_limiter_persists_across_client_recreate_until_replenished() {
        let url = Url::parse("http://127.0.0.1:49991").unwrap();
        let first = shared_read_limiter(&url);
        first.reserve(100).await;
        assert!(!first.is_full());
        let first_ptr = Arc::as_ptr(&first);
        drop(first);

        let recreated = shared_read_limiter(&url);
        assert_eq!(Arc::as_ptr(&recreated), first_ptr);
        assert!(!recreated.is_full());
    }
}
