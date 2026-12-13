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

//! HTTP client for Aster USD-M public (`/fapi/v1/*`) and EIP-712 signed (`/fapi/v3/*`) APIs.

use std::{collections::HashMap, num::NonZeroU32, sync::Arc, time::Duration};

use nautilus_core::consts::NAUTILUS_USER_AGENT;
use nautilus_network::{
    http::{HttpClient, HttpResponse, Method, USER_AGENT, Url},
    ratelimiter::quota::Quota,
    retry::{RetryConfig, RetryManager},
};
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use tokio::time::{Instant, sleep_until, timeout_at};
use ustr::Ustr;

use crate::{
    common::{
        consts::{
            ASTER_ACCOUNT_PATH, ASTER_AGG_TRADES_PATH, ASTER_ALL_OPEN_ORDERS_PATH,
            ASTER_ALL_ORDERS_PATH, ASTER_BALANCE_PATH, ASTER_COMMISSION_RATE_PATH,
            ASTER_DEPTH_PATH, ASTER_EXCHANGE_INFO_PATH, ASTER_FUNDING_RATE_PATH,
            ASTER_GLOBAL_RATE_KEY, ASTER_KLINES_PATH, ASTER_LEVERAGE_PATH, ASTER_LISTEN_KEY_PATH,
            ASTER_OPEN_ORDERS_PATH, ASTER_ORDER_PATH, ASTER_ORDER_RATE_KEY,
            ASTER_ORDERS_PER_MINUTE, ASTER_POSITION_RISK_PATH, ASTER_POSITION_SIDE_DUAL_PATH,
            ASTER_PREMIUM_INDEX_PATH, ASTER_REQUEST_WEIGHT_PER_MINUTE, ASTER_USER_TRADES_PATH,
            ASTER_WEIGHT_ACCOUNT, ASTER_WEIGHT_AGG_TRADES, ASTER_WEIGHT_ALL_OPEN_ORDERS,
            ASTER_WEIGHT_ALL_ORDERS, ASTER_WEIGHT_BALANCE, ASTER_WEIGHT_COMMISSION_RATE,
            ASTER_WEIGHT_DEFAULT, ASTER_WEIGHT_DEPTH_DEFAULT, ASTER_WEIGHT_EXCHANGE_INFO,
            ASTER_WEIGHT_FUNDING_RATE, ASTER_WEIGHT_KLINES, ASTER_WEIGHT_LEVERAGE,
            ASTER_WEIGHT_LISTEN_KEY, ASTER_WEIGHT_OPEN_ORDERS_ALL, ASTER_WEIGHT_OPEN_ORDERS_SYMBOL,
            ASTER_WEIGHT_ORDER, ASTER_WEIGHT_POSITION_RISK, ASTER_WEIGHT_POSITION_SIDE_DUAL,
            ASTER_WEIGHT_PREMIUM_INDEX, ASTER_WEIGHT_USER_TRADES,
        },
        credential::AsterCredential,
    },
    http::{
        error::{AsterHttpError, AsterHttpResult},
        models::{
            AsterAccountInfo, AsterAggTrade, AsterBalance, AsterCancelAllOrdersResponse,
            AsterCommissionRate, AsterErrorResponse, AsterExchangeInfo, AsterFundingRateRecord,
            AsterKline, AsterLeverageResponse, AsterListenKeyResponse, AsterOrder,
            AsterOrderBookSnapshot, AsterPositionModeResponse, AsterPositionRisk,
            AsterPremiumIndex, AsterUserTrade,
        },
        query::AsterParams,
    },
    signing::{NonceGenerator, build_param_string},
};

const FORM_CONTENT_TYPE: &str = "application/x-www-form-urlencoded";
const RETRY_AFTER_HEADER: &str = "retry-after";
const STATUS_TOO_MANY_REQUESTS: u16 = 429;
const STATUS_IP_BANNED: u16 = 418;
const GET_MAX_RETRIES: u32 = 3;
const GET_RETRY_INITIAL_DELAY_MS: u64 = 500;
const GET_RETRY_MAX_DELAY_MS: u64 = 2_000;
const RATE_LIMIT_COOLDOWN_SECS: u64 = 10;
const IP_BAN_COOLDOWN_SECS: u64 = 120;
const MAX_COOLDOWN_SECS: u64 = 300;
const MAX_ERROR_BODY_CHARS: usize = 512;

/// Maximum page size accepted on `/fapi/v3/allOrders` and `/fapi/v3/userTrades`.
pub const ASTER_HISTORY_PAGE_LIMIT: u32 = 1_000;

/// Widest interval accepted between `startTime` and `endTime` on Aster history endpoints (7 days).
pub const ASTER_HISTORY_MAX_INTERVAL_MS: i64 = 7 * 24 * 60 * 60 * 1_000;

/// HTTP client for Aster USD-M public (`/fapi/v1/*`) and signed (`/fapi/v3/*`) endpoints.
///
/// Cheap to clone; clones share the connection pool, rate limiter, cooldown state, and monotonic
/// nonce sequence.
#[derive(Debug, Clone)]
pub struct AsterHttpClient {
    inner: Arc<AsterHttpClientInner>,
}

#[derive(Debug)]
struct AsterHttpClientInner {
    client: HttpClient,
    base_url: String,
    credential: Option<AsterCredential>,
    nonce: Arc<NonceGenerator>,
    timeout: Option<Duration>,
    cooldown_until: Arc<Mutex<Option<Instant>>>,
}

impl AsterHttpClient {
    /// Creates a new [`AsterHttpClient`].
    ///
    /// # Errors
    ///
    /// Returns an error if `base_url` is malformed or the underlying HTTP transport fails to build.
    pub fn new(
        base_url: &str,
        credential: Option<AsterCredential>,
        timeout_secs: Option<u64>,
        proxy_url: Option<String>,
    ) -> AsterHttpResult<Self> {
        Self::with_quotas(
            base_url,
            credential,
            timeout_secs,
            proxy_url,
            Self::default_quotas(),
        )
    }

    /// Creates a new [`AsterHttpClient`] with custom rate-limit quotas (primarily for tests).
    ///
    /// # Errors
    ///
    /// Returns an error if `base_url` is malformed or the HTTP client cannot be built.
    pub fn with_quotas(
        base_url: &str,
        credential: Option<AsterCredential>,
        timeout_secs: Option<u64>,
        proxy_url: Option<String>,
        quotas: Vec<(String, Quota)>,
    ) -> AsterHttpResult<Self> {
        Url::parse(base_url).map_err(|_| {
            AsterHttpError::ValidationError(format!("invalid Aster base URL: {base_url}"))
        })?;

        let mut headers = HashMap::new();
        headers.insert(USER_AGENT.to_string(), NAUTILUS_USER_AGENT.to_string());

        let client = HttpClient::builder()
            .headers(headers)
            .header_keys(vec![RETRY_AFTER_HEADER.to_string()])
            .keyed_quotas(quotas)
            .maybe_timeout_secs(timeout_secs)
            .maybe_proxy_url(proxy_url)
            .redact_url(true)
            .build()?;

        Ok(Self {
            inner: Arc::new(AsterHttpClientInner {
                client,
                base_url: base_url.trim_end_matches('/').to_string(),
                credential,
                nonce: Arc::new(NonceGenerator::new()),
                timeout: timeout_secs.map(Duration::from_secs),
                cooldown_until: Arc::new(Mutex::new(None)),
            }),
        })
    }

    fn default_quotas() -> Vec<(String, Quota)> {
        vec![
            (
                ASTER_GLOBAL_RATE_KEY.to_string(),
                Quota::per_minute(
                    NonZeroU32::new(ASTER_REQUEST_WEIGHT_PER_MINUTE).expect("non-zero quota"),
                ),
            ),
            (
                ASTER_ORDER_RATE_KEY.to_string(),
                Quota::per_minute(
                    NonZeroU32::new(ASTER_ORDERS_PER_MINUTE).expect("non-zero quota"),
                ),
            ),
        ]
    }

    fn request_weight(path: &str, params: &AsterParams) -> u32 {
        match path {
            ASTER_EXCHANGE_INFO_PATH => ASTER_WEIGHT_EXCHANGE_INFO,
            ASTER_DEPTH_PATH => match params.get("limit").and_then(|v| v.parse::<u32>().ok()) {
                Some(l) if l <= 50 => 2,
                Some(l) if l <= 100 => 5,
                Some(l) if l <= 500 => 10,
                Some(_) => 20,
                None => ASTER_WEIGHT_DEPTH_DEFAULT,
            },
            ASTER_PREMIUM_INDEX_PATH => ASTER_WEIGHT_PREMIUM_INDEX,
            ASTER_FUNDING_RATE_PATH => ASTER_WEIGHT_FUNDING_RATE,
            ASTER_AGG_TRADES_PATH => ASTER_WEIGHT_AGG_TRADES,
            ASTER_KLINES_PATH => ASTER_WEIGHT_KLINES,
            ASTER_ORDER_PATH => ASTER_WEIGHT_ORDER,
            ASTER_ALL_OPEN_ORDERS_PATH => ASTER_WEIGHT_ALL_OPEN_ORDERS,
            ASTER_LISTEN_KEY_PATH => ASTER_WEIGHT_LISTEN_KEY,
            ASTER_OPEN_ORDERS_PATH => {
                if params.get("symbol").is_some() {
                    ASTER_WEIGHT_OPEN_ORDERS_SYMBOL
                } else {
                    ASTER_WEIGHT_OPEN_ORDERS_ALL
                }
            }
            ASTER_ALL_ORDERS_PATH => ASTER_WEIGHT_ALL_ORDERS,
            ASTER_USER_TRADES_PATH => ASTER_WEIGHT_USER_TRADES,
            ASTER_BALANCE_PATH => ASTER_WEIGHT_BALANCE,
            ASTER_ACCOUNT_PATH => ASTER_WEIGHT_ACCOUNT,
            ASTER_POSITION_RISK_PATH => ASTER_WEIGHT_POSITION_RISK,
            ASTER_LEVERAGE_PATH => ASTER_WEIGHT_LEVERAGE,
            ASTER_COMMISSION_RATE_PATH => ASTER_WEIGHT_COMMISSION_RATE,
            ASTER_POSITION_SIDE_DUAL_PATH => ASTER_WEIGHT_POSITION_SIDE_DUAL,
            _ => ASTER_WEIGHT_DEFAULT,
        }
    }

    fn rate_limit_keys(
        path: &str,
        params: &AsterParams,
        counts_against_order_quota: bool,
    ) -> Vec<Ustr> {
        let weight = Self::request_weight(path, params) as usize;
        let global_key = Ustr::from(ASTER_GLOBAL_RATE_KEY);
        let mut keys = Vec::with_capacity(weight + usize::from(counts_against_order_quota));
        keys.extend(std::iter::repeat_n(global_key, weight));
        if counts_against_order_quota {
            keys.push(Ustr::from(ASTER_ORDER_RATE_KEY));
        }
        keys
    }

    fn cooldown_for_status(status: u16, retry_after: Option<&str>) -> Option<Duration> {
        let default_secs = match status {
            STATUS_TOO_MANY_REQUESTS => RATE_LIMIT_COOLDOWN_SECS,
            STATUS_IP_BANNED => IP_BAN_COOLDOWN_SECS,
            _ => return None,
        };
        let secs = retry_after
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .unwrap_or(default_secs)
            .clamp(1, MAX_COOLDOWN_SECS);
        Some(Duration::from_secs(secs))
    }

    fn arm_cooldown(&self, response: &HttpResponse) {
        let status = response.status.as_u16();
        let retry_after = response.headers.get(RETRY_AFTER_HEADER).map(String::as_str);

        let Some(cooldown) = Self::cooldown_for_status(status, retry_after) else {
            return;
        };

        let deadline = Instant::now() + cooldown;
        let mut guard = self.inner.cooldown_until.lock();
        if guard.is_none_or(|current| deadline > current) {
            *guard = Some(deadline);
            log::warn!(
                "Aster rate limited the client (HTTP {status}), holding requests for {cooldown:?}"
            );
        }
    }

    /// Returns remaining `429`/`418` cooldown duration, if armed.
    #[must_use]
    pub fn cooldown_remaining(&self) -> Option<Duration> {
        let deadline = (*self.inner.cooldown_until.lock())?;
        let now = Instant::now();
        (deadline > now).then(|| deadline - now)
    }

    async fn await_cooldown(&self, deadline: Option<Instant>) -> AsterHttpResult<()> {
        loop {
            let until = *self.inner.cooldown_until.lock();
            let Some(until) = until else {
                return Ok(());
            };
            if until <= Instant::now() {
                return Ok(());
            }
            if let Some(deadline) = deadline {
                if deadline <= Instant::now() {
                    return Err(AsterHttpError::ValidationError(
                        "request deadline expired during cooldown".to_string(),
                    ));
                }
                timeout_at(deadline, sleep_until(until))
                    .await
                    .map_err(|_| {
                        AsterHttpError::ValidationError(
                            "request deadline expired during cooldown".to_string(),
                        )
                    })?;
            } else {
                sleep_until(until).await;
            }
        }
    }

    async fn await_rate_limits_bounded(
        &self,
        keys: &[Ustr],
        deadline: Option<Instant>,
    ) -> AsterHttpResult<()> {
        if let Some(deadline) = deadline {
            if deadline <= Instant::now() {
                return Err(AsterHttpError::ValidationError(
                    "request deadline expired before quota acquisition".to_string(),
                ));
            }
            timeout_at(deadline, self.inner.client.await_rate_limits(Some(keys)))
                .await
                .map_err(|_| {
                    AsterHttpError::ValidationError(
                        "request deadline expired waiting for rate limit quota".to_string(),
                    )
                })?;
        } else {
            self.inner.client.await_rate_limits(Some(keys)).await;
        }
        Ok(())
    }

    /// Returns the resolved REST base URL.
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.inner.base_url
    }

    /// Returns whether signing credentials are configured.
    #[must_use]
    pub fn has_credentials(&self) -> bool {
        self.inner.credential.is_some()
    }

    /// Returns the master account (`user`) address when configured.
    #[must_use]
    pub fn user_address(&self) -> Option<&str> {
        self.inner
            .credential
            .as_ref()
            .map(AsterCredential::user_address)
    }

    /// Returns the API wallet (`signer`) address when configured.
    #[must_use]
    pub fn signer_address(&self) -> Option<&str> {
        self.inner
            .credential
            .as_ref()
            .map(AsterCredential::signer_address)
    }

    /// Builds an EIP-712 signed payload `nonce=...&user=...&signer=...&<params>&signature=0x...`.
    ///
    /// # Errors
    ///
    /// Returns an error if credentials are absent or signing fails.
    pub fn build_signed_payload(&self, params: &AsterParams) -> AsterHttpResult<String> {
        let credential = self
            .inner
            .credential
            .as_ref()
            .ok_or(AsterHttpError::MissingCredentials)?;

        let mut signed = Vec::with_capacity(params.len() + 3);
        signed.push(("nonce".to_string(), self.inner.nonce.next().to_string()));
        signed.push(("user".to_string(), credential.user_address().to_string()));
        signed.push((
            "signer".to_string(),
            credential.signer_address().to_string(),
        ));
        signed.extend(params.entries().iter().cloned());

        credential
            .signer()
            .sign_params(&signed)
            .map_err(|e| AsterHttpError::SigningError(e.to_string()))
    }

    fn request_deadline(&self) -> Option<Instant> {
        self.inner.timeout.map(|timeout| Instant::now() + timeout)
    }

    fn get_retry_manager() -> RetryManager<AsterHttpError> {
        RetryManager::new(RetryConfig {
            max_retries: GET_MAX_RETRIES,
            initial_delay_ms: GET_RETRY_INITIAL_DELAY_MS,
            max_delay_ms: GET_RETRY_MAX_DELAY_MS,
            backoff_factor: 2.0,
            jitter_ms: 0,
            operation_timeout_ms: None,
            immediate_first: false,
            max_elapsed_ms: None,
        })
    }

    fn remaining_timeout_secs(deadline: Option<Instant>) -> Option<u64> {
        deadline.map(|d| {
            let rem = d.saturating_duration_since(Instant::now());
            rem.as_secs().max(1)
        })
    }

    async fn send_public_get<T: DeserializeOwned>(
        &self,
        path: &str,
        params: AsterParams,
    ) -> AsterHttpResult<T> {
        let deadline = self.request_deadline();
        let operation = || {
            let params = params.clone();
            async move {
                self.await_cooldown(deadline).await?;
                let keys = Self::rate_limit_keys(path, &params, false);
                self.await_rate_limits_bounded(&keys, deadline).await?;
                self.await_cooldown(deadline).await?;

                let url = if params.is_empty() {
                    format!("{}{path}", self.inner.base_url)
                } else {
                    format!(
                        "{}{path}?{}",
                        self.inner.base_url,
                        build_param_string(params.entries())
                    )
                };

                let response = self
                    .inner
                    .client
                    .request(
                        Method::GET,
                        url,
                        None,
                        None,
                        None,
                        Self::remaining_timeout_secs(deadline),
                        None,
                    )
                    .await?;

                self.arm_cooldown(&response);
                Self::deserialize_response(&response)
            }
        };

        let retry_manager = Self::get_retry_manager();
        let retry = retry_manager
            .invocation(
                path,
                operation,
                AsterHttpError::is_retryable_transport,
                |e| AsterHttpError::NetworkError(format!("GET {path} retry failed: {e}")),
            )
            .execute();

        if let Some(deadline) = deadline {
            timeout_at(deadline, retry)
                .await
                .map_err(|_| AsterHttpError::Timeout("GET request budget exhausted".to_string()))?
        } else {
            retry.await
        }
    }

    /// Sends an authenticated `GET` request with transport-fault retries (fresh nonce per attempt).
    ///
    /// # Errors
    ///
    /// Returns an error if credentials are missing, signing fails, transport fails, or Aster
    /// returns an error payload.
    pub async fn signed_get<T: DeserializeOwned>(
        &self,
        path: &str,
        params: AsterParams,
    ) -> AsterHttpResult<T> {
        let deadline = self.request_deadline();
        let operation = || {
            let params = params.clone();
            async move {
                self.send_signed_once(Method::GET, path, params, false, deadline)
                    .await
            }
        };

        let retry_manager = Self::get_retry_manager();
        let retry = retry_manager
            .invocation(
                path,
                operation,
                AsterHttpError::is_retryable_signed_get,
                |e| AsterHttpError::NetworkError(format!("GET {path} retry failed: {e}")),
            )
            .execute();

        if let Some(deadline) = deadline {
            timeout_at(deadline, retry)
                .await
                .map_err(|_| AsterHttpError::Timeout("GET request budget exhausted".to_string()))?
        } else {
            retry.await
        }
    }

    /// Sends an authenticated `POST` request (never retried automatically).
    ///
    /// # Errors
    ///
    /// Returns an error if credentials are missing, signing fails, transport fails, or Aster
    /// returns an error payload.
    pub async fn signed_post<T: DeserializeOwned>(
        &self,
        path: &str,
        params: AsterParams,
        counts_against_order_quota: bool,
    ) -> AsterHttpResult<T> {
        let deadline = self.request_deadline();
        self.send_signed_once(
            Method::POST,
            path,
            params,
            counts_against_order_quota,
            deadline,
        )
        .await
    }

    /// Sends an authenticated `PUT` request (never retried automatically).
    ///
    /// # Errors
    ///
    /// Returns an error if credentials are missing, signing fails, transport fails, or Aster
    /// returns an error payload.
    pub async fn signed_put<T: DeserializeOwned>(
        &self,
        path: &str,
        params: AsterParams,
    ) -> AsterHttpResult<T> {
        let deadline = self.request_deadline();
        self.send_signed_once(Method::PUT, path, params, false, deadline)
            .await
    }

    /// Sends an authenticated `DELETE` request (never retried automatically).
    ///
    /// # Errors
    ///
    /// Returns an error if credentials are missing, signing fails, transport fails, or Aster
    /// returns an error payload.
    pub async fn signed_delete<T: DeserializeOwned>(
        &self,
        path: &str,
        params: AsterParams,
        counts_against_order_quota: bool,
    ) -> AsterHttpResult<T> {
        let deadline = self.request_deadline();
        self.send_signed_once(
            Method::DELETE,
            path,
            params,
            counts_against_order_quota,
            deadline,
        )
        .await
    }

    async fn send_signed_once<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        params: AsterParams,
        counts_against_order_quota: bool,
        deadline: Option<Instant>,
    ) -> AsterHttpResult<T> {
        if !self.has_credentials() {
            return Err(AsterHttpError::MissingCredentials);
        }

        // Acquire rate-limit quota and wait out cooldowns BEFORE generating the nonce & EIP-712
        // signature so a queued request never sends an aged nonce or crosses a newly armed ban.
        self.await_cooldown(deadline).await?;
        let keys = Self::rate_limit_keys(path, &params, counts_against_order_quota);
        self.await_rate_limits_bounded(&keys, deadline).await?;
        self.await_cooldown(deadline).await?;

        let payload = self.build_signed_payload(&params)?;
        let is_get = method == Method::GET;

        let (url, headers, body) = if is_get {
            (
                format!("{}{path}?{payload}", self.inner.base_url),
                None,
                None,
            )
        } else {
            let mut headers = HashMap::new();
            headers.insert("Content-Type".to_string(), FORM_CONTENT_TYPE.to_string());
            (
                format!("{}{path}", self.inner.base_url),
                Some(headers),
                Some(payload.into_bytes()),
            )
        };

        let response = self
            .inner
            .client
            .request(
                method,
                url,
                None,
                headers,
                body,
                Self::remaining_timeout_secs(deadline),
                None,
            )
            .await?;

        self.arm_cooldown(&response);
        Self::deserialize_response(&response)
    }

    fn deserialize_response<T: DeserializeOwned>(response: &HttpResponse) -> AsterHttpResult<T> {
        if !response.status.is_success() {
            return Err(Self::parse_error_response(response));
        }

        if let Ok(error) = serde_json::from_slice::<AsterErrorResponse>(&response.body)
            && error.code < 0
        {
            return Err(AsterHttpError::AsterError {
                code: error.code,
                message: error.msg,
                status: None,
            });
        }

        serde_json::from_slice::<T>(&response.body).map_err(|e| {
            AsterHttpError::JsonError(format!("{e}: {}", truncate_body(&response.body)))
        })
    }

    fn parse_error_response(response: &HttpResponse) -> AsterHttpError {
        if let Ok(error) = serde_json::from_slice::<AsterErrorResponse>(&response.body) {
            return AsterHttpError::AsterError {
                code: error.code,
                message: error.msg,
                status: Some(response.status.as_u16()),
            };
        }

        AsterHttpError::UnexpectedStatus {
            status: response.status.as_u16(),
            body: truncate_body(&response.body),
        }
    }

    /// Fetches USD-M exchange information (`GET /fapi/v1/exchangeInfo`).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request or JSON decoding fails.
    pub async fn fetch_exchange_info(&self) -> AsterHttpResult<AsterExchangeInfo> {
        self.send_public_get(ASTER_EXCHANGE_INFO_PATH, AsterParams::new())
            .await
    }

    /// Fetches an L2 order book depth snapshot (`GET /fapi/v1/depth`).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request or JSON decoding fails.
    pub async fn fetch_depth(
        &self,
        symbol: &str,
        limit: Option<u32>,
    ) -> AsterHttpResult<AsterOrderBookSnapshot> {
        let params = AsterParams::new()
            .with("symbol", symbol)
            .with_opt("limit", limit);
        self.send_public_get(ASTER_DEPTH_PATH, params).await
    }

    /// Fetches mark price, index price, and funding rate for a symbol (`GET /fapi/v1/premiumIndex`).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request or JSON decoding fails.
    pub async fn fetch_premium_index(&self, symbol: &str) -> AsterHttpResult<AsterPremiumIndex> {
        let params = AsterParams::new().with("symbol", symbol);
        self.send_public_get(ASTER_PREMIUM_INDEX_PATH, params).await
    }

    /// Fetches historical funding rates (`GET /fapi/v1/fundingRate`).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request or JSON decoding fails.
    pub async fn fetch_funding_rates(
        &self,
        symbol: &str,
        start_time_ms: Option<i64>,
        end_time_ms: Option<i64>,
        limit: Option<u32>,
    ) -> AsterHttpResult<Vec<AsterFundingRateRecord>> {
        let params = AsterParams::new()
            .with("symbol", symbol)
            .with_opt("startTime", start_time_ms)
            .with_opt("endTime", end_time_ms)
            .with_opt("limit", limit);
        self.send_public_get(ASTER_FUNDING_RATE_PATH, params).await
    }

    /// Fetches historical aggregate trades (`GET /fapi/v1/aggTrades`).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request or JSON decoding fails.
    pub async fn fetch_agg_trades(
        &self,
        symbol: &str,
        start_time_ms: Option<i64>,
        end_time_ms: Option<i64>,
        limit: Option<u32>,
    ) -> AsterHttpResult<Vec<AsterAggTrade>> {
        let params = AsterParams::new()
            .with("symbol", symbol)
            .with_opt("startTime", start_time_ms)
            .with_opt("endTime", end_time_ms)
            .with_opt("limit", limit);
        self.send_public_get(ASTER_AGG_TRADES_PATH, params).await
    }

    /// Fetches historical klines / bars (`GET /fapi/v1/klines`).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request or JSON decoding fails.
    pub async fn fetch_klines(
        &self,
        symbol: &str,
        interval: &str,
        start_time_ms: Option<i64>,
        end_time_ms: Option<i64>,
        limit: Option<u32>,
    ) -> AsterHttpResult<Vec<AsterKline>> {
        let params = AsterParams::new()
            .with("symbol", symbol)
            .with("interval", interval)
            .with_opt("startTime", start_time_ms)
            .with_opt("endTime", end_time_ms)
            .with_opt("limit", limit);
        self.send_public_get(ASTER_KLINES_PATH, params).await
    }

    /// Submits a new order (`POST /fapi/v3/order`).
    ///
    /// # Errors
    ///
    /// Returns an error if signing fails, Aster rejects the order, or transport fails.
    pub async fn submit_order(&self, params: AsterParams) -> AsterHttpResult<AsterOrder> {
        self.signed_post(ASTER_ORDER_PATH, params, true).await
    }

    /// Cancels a single order (`DELETE /fapi/v3/order`).
    ///
    /// # Errors
    ///
    /// Returns an error if neither ID is provided or the request fails.
    pub async fn cancel_order(
        &self,
        symbol: &str,
        order_id: Option<i64>,
        orig_client_order_id: Option<&str>,
    ) -> AsterHttpResult<AsterOrder> {
        if order_id.is_none() && orig_client_order_id.is_none() {
            return Err(AsterHttpError::ValidationError(
                "cancel_order requires either order_id or orig_client_order_id".to_string(),
            ));
        }

        let params = AsterParams::new()
            .with("symbol", symbol)
            .with_opt("orderId", order_id)
            .with_opt("origClientOrderId", orig_client_order_id);
        self.signed_delete(ASTER_ORDER_PATH, params, true).await
    }

    /// Cancels every open order for `symbol` (`DELETE /fapi/v3/allOpenOrders`).
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn cancel_all_orders(
        &self,
        symbol: &str,
    ) -> AsterHttpResult<AsterCancelAllOrdersResponse> {
        let params = AsterParams::new().with("symbol", symbol);
        self.signed_delete(ASTER_ALL_OPEN_ORDERS_PATH, params, true)
            .await
    }

    /// Queries a single order (`GET /fapi/v3/order`).
    ///
    /// # Errors
    ///
    /// Returns an error if neither ID is provided or the request fails.
    pub async fn query_order(
        &self,
        symbol: &str,
        order_id: Option<i64>,
        orig_client_order_id: Option<&str>,
    ) -> AsterHttpResult<AsterOrder> {
        if order_id.is_none() && orig_client_order_id.is_none() {
            return Err(AsterHttpError::ValidationError(
                "query_order requires either order_id or orig_client_order_id".to_string(),
            ));
        }

        let params = AsterParams::new()
            .with("symbol", symbol)
            .with_opt("orderId", order_id)
            .with_opt("origClientOrderId", orig_client_order_id);
        self.signed_get(ASTER_ORDER_PATH, params).await
    }

    /// Queries open orders (`GET /fapi/v3/openOrders`), optionally scoped to `symbol`.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn query_open_orders(
        &self,
        symbol: Option<&str>,
    ) -> AsterHttpResult<Vec<AsterOrder>> {
        let params = AsterParams::new().with_opt("symbol", symbol);
        self.signed_get(ASTER_OPEN_ORDERS_PATH, params).await
    }

    /// Queries historical orders (`GET /fapi/v3/allOrders`).
    ///
    /// # Errors
    ///
    /// Returns an error if `order_id` is combined with time bounds or the request fails.
    pub async fn query_all_orders(
        &self,
        symbol: &str,
        start_time_ms: Option<i64>,
        end_time_ms: Option<i64>,
        order_id: Option<i64>,
        limit: Option<u32>,
    ) -> AsterHttpResult<Vec<AsterOrder>> {
        if order_id.is_some() && (start_time_ms.is_some() || end_time_ms.is_some()) {
            return Err(AsterHttpError::ValidationError(
                "allOrders does not accept `orderId` together with `startTime`/`endTime`"
                    .to_string(),
            ));
        }

        let params = AsterParams::new()
            .with("symbol", symbol)
            .with_opt("orderId", order_id)
            .with_opt("startTime", start_time_ms)
            .with_opt("endTime", end_time_ms)
            .with_opt("limit", limit);
        self.signed_get(ASTER_ALL_ORDERS_PATH, params).await
    }

    /// Queries per-asset futures balances (`GET /fapi/v3/balance`).
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn query_balances(&self) -> AsterHttpResult<Vec<AsterBalance>> {
        self.signed_get(ASTER_BALANCE_PATH, AsterParams::new())
            .await
    }

    /// Queries full futures account information (`GET /fapi/v3/account`).
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn query_account(&self) -> AsterHttpResult<AsterAccountInfo> {
        self.signed_get(ASTER_ACCOUNT_PATH, AsterParams::new())
            .await
    }

    /// Queries position risk (`GET /fapi/v3/positionRisk`), optionally scoped to `symbol`.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn query_position_risk(
        &self,
        symbol: Option<&str>,
    ) -> AsterHttpResult<Vec<AsterPositionRisk>> {
        let params = AsterParams::new().with_opt("symbol", symbol);
        self.signed_get(ASTER_POSITION_RISK_PATH, params).await
    }

    /// Queries account trades / fills (`GET /fapi/v3/userTrades`).
    ///
    /// # Errors
    ///
    /// Returns an error if `from_id` is combined with time bounds or the request fails.
    pub async fn query_user_trades(
        &self,
        symbol: &str,
        start_time_ms: Option<i64>,
        end_time_ms: Option<i64>,
        from_id: Option<i64>,
        limit: Option<u32>,
    ) -> AsterHttpResult<Vec<AsterUserTrade>> {
        if from_id.is_some() && (start_time_ms.is_some() || end_time_ms.is_some()) {
            return Err(AsterHttpError::ValidationError(
                "userTrades does not accept `fromId` together with `startTime`/`endTime`"
                    .to_string(),
            ));
        }

        let params = AsterParams::new()
            .with("symbol", symbol)
            .with_opt("startTime", start_time_ms)
            .with_opt("endTime", end_time_ms)
            .with_opt("fromId", from_id)
            .with_opt("limit", limit);
        self.signed_get(ASTER_USER_TRADES_PATH, params).await
    }

    /// Changes initial leverage for `symbol` (`POST /fapi/v3/leverage`).
    ///
    /// # Errors
    ///
    /// Returns an error if leverage is invalid or the request fails.
    pub async fn change_leverage(
        &self,
        symbol: &str,
        leverage: u32,
    ) -> AsterHttpResult<AsterLeverageResponse> {
        if !(1..=125).contains(&leverage) {
            return Err(AsterHttpError::ValidationError(format!(
                "Aster leverage must be in 1..=125, got {leverage}"
            )));
        }

        let params = AsterParams::new()
            .with("symbol", symbol)
            .with("leverage", leverage);
        self.signed_post(ASTER_LEVERAGE_PATH, params, false).await
    }

    /// Queries the account commission rate for `symbol` (`GET /fapi/v3/commissionRate`).
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn query_commission_rate(
        &self,
        symbol: &str,
    ) -> AsterHttpResult<AsterCommissionRate> {
        let params = AsterParams::new().with("symbol", symbol);
        self.signed_get(ASTER_COMMISSION_RATE_PATH, params).await
    }

    /// Queries whether the account runs in hedge (dual-side) mode (`GET /fapi/v3/positionSide/dual`).
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn query_position_mode(&self) -> AsterHttpResult<AsterPositionModeResponse> {
        self.signed_get(ASTER_POSITION_SIDE_DUAL_PATH, AsterParams::new())
            .await
    }

    /// Creates a user data stream listen key (`POST /fapi/v3/listenKey`).
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn create_listen_key(&self) -> AsterHttpResult<String> {
        let response: AsterListenKeyResponse = self
            .signed_post(ASTER_LISTEN_KEY_PATH, AsterParams::new(), false)
            .await?;
        Ok(response.listen_key)
    }

    /// Renews the current listen key (`PUT /fapi/v3/listenKey`).
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn keepalive_listen_key(&self) -> AsterHttpResult<()> {
        let _: serde_json::Value = self
            .signed_put(ASTER_LISTEN_KEY_PATH, AsterParams::new())
            .await?;
        Ok(())
    }

    /// Closes the current listen key (`DELETE /fapi/v3/listenKey`).
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn close_listen_key(&self) -> AsterHttpResult<()> {
        let _: serde_json::Value = self
            .signed_delete(ASTER_LISTEN_KEY_PATH, AsterParams::new(), false)
            .await?;
        Ok(())
    }
}

fn truncate_body(body: &[u8]) -> String {
    String::from_utf8_lossy(body)
        .chars()
        .take(MAX_ERROR_BODY_CHARS)
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{
        Router,
        body::to_bytes,
        extract::Request,
        http::{HeaderMap, HeaderName, HeaderValue, StatusCode},
        response::IntoResponse,
    };
    use rstest::rstest;

    use super::*;
    use crate::common::enums::AsterEnvironment;

    const TEST_PRIVATE_KEY: &str =
        "0xff3bdd43534543d421f05aec535965b5050ad6ac15345435345435453495e771";

    fn credential() -> AsterCredential {
        AsterCredential::resolve_with_env(
            Some(TEST_PRIVATE_KEY),
            None,
            None,
            AsterEnvironment::Testnet,
            |_| None,
        )
        .unwrap()
    }

    #[rstest]
    #[case(429, None, Some(Duration::from_secs(RATE_LIMIT_COOLDOWN_SECS)))]
    #[case(418, None, Some(Duration::from_secs(IP_BAN_COOLDOWN_SECS)))]
    #[case(429, Some("3"), Some(Duration::from_secs(3)))]
    #[case(418, Some("259200"), Some(Duration::from_secs(MAX_COOLDOWN_SECS)))]
    #[case(200, None, None)]
    fn test_cooldown_for_status(
        #[case] status: u16,
        #[case] retry_after: Option<&str>,
        #[case] expected: Option<Duration>,
    ) {
        assert_eq!(
            AsterHttpClient::cooldown_for_status(status, retry_after),
            expected
        );
    }

    #[tokio::test]
    async fn test_signed_payload_generated_after_rate_limit_wait() {
        let bodies = Arc::new(Mutex::new(Vec::<String>::new()));
        let bodies_clone = Arc::clone(&bodies);
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);

        let router = Router::new().fallback(move |req: Request| {
            let bodies = Arc::clone(&bodies_clone);
            let hits = Arc::clone(&hits_clone);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                let bytes = to_bytes(req.into_body(), 1024 * 64).await.unwrap();
                bodies
                    .lock()
                    .push(String::from_utf8_lossy(&bytes).into_owned());
                (StatusCode::OK, "{}")
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });

        let quota = Quota::with_period(Duration::from_millis(300)).unwrap();
        let client = AsterHttpClient::with_quotas(
            &format!("http://{addr}"),
            Some(credential()),
            Some(5),
            None,
            vec![(ASTER_GLOBAL_RATE_KEY.to_string(), quota)],
        )
        .unwrap();

        let params = AsterParams::new().with("symbol", "BTCUSDT");
        let _: serde_json::Value = client
            .signed_post(ASTER_ORDER_PATH, params.clone(), false)
            .await
            .unwrap();

        let queued_future =
            client.signed_post::<serde_json::Value>(ASTER_ORDER_PATH, params, false);
        tokio::pin!(queued_future);
        assert!(futures_util::poll!(&mut queued_future).is_pending());
        let after_queued = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64;
        queued_future.await.unwrap();

        let recorded = bodies.lock();
        let nonce: u64 = recorded[1]
            .split('&')
            .find_map(|field| field.strip_prefix("nonce="))
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            nonce >= after_queued,
            "nonce must be minted after quota wait"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn test_429_arms_cooldown_and_does_not_retry_post() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);
        let router = Router::new().fallback(move || {
            let hits = Arc::clone(&hits_clone);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                let mut headers = HeaderMap::new();
                headers.insert(
                    HeaderName::from_static("retry-after"),
                    HeaderValue::from_static("2"),
                );
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    headers,
                    r#"{"code":-1003,"msg":"Too many requests."}"#,
                )
                    .into_response()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });

        let client =
            AsterHttpClient::new(&format!("http://{addr}"), Some(credential()), Some(5), None)
                .unwrap();

        let err = client
            .submit_order(AsterParams::new().with("symbol", "BTCUSDT"))
            .await
            .unwrap_err();
        assert!(err.is_rate_limited(), "{err}");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(client.cooldown_remaining().is_some());
        server.abort();
    }
}
