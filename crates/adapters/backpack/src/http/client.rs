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

//! Raw and domain HTTP clients for Backpack Exchange REST endpoints.
//!
//! Signed requests acquire rate-limit quota via `HttpClient::await_rate_limits` *before*
//! generating the Ed25519 timestamp and signature, then send without rate-limit keys so
//! signatures never expire while waiting in a local quota queue and quota is never charged twice.

use std::{
    num::NonZeroU32,
    str::FromStr,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use ahash::AHashSet;
use dashmap::DashMap;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::node::config::InstrumentProviderConfig;
use nautilus_model::{
    identifiers::{InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
};
use nautilus_network::{
    http::{
        HttpClient, HttpRedirectPolicy, HttpResponse, Method, create_standard_nautilus_headers,
        parse_retry_after,
    },
    ratelimiter::quota::Quota,
    retry::{RetryConfig, RetryManager},
};
use serde::de::DeserializeOwned;
use ustr::Ustr;

use crate::{
    common::{
        consts::{
            BACKPACK_DEFAULT_HTTP_TIMEOUT_SECS, BACKPACK_HISTORY_MAX_LIMIT,
            BACKPACK_MAX_HISTORY_PAGES, BACKPACK_RATE_LIMIT_DEFAULT, BACKPACK_RATE_LIMIT_HISTORY,
            BACKPACK_VENUE,
        },
        credential::BackpackCredential,
        enums::{BackpackEnvironment, BackpackSortDirection},
        symbol::is_valid_usdc_perp_symbol,
        urls::backpack_http_base_url,
    },
    http::{
        error::{BackpackHttpError, BackpackHttpResult, parse_venue_error},
        models::{
            BackpackCancelAllOutcome, BackpackCancelOutcome, BackpackCapitalResponse,
            BackpackCollateral, BackpackDepthSnapshot, BackpackFill, BackpackFundingRate,
            BackpackMarkPrice, BackpackMarket, BackpackOrder, BackpackPosition, BackpackTicker,
            BackpackTrade,
        },
        parse::{is_eligible_usdc_perp, parse_perp_instrument},
        query::{
            BackpackDepthQuery, BackpackExecuteOrderParams, BackpackFillHistoryQuery,
            BackpackOrderHistoryQuery, BackpackOrderTargetParams,
        },
    },
    signing::{BackpackParameters, BackpackReceiveWindow, BackpackScalar},
};

const ENDPOINT_MARKETS: &str = "/api/v1/markets";
const ENDPOINT_DEPTH: &str = "/api/v1/depth";
const ENDPOINT_TICKERS: &str = "/api/v1/tickers";
const ENDPOINT_MARK_PRICES: &str = "/api/v1/markPrices";
const ENDPOINT_TRADES: &str = "/api/v1/trades";
const ENDPOINT_FUNDING_RATES: &str = "/api/v1/fundingRates";
const ENDPOINT_CAPITAL: &str = "/api/v1/capital";
const ENDPOINT_COLLATERAL: &str = "/api/v1/capital/collateral";
const ENDPOINT_POSITION: &str = "/api/v1/position";
const ENDPOINT_ORDER: &str = "/api/v1/order";
const ENDPOINT_ORDERS: &str = "/api/v1/orders";
const ENDPOINT_ORDER_HISTORY: &str = "/wapi/v1/history/orders";
const ENDPOINT_FILL_HISTORY: &str = "/wapi/v1/history/fills";

const HEADER_CONTENT_TYPE: &str = "content-type";
const HEADER_RETRY_AFTER: &str = "retry-after";
const CONTENT_TYPE_JSON: &str = "application/json; charset=utf-8";
const DEFAULT_REQ_PER_SEC: NonZeroU32 = NonZeroU32::new(20).unwrap();
const HISTORY_REQ_PER_MIN: NonZeroU32 = NonZeroU32::new(30).unwrap();

/// Low-level HTTP client mapping 1:1 to Backpack Exchange REST endpoints.
#[derive(Clone, Debug)]
pub struct BackpackRawHttpClient {
    base_url: String,
    client: HttpClient,
    credential: Option<BackpackCredential>,
    window: BackpackReceiveWindow,
    retry_manager: RetryManager<BackpackHttpError>,
}

impl BackpackRawHttpClient {
    /// Creates an unauthenticated or authenticated [`BackpackRawHttpClient`].
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying `nautilus-network` HTTP client cannot be constructed.
    pub fn new(
        environment: BackpackEnvironment,
        base_url: Option<String>,
        timeout_secs: u64,
        proxy_url: Option<String>,
        credential: Option<BackpackCredential>,
        window: BackpackReceiveWindow,
    ) -> BackpackHttpResult<Self> {
        let base_url = base_url
            .unwrap_or_else(|| backpack_http_base_url(environment).to_string())
            .trim_end_matches('/')
            .to_string();

        // Standard endpoints: 20 req/s burst; history endpoints: 60 req / 2 min (= 30 req/min).
        let default_quota = Quota::per_second(DEFAULT_REQ_PER_SEC)
            .ok_or_else(|| BackpackHttpError::Validation("invalid default quota".to_string()))?;
        let history_quota = Quota::per_minute(HISTORY_REQ_PER_MIN);

        let client = HttpClient::builder()
            .redirect_policy(HttpRedirectPolicy::Reject)
            .header_keys(vec![HEADER_RETRY_AFTER.to_string()])
            .headers(create_standard_nautilus_headers().into_iter().collect())
            .default_quota(default_quota)
            .keyed_quotas(vec![
                (BACKPACK_RATE_LIMIT_DEFAULT.to_string(), default_quota),
                (BACKPACK_RATE_LIMIT_HISTORY.to_string(), history_quota),
            ])
            .timeout_secs(timeout_secs.max(1))
            .maybe_proxy_url(proxy_url)
            .build()?;

        let retry_manager = RetryManager::new(RetryConfig {
            max_retries: 2,
            initial_delay_ms: 150,
            max_delay_ms: 1_500,
            backoff_factor: 2.0,
            jitter_ms: 50,
            operation_timeout_ms: Some(
                timeout_secs.max(BACKPACK_DEFAULT_HTTP_TIMEOUT_SECS) * 1_000,
            ),
            immediate_first: false,
            max_elapsed_ms: None,
        });

        Ok(Self {
            base_url,
            client,
            credential,
            window,
            retry_manager,
        })
    }

    /// Returns the configured REST base URL.
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Overrides the retry manager (intended for deterministic tests).
    pub fn set_retry_manager(&mut self, retry_manager: RetryManager<BackpackHttpError>) {
        self.retry_manager = retry_manager;
    }

    fn require_credential(&self) -> BackpackHttpResult<&BackpackCredential> {
        self.credential.as_ref().ok_or_else(|| {
            BackpackHttpError::Credentials(
                "authenticated Backpack endpoint requires Ed25519 credentials".to_string(),
            )
        })
    }

    fn now_ms() -> BackpackHttpResult<u64> {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| BackpackHttpError::Validation(format!("system clock error: {e}")))?;
        u64::try_from(dur.as_millis())
            .map_err(|_| BackpackHttpError::Validation("timestamp overflow".to_string()))
    }

    fn build_url(&self, path: &str, params: &BackpackParameters) -> String {
        let query = params.query_string();
        if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        }
    }

    async fn send_read<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &BackpackParameters,
        instruction: Option<&str>,
        quota_key: &'static str,
    ) -> BackpackHttpResult<T> {
        let key = [Ustr::from(quota_key)];
        let url = self.build_url(path, params);

        let response = self
            .retry_manager
            .invocation(
                "backpack_http_read",
                || async {
                    self.client.await_rate_limits(Some(&key)).await;
                    let headers = if let Some(instr) = instruction {
                        let cred = self.require_credential()?;
                        let ts = Self::now_ms()?;
                        let h = cred
                            .rest_headers(instr, params, ts, self.window)
                            .map_err(|e| BackpackHttpError::Credentials(e.to_string()))?;
                        Some(h)
                    } else {
                        None
                    };

                    // Rate-limit keys intentionally omitted: quota was already awaited prior to signing.
                    let resp = self
                        .client
                        .request(Method::GET, url.clone(), None, headers, None, None, None)
                        .await?;
                    Self::check_status(resp)
                },
                BackpackHttpError::is_retryable_read,
                |e| BackpackHttpError::Timeout(e.to_string()),
            )
            .retry_delay(&|err: &BackpackHttpError| err.retry_after())
            .execute()
            .await?;

        Self::decode_json(&response.body)
    }

    async fn send_signed_mutation(
        &self,
        method: Method,
        path: &str,
        instruction: &str,
        params: &BackpackParameters,
    ) -> BackpackHttpResult<HttpResponse> {
        let cred = self.require_credential()?;
        let key = [Ustr::from(BACKPACK_RATE_LIMIT_DEFAULT)];
        let url = format!("{}{}", self.base_url, path);
        let body = params
            .json_bytes()
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;

        // Acquire quota before stamping timestamp and signing.
        self.client.await_rate_limits(Some(&key)).await;
        let ts = Self::now_ms()?;
        let mut headers = cred
            .rest_headers(instruction, params, ts, self.window)
            .map_err(|e| BackpackHttpError::Credentials(e.to_string()))?;
        headers.insert(
            HEADER_CONTENT_TYPE.to_string(),
            CONTENT_TYPE_JSON.to_string(),
        );

        let resp = self
            .client
            .request(method, url, None, Some(headers), Some(body), None, None)
            .await?;
        Self::check_status(resp)
    }

    fn check_status(response: HttpResponse) -> BackpackHttpResult<HttpResponse> {
        let status = response.status.as_u16();
        if (200..300).contains(&status) {
            return Ok(response);
        }
        let now = jiff::Timestamp::now();
        let retry_after = response
            .headers
            .get(HEADER_RETRY_AFTER)
            .and_then(|v| parse_retry_after(v, now));
        Err(parse_venue_error(status, &response.body, retry_after))
    }

    fn decode_json<T: DeserializeOwned>(body: &[u8]) -> BackpackHttpResult<T> {
        serde_json::from_slice(body).map_err(|e| {
            let preview: String = String::from_utf8_lossy(body).chars().take(240).collect();
            BackpackHttpError::Decode(format!("{e} (body: {preview})"))
        })
    }

    /// `GET /api/v1/markets`.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP request fails or response decoding fails.
    pub async fn get_markets(&self) -> BackpackHttpResult<Vec<BackpackMarket>> {
        self.send_read(
            ENDPOINT_MARKETS,
            &BackpackParameters::default(),
            None,
            BACKPACK_RATE_LIMIT_DEFAULT,
        )
        .await
    }

    /// `GET /api/v1/depth`.
    ///
    /// # Errors
    ///
    /// Returns an error if parameters are invalid or the request fails.
    pub async fn get_depth(
        &self,
        query: &BackpackDepthQuery,
    ) -> BackpackHttpResult<BackpackDepthSnapshot> {
        let params = query
            .to_parameters()
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        self.send_read(ENDPOINT_DEPTH, &params, None, BACKPACK_RATE_LIMIT_DEFAULT)
            .await
    }

    /// `GET /api/v1/tickers`.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn get_tickers(&self) -> BackpackHttpResult<Vec<BackpackTicker>> {
        self.send_read(
            ENDPOINT_TICKERS,
            &BackpackParameters::default(),
            None,
            BACKPACK_RATE_LIMIT_DEFAULT,
        )
        .await
    }

    /// `GET /api/v1/markPrices`.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn get_mark_prices(
        &self,
        symbol: Option<&str>,
    ) -> BackpackHttpResult<Vec<BackpackMarkPrice>> {
        let mut params = BackpackParameters::default();
        params
            .insert(
                "symbol",
                symbol.map(|s| BackpackScalar::Token(s.to_string())),
            )
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        self.send_read(
            ENDPOINT_MARK_PRICES,
            &params,
            None,
            BACKPACK_RATE_LIMIT_DEFAULT,
        )
        .await
    }

    /// `GET /api/v1/trades`.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn get_trades(
        &self,
        symbol: &str,
        limit: Option<u32>,
    ) -> BackpackHttpResult<Vec<BackpackTrade>> {
        let mut params = BackpackParameters::default();
        params
            .insert("symbol", Some(BackpackScalar::Token(symbol.to_string())))
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        params
            .insert(
                "limit",
                limit.map(|v| BackpackScalar::Unsigned(u64::from(v.clamp(1, 1_000)))),
            )
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        self.send_read(ENDPOINT_TRADES, &params, None, BACKPACK_RATE_LIMIT_DEFAULT)
            .await
    }

    /// `GET /api/v1/fundingRates`.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails.
    pub async fn get_funding_rates(
        &self,
        symbol: &str,
        limit: Option<u32>,
    ) -> BackpackHttpResult<Vec<BackpackFundingRate>> {
        let mut params = BackpackParameters::default();
        params
            .insert("symbol", Some(BackpackScalar::Token(symbol.to_string())))
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        params
            .insert(
                "limit",
                limit.map(|v| BackpackScalar::Unsigned(u64::from(v.clamp(1, 1_000)))),
            )
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        self.send_read(
            ENDPOINT_FUNDING_RATES,
            &params,
            None,
            BACKPACK_RATE_LIMIT_HISTORY,
        )
        .await
    }

    /// `GET /api/v1/capital` (`balanceQuery`).
    ///
    /// # Errors
    ///
    /// Returns an error if credentials are missing or the request fails.
    pub async fn get_capital(&self) -> BackpackHttpResult<BackpackCapitalResponse> {
        self.send_read(
            ENDPOINT_CAPITAL,
            &BackpackParameters::default(),
            Some("balanceQuery"),
            BACKPACK_RATE_LIMIT_DEFAULT,
        )
        .await
    }

    /// `GET /api/v1/capital/collateral` (`collateralQuery`).
    ///
    /// # Errors
    ///
    /// Returns an error if credentials are missing or the request fails.
    pub async fn get_collateral(&self) -> BackpackHttpResult<BackpackCollateral> {
        self.send_read(
            ENDPOINT_COLLATERAL,
            &BackpackParameters::default(),
            Some("collateralQuery"),
            BACKPACK_RATE_LIMIT_DEFAULT,
        )
        .await
    }

    /// `GET /api/v1/position` (`positionQuery`).
    ///
    /// # Errors
    ///
    /// Returns an error if credentials are missing or the request fails.
    pub async fn get_positions(
        &self,
        symbol: Option<&str>,
    ) -> BackpackHttpResult<Vec<BackpackPosition>> {
        let mut params = BackpackParameters::default();
        params
            .insert(
                "symbol",
                symbol.map(|s| BackpackScalar::Token(s.to_string())),
            )
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        self.send_read(
            ENDPOINT_POSITION,
            &params,
            Some("positionQuery"),
            BACKPACK_RATE_LIMIT_DEFAULT,
        )
        .await
    }

    /// `GET /api/v1/order` (`orderQuery` — resting orders only).
    ///
    /// # Errors
    ///
    /// Returns an error if parameters are invalid or the order is not resting (404).
    pub async fn get_open_order(
        &self,
        target: &BackpackOrderTargetParams,
    ) -> BackpackHttpResult<BackpackOrder> {
        let params = target
            .to_parameters()
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        self.send_read(
            ENDPOINT_ORDER,
            &params,
            Some("orderQuery"),
            BACKPACK_RATE_LIMIT_DEFAULT,
        )
        .await
    }

    /// `GET /api/v1/orders` (`orderQueryAll`).
    ///
    /// # Errors
    ///
    /// Returns an error if credentials are missing or the request fails.
    pub async fn get_open_orders(
        &self,
        symbol: Option<&str>,
    ) -> BackpackHttpResult<Vec<BackpackOrder>> {
        let mut params = BackpackParameters::default();
        params
            .insert(
                "symbol",
                symbol.map(|s| BackpackScalar::Token(s.to_string())),
            )
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        params
            .insert(
                "marketType",
                Some(BackpackScalar::Token("PERP".to_string())),
            )
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        self.send_read(
            ENDPOINT_ORDERS,
            &params,
            Some("orderQueryAll"),
            BACKPACK_RATE_LIMIT_DEFAULT,
        )
        .await
    }

    /// `GET /wapi/v1/history/orders` (`orderHistoryQueryAll`), single page.
    ///
    /// # Errors
    ///
    /// Returns an error if parameters are invalid or the request fails.
    pub async fn get_order_history_page(
        &self,
        query: &BackpackOrderHistoryQuery,
    ) -> BackpackHttpResult<Vec<BackpackOrder>> {
        let params = query
            .to_parameters()
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        self.send_read(
            ENDPOINT_ORDER_HISTORY,
            &params,
            Some("orderHistoryQueryAll"),
            BACKPACK_RATE_LIMIT_HISTORY,
        )
        .await
    }

    /// Paginates `GET /wapi/v1/history/orders` up to [`BACKPACK_MAX_HISTORY_PAGES`].
    ///
    /// Returns `(orders, complete)` where `complete` is `false` when the page cap was reached
    /// while pages were still full.
    ///
    /// # Errors
    ///
    /// Propagates any HTTP or decode error.
    pub async fn get_order_history(
        &self,
        symbol: Option<&str>,
        order_id: Option<&str>,
    ) -> BackpackHttpResult<(Vec<BackpackOrder>, bool)> {
        let mut all = Vec::new();
        let mut offset = 0_u64;
        for _ in 0..BACKPACK_MAX_HISTORY_PAGES {
            let page = self
                .get_order_history_page(&BackpackOrderHistoryQuery {
                    symbol: symbol.map(ToOwned::to_owned),
                    order_id: order_id.map(ToOwned::to_owned),
                    limit: Some(BACKPACK_HISTORY_MAX_LIMIT),
                    offset: Some(offset),
                    sort_direction: Some(BackpackSortDirection::Desc),
                })
                .await?;
            let count = page.len();
            all.extend(page);
            if count < BACKPACK_HISTORY_MAX_LIMIT as usize {
                return Ok((all, true));
            }
            offset = offset.saturating_add(count as u64);
        }
        Ok((all, false))
    }

    /// `GET /wapi/v1/history/fills` (`fillHistoryQueryAll`), single page.
    ///
    /// # Errors
    ///
    /// Returns an error if parameters are invalid or the request fails.
    pub async fn get_fill_history_page(
        &self,
        query: &BackpackFillHistoryQuery,
    ) -> BackpackHttpResult<Vec<BackpackFill>> {
        let params = query
            .to_parameters()
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        self.send_read(
            ENDPOINT_FILL_HISTORY,
            &params,
            Some("fillHistoryQueryAll"),
            BACKPACK_RATE_LIMIT_HISTORY,
        )
        .await
    }

    /// Paginates `GET /wapi/v1/history/fills` up to [`BACKPACK_MAX_HISTORY_PAGES`].
    ///
    /// Returns `(fills, complete)` where `complete` is `false` when the page cap was reached
    /// while pages were still full.
    ///
    /// # Errors
    ///
    /// Propagates any HTTP or decode error.
    pub async fn get_fill_history(
        &self,
        symbol: Option<&str>,
        order_id: Option<&str>,
        from_ms: Option<i64>,
        to_ms: Option<i64>,
    ) -> BackpackHttpResult<(Vec<BackpackFill>, bool)> {
        let mut all = Vec::new();
        let mut offset = 0_u64;
        for _ in 0..BACKPACK_MAX_HISTORY_PAGES {
            let page = self
                .get_fill_history_page(&BackpackFillHistoryQuery {
                    symbol: symbol.map(ToOwned::to_owned),
                    order_id: order_id.map(ToOwned::to_owned),
                    from: from_ms,
                    to: to_ms,
                    limit: Some(BACKPACK_HISTORY_MAX_LIMIT),
                    offset: Some(offset),
                    sort_direction: Some(BackpackSortDirection::Desc),
                })
                .await?;
            let count = page.len();
            all.extend(page);
            if count < BACKPACK_HISTORY_MAX_LIMIT as usize {
                return Ok((all, true));
            }
            offset = offset.saturating_add(count as u64);
        }
        Ok((all, false))
    }

    /// `POST /api/v1/order` (`orderExecute`).
    ///
    /// Never retried automatically so ambiguous network failures cannot duplicate orders.
    ///
    /// # Errors
    ///
    /// Returns an error if validation fails, the venue rejects the order, or transport fails.
    pub async fn execute_order(
        &self,
        order: &BackpackExecuteOrderParams,
    ) -> BackpackHttpResult<BackpackOrder> {
        let params = order
            .to_parameters()
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        let resp = self
            .send_signed_mutation(Method::POST, ENDPOINT_ORDER, "orderExecute", &params)
            .await?;
        Self::decode_json(&resp.body)
    }

    /// `DELETE /api/v1/order` (`orderCancel`) with JSON body via `HttpClient::request`.
    ///
    /// Handles both `200 OK` (cancelled order payload) and `202 Accepted` (pending async cancel).
    ///
    /// # Errors
    ///
    /// Returns an error if validation fails, the venue rejects the cancel, or transport fails.
    pub async fn cancel_order(
        &self,
        target: &BackpackOrderTargetParams,
    ) -> BackpackHttpResult<BackpackCancelOutcome> {
        let params = target
            .to_parameters()
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        let resp = self
            .send_signed_mutation(Method::DELETE, ENDPOINT_ORDER, "orderCancel", &params)
            .await?;
        if resp.status.as_u16() == 202 || resp.body.is_empty() {
            return Ok(BackpackCancelOutcome::Pending);
        }
        Ok(BackpackCancelOutcome::Cancelled(Box::new(
            Self::decode_json(&resp.body)?,
        )))
    }

    /// `DELETE /api/v1/orders` (`orderCancelAll`) with JSON body `{"symbol": "..."}`.
    ///
    /// Handles both `200 OK` (cancelled orders) and `202 Accepted` (pending async cancel-all).
    ///
    /// # Errors
    ///
    /// Returns an error if validation fails, the venue rejects the request, or transport fails.
    pub async fn cancel_all_orders(
        &self,
        symbol: &str,
    ) -> BackpackHttpResult<BackpackCancelAllOutcome> {
        let mut params = BackpackParameters::default();
        params
            .insert("symbol", Some(BackpackScalar::Token(symbol.to_string())))
            .map_err(|e| BackpackHttpError::Validation(e.to_string()))?;
        let resp = self
            .send_signed_mutation(Method::DELETE, ENDPOINT_ORDERS, "orderCancelAll", &params)
            .await?;
        if resp.status.as_u16() == 202 || resp.body.is_empty() {
            return Ok(BackpackCancelAllOutcome::Pending);
        }
        Ok(BackpackCancelAllOutcome::Cancelled(Self::decode_json(
            &resp.body,
        )?))
    }
}

/// High-level Backpack HTTP client owning instrument cache and funding-interval metadata.
#[derive(Clone, Debug)]
pub struct BackpackHttpClient {
    inner: BackpackRawHttpClient,
    venue: Venue,
    instruments: Arc<DashMap<InstrumentId, InstrumentAny>>,
    symbols_to_ids: Arc<DashMap<String, InstrumentId>>,
    funding_intervals_ms: Arc<DashMap<InstrumentId, u64>>,
}

impl BackpackHttpClient {
    /// Creates a domain [`BackpackHttpClient`] wrapping a raw client.
    #[must_use]
    pub fn from_raw(inner: BackpackRawHttpClient) -> Self {
        Self {
            inner,
            venue: *BACKPACK_VENUE,
            instruments: Arc::new(DashMap::new()),
            symbols_to_ids: Arc::new(DashMap::new()),
            funding_intervals_ms: Arc::new(DashMap::new()),
        }
    }

    /// Returns a reference to the underlying raw HTTP client.
    #[must_use]
    pub const fn raw(&self) -> &BackpackRawHttpClient {
        &self.inner
    }

    /// Returns a shared handle to the instrument cache.
    #[must_use]
    pub fn instruments_cache(&self) -> Arc<DashMap<InstrumentId, InstrumentAny>> {
        Arc::clone(&self.instruments)
    }

    /// Looks up a cached instrument by Nautilus [`InstrumentId`].
    #[must_use]
    pub fn get_instrument(&self, instrument_id: &InstrumentId) -> Option<InstrumentAny> {
        self.instruments.get(instrument_id).map(|e| e.clone())
    }

    /// Looks up a cached instrument by native Backpack symbol.
    #[must_use]
    pub fn get_instrument_by_symbol(&self, symbol: &str) -> Option<InstrumentAny> {
        let id = *self.symbols_to_ids.get(symbol)?;
        self.get_instrument(&id)
    }

    /// Returns the cached funding interval in milliseconds for `instrument_id`.
    #[must_use]
    pub fn funding_interval_ms(&self, instrument_id: &InstrumentId) -> Option<u64> {
        self.funding_intervals_ms.get(instrument_id).map(|e| *e)
    }

    /// Inserts an instrument into the client cache.
    pub fn cache_instrument(&self, instrument: InstrumentAny) {
        let id = instrument.id();
        let sym = instrument.raw_symbol().to_string();
        self.symbols_to_ids.insert(sym, id);
        self.instruments.insert(id, instrument);
    }

    /// Fetches `/api/v1/markets`, parses eligible USDC perpetuals (including single-dot RWA perps),
    /// applies [`InstrumentProviderConfig`] selection (`load_all` / `load_ids`), and updates caches.
    ///
    /// # Errors
    ///
    /// Returns an error if `load_ids` contains an invalid Backpack `InstrumentId` or HTTP fails.
    pub async fn request_instruments(
        &self,
        provider_config: &InstrumentProviderConfig,
    ) -> anyhow::Result<Vec<InstrumentAny>> {
        let filter_ids = resolve_instrument_filter(provider_config, self.venue)?;
        let markets = self.inner.get_markets().await?;
        let ts_init: UnixNanos = get_atomic_clock_realtime().get_time_ns();

        let mut loaded = Vec::new();
        for market in &markets {
            if !is_eligible_usdc_perp(market) {
                continue;
            }
            match parse_perp_instrument(market, self.venue, ts_init) {
                Ok(instrument) => {
                    if let Some(ref allow) = filter_ids
                        && !allow.contains(&instrument.id())
                    {
                        continue;
                    }
                    if let Some(interval_ms) = market.funding_interval
                        && interval_ms > 0
                    {
                        self.funding_intervals_ms
                            .insert(instrument.id(), interval_ms);
                    }
                    self.cache_instrument(instrument.clone());
                    loaded.push(instrument);
                }
                Err(e) => {
                    if provider_config.log_warnings {
                        log::warn!("Skipping Backpack market {}: {e}", market.symbol);
                    }
                }
            }
        }

        if let Some(ref allow) = filter_ids {
            for id in allow {
                if !self.instruments.contains_key(id) && provider_config.log_warnings {
                    log::warn!(
                        "Configured Backpack instrument {id} not found in active USDC perps"
                    );
                }
            }
        }

        Ok(loaded)
    }
}

/// Validates and extracts an optional `InstrumentId` filter set from [`InstrumentProviderConfig`].
///
/// When `load_all` is `true` or `load_ids` is `None`, returns `Ok(None)` (load all eligible USDC
/// perpetuals). When `!load_all` and `load_ids` is `Some(ids)`, validates each entry as a Backpack
/// USDC perp `InstrumentId` and returns `Ok(Some(set))`.
///
/// # Errors
///
/// Returns an error if any `load_ids` entry fails `InstrumentId` parsing, targets another venue,
/// or is not a valid USDC perpetual symbol.
pub fn resolve_instrument_filter(
    config: &InstrumentProviderConfig,
    venue: Venue,
) -> anyhow::Result<Option<AHashSet<InstrumentId>>> {
    if config.load_all {
        return Ok(None);
    }
    let Some(ref raw_ids) = config.load_ids else {
        return Ok(None);
    };
    let mut set = AHashSet::with_capacity(raw_ids.len());
    for raw in raw_ids {
        let id = InstrumentId::from_str(raw.trim())
            .map_err(|e| anyhow::anyhow!("invalid Backpack instrument_id '{raw}': {e}"))?;
        anyhow::ensure!(
            id.venue == venue,
            "Backpack load_ids entry '{raw}' has venue {}, expected {venue}",
            id.venue
        );
        anyhow::ensure!(
            is_valid_usdc_perp_symbol(id.symbol.as_str()),
            "Backpack load_ids entry '{raw}' is not a supported USDC perpetual symbol"
        );
        set.insert(id);
    }
    Ok(Some(set))
}
