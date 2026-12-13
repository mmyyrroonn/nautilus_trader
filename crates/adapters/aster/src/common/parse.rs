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

//! Parsing helpers, instrument selection, and instrument conversion for Aster DEX.

use std::str::FromStr;

use ahash::AHashSet;
use anyhow::Context;
use nautilus_core::{Params, UnixNanos};
use nautilus_live::config::InstrumentProviderConfig;
use nautilus_model::{
    enums::AssetClass,
    identifiers::{InstrumentId, Symbol, Venue},
    instruments::{CryptoFuture, CryptoPerpetual, InstrumentAny, PerpetualContract},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

use crate::{
    common::{currency::resolve_currency, enums::AsterTradingStatus, symbol::format_instrument_id},
    http::models::AsterSymbolInfo,
};

const CONTRACT_TYPE_INFO_KEY: &str = "contract_type";
const CONTRACT_TYPE_PERPETUAL: &str = "PERPETUAL";
const CONTRACT_TYPE_TRADIFI_PERPETUAL: &str = "TRADIFI_PERPETUAL";
const CONTRACT_TYPE_CURRENT_WEEK: &str = "CURRENT_WEEK";
const CONTRACT_TYPE_NEXT_WEEK: &str = "NEXT_WEEK";
const CONTRACT_TYPE_CURRENT_MONTH: &str = "CURRENT_MONTH";
const CONTRACT_TYPE_NEXT_MONTH: &str = "NEXT_MONTH";
const CONTRACT_TYPE_CURRENT_QUARTER: &str = "CURRENT_QUARTER";
const CONTRACT_TYPE_NEXT_QUARTER: &str = "NEXT_QUARTER";

/// Converts a millisecond epoch timestamp into [`UnixNanos`], saturating on overflow.
#[must_use]
pub fn millis_to_nanos(millis: i64) -> UnixNanos {
    UnixNanos::from((millis.max(0) as u64).saturating_mul(1_000_000))
}

/// Parses a millisecond timestamp, returning an error for negative or out-of-range values.
///
/// # Errors
///
/// Returns an error if `millis` is negative or overflows `UnixNanos`.
pub fn parse_millis(millis: i64, field: &str) -> anyhow::Result<UnixNanos> {
    UnixNanos::from_millis_checked(millis).ok_or_else(|| {
        if millis < 0 {
            anyhow::anyhow!("invalid negative Aster {field} timestamp: {millis}")
        } else {
            anyhow::anyhow!("Aster {field} timestamp outside UnixNanos range: {millis}")
        }
    })
}

/// Parses a decimal string, naming the offending field in errors.
///
/// # Errors
///
/// Returns an error if `raw` is not a valid decimal number.
pub fn parse_decimal(raw: &str, field: &str) -> anyhow::Result<Decimal> {
    Decimal::from_str(raw.trim())
        .map_err(|e| anyhow::anyhow!("Invalid Aster decimal for `{field}`: '{raw}': {e}"))
}

/// Parses a decimal string into a [`Price`] at `precision`.
///
/// # Errors
///
/// Returns an error if `raw` cannot be parsed or represented at `precision`.
pub fn parse_price(raw: &str, precision: u8, field: &str) -> anyhow::Result<Price> {
    Price::from_decimal_dp(parse_decimal(raw, field)?, precision)
        .map_err(|e| anyhow::anyhow!("Invalid Aster price for `{field}`: '{raw}': {e}"))
}

/// Parses a decimal string into a non-negative [`Quantity`] at `precision`.
///
/// # Errors
///
/// Returns an error if `raw` cannot be parsed or represented at `precision`.
pub fn parse_quantity(raw: &str, precision: u8, field: &str) -> anyhow::Result<Quantity> {
    Quantity::from_decimal_dp(parse_decimal(raw, field)?.abs(), precision)
        .map_err(|e| anyhow::anyhow!("Invalid Aster quantity for `{field}`: '{raw}': {e}"))
}

/// Deserializes an `i64` that Aster may encode as either a JSON number or a JSON string.
///
/// # Errors
///
/// Returns a serde error if the value is neither an integer nor an integer string.
pub fn flexible_i64<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Repr {
        Int(i64),
        Str(String),
    }

    match Repr::deserialize(deserializer)? {
        Repr::Int(value) => Ok(value),
        Repr::Str(value) => value
            .trim()
            .parse::<i64>()
            .map_err(serde::de::Error::custom),
    }
}

/// Deserializes an `Option<i64>` that Aster may encode as a number, string, or null/missing.
///
/// # Errors
///
/// Returns a serde error if a present non-empty value cannot be parsed as `i64`.
pub fn flexible_opt_i64<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Repr {
        Int(i64),
        Str(String),
    }

    match Option::<Repr>::deserialize(deserializer)? {
        None => Ok(None),
        Some(Repr::Int(value)) => Ok(Some(value)),
        Some(Repr::Str(value)) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            trimmed
                .parse::<i64>()
                .map(Some)
                .map_err(serde::de::Error::custom)
        }
    }
}

/// Deserializes a `u64` that Aster may encode as either a JSON number or a JSON string.
///
/// # Errors
///
/// Returns a serde error if the value cannot be parsed as `u64`.
pub fn flexible_u64<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Repr {
        Uint(u64),
        Str(String),
    }

    match Repr::deserialize(deserializer)? {
        Repr::Uint(value) => Ok(value),
        Repr::Str(value) => value
            .trim()
            .parse::<u64>()
            .map_err(serde::de::Error::custom),
    }
}

/// Normalized Aster instrument selector built from [`InstrumentProviderConfig`].
#[derive(Clone, Debug)]
pub struct AsterInstrumentSelector {
    load_all: bool,
    load_ids: AHashSet<InstrumentId>,
    symbols: Option<AHashSet<String>>,
    bases: Option<AHashSet<String>>,
    quotes: Option<AHashSet<String>>,
    contract_types: Option<AHashSet<String>>,
}

impl AsterInstrumentSelector {
    /// Validates and constructs an [`AsterInstrumentSelector`] for `venue`.
    ///
    /// # Errors
    ///
    /// Returns an error if `filter_callable` is set, if any `load_ids` entry is malformed,
    /// duplicated, or targets a venue other than `venue`, or if `filters` contains unsupported
    /// keys or malformed values.
    pub fn new(config: &InstrumentProviderConfig, venue: Venue) -> anyhow::Result<Self> {
        if let Some(callable) = config
            .filter_callable
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            anyhow::bail!(
                "Aster v2 does not support instrument filter_callable {callable:?}; \
                 use `load_ids` or `filters` instead"
            );
        }

        let mut load_ids = AHashSet::new();
        if let Some(raw_ids) = &config.load_ids {
            for raw in raw_ids {
                let instrument_id = InstrumentId::from_str(raw)
                    .map_err(|e| anyhow::anyhow!("Invalid Aster load_ids value {raw:?}: {e}"))?;
                anyhow::ensure!(
                    instrument_id.venue == venue,
                    "Aster load_ids value {raw:?} must use venue {venue}"
                );
                anyhow::ensure!(
                    load_ids.insert(instrument_id),
                    "Duplicate Aster load_ids value {raw:?}"
                );
            }
        }

        for (key, value) in &config.filters {
            anyhow::ensure!(
                matches!(
                    key.as_str(),
                    "symbols" | "bases" | "quotes" | "contract_types"
                ),
                "Unsupported Aster instrument filter {key:?}"
            );
            validate_filter_strings(key, value)?;
        }

        Ok(Self {
            load_all: config.load_all,
            load_ids,
            symbols: extract_filter_set(config, "symbols")?,
            bases: extract_filter_set(config, "bases")?,
            quotes: extract_filter_set(config, "quotes")?,
            contract_types: extract_filter_set(config, "contract_types")?,
        })
    }

    /// Returns whether any instruments are selected for startup loading.
    ///
    /// When `load_all` is false and `load_ids` is empty, the adapter skips `exchangeInfo` on
    /// connect to avoid unnecessary rate-limited calls.
    #[must_use]
    pub fn should_fetch_exchange_info(&self) -> bool {
        self.load_all || !self.load_ids.is_empty()
    }

    /// Returns the explicit `load_ids` set.
    #[must_use]
    pub const fn load_ids(&self) -> &AHashSet<InstrumentId> {
        &self.load_ids
    }

    /// Returns whether `load_all` is enabled.
    #[must_use]
    pub const fn load_all(&self) -> bool {
        self.load_all
    }

    /// Returns whether the candidate symbol matches selection and filters.
    #[must_use]
    pub fn includes(
        &self,
        instrument_id: InstrumentId,
        symbol: &str,
        base: &str,
        quote: &str,
        contract_type: &str,
    ) -> bool {
        if !self.load_all && !self.load_ids.contains(&instrument_id) {
            return false;
        }

        matches_optional_filter(&self.symbols, symbol)
            && matches_optional_filter(&self.bases, base)
            && matches_optional_filter(&self.quotes, quote)
            && matches_optional_filter(&self.contract_types, contract_type)
    }
}

fn validate_filter_strings(name: &str, value: &Value) -> anyhow::Result<()> {
    let valid = match value {
        Value::String(s) => !s.trim().is_empty(),
        Value::Array(arr) => {
            !arr.is_empty()
                && arr
                    .iter()
                    .all(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
        }
        _ => false,
    };

    anyhow::ensure!(
        valid,
        "Aster instrument filter {name:?} must be a non-empty string or array of strings"
    );
    Ok(())
}

fn extract_filter_set(
    config: &InstrumentProviderConfig,
    key: &str,
) -> anyhow::Result<Option<AHashSet<String>>> {
    let Some(value) = config.filters.get(key) else {
        return Ok(None);
    };
    validate_filter_strings(key, value)?;
    let mut set = AHashSet::new();
    match value {
        Value::String(s) => {
            set.insert(s.trim().to_ascii_uppercase());
        }
        Value::Array(arr) => {
            for item in arr {
                if let Some(s) = item.as_str() {
                    set.insert(s.trim().to_ascii_uppercase());
                }
            }
        }
        _ => {}
    }
    Ok(Some(set))
}

fn matches_optional_filter(filter: &Option<AHashSet<String>>, candidate: &str) -> bool {
    filter
        .as_ref()
        .is_none_or(|allowed| allowed.contains(&candidate.trim().to_ascii_uppercase()))
}

fn get_filter<'a>(filters: &'a [Value], filter_type: &str) -> Option<&'a Value> {
    filters.iter().find(|f| {
        f.get("filterType")
            .and_then(Value::as_str)
            .is_some_and(|t| t == filter_type)
    })
}

fn parse_filter_string(filter: &Value, field: &str) -> anyhow::Result<String> {
    filter
        .get(field)
        .and_then(Value::as_str)
        .map(String::from)
        .ok_or_else(|| anyhow::anyhow!("Missing field '{field}' in filter"))
}

fn parse_filter_price(filter: &Value, field: &str) -> anyhow::Result<Price> {
    let raw = parse_filter_string(filter, field)?;
    Price::from_str(&raw).map_err(|e| anyhow::anyhow!("Failed to parse {field}='{raw}': {e}"))
}

fn parse_filter_quantity(filter: &Value, field: &str) -> anyhow::Result<Quantity> {
    let raw = parse_filter_string(filter, field)?;
    Quantity::from_str(&raw).map_err(|e| anyhow::anyhow!("Failed to parse {field}='{raw}': {e}"))
}

fn parse_min_notional(filters: &[Value], currency: Currency) -> Option<Money> {
    let filter = get_filter(filters, "MIN_NOTIONAL")?;
    let raw = filter.get("notional").and_then(Value::as_str)?;
    let amount = Decimal::from_str(raw.trim()).ok()?;
    if amount <= Decimal::ZERO {
        return None;
    }
    Money::from_decimal(amount, currency).ok()
}

fn parse_margin_fraction(raw: &str, fallback: Decimal) -> Decimal {
    Decimal::from_str(raw.trim())
        .ok()
        .and_then(|pct| pct.checked_div(Decimal::from(100)))
        .filter(|frac| *frac > Decimal::ZERO && *frac <= Decimal::ONE)
        .unwrap_or(fallback)
}

fn parse_tradifi_asset_class(symbol: &AsterSymbolInfo) -> anyhow::Result<AssetClass> {
    let underlying_type = symbol.underlying_type.as_deref().with_context(|| {
        format!(
            "Missing underlyingType for TRADIFI_PERPETUAL symbol '{}'",
            symbol.symbol
        )
    })?;

    match underlying_type {
        "EQUITY" | "CN_EQUITY" | "KR_EQUITY" | "HK_EQUITY" | "PREMARKET" => Ok(AssetClass::Equity),
        "COMMODITY" => Ok(AssetClass::Commodity),
        "FX" => Ok(AssetClass::FX),
        _ => anyhow::bail!(
            "Unsupported underlyingType '{underlying_type}' for TRADIFI_PERPETUAL symbol '{}'",
            symbol.symbol
        ),
    }
}

/// Parses an Aster USD-M `exchangeInfo` symbol entry into a Nautilus [`InstrumentAny`].
///
/// # Errors
///
/// Returns an error if the symbol is not actively trading, has an unsupported contract type,
/// lacks `PRICE_FILTER`/`LOT_SIZE`, or contains unparsable filter bounds.
pub fn parse_aster_instrument(
    symbol: &AsterSymbolInfo,
    venue: Venue,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
) -> anyhow::Result<InstrumentAny> {
    enum ContractKind {
        CryptoPerpetual,
        TradFi(AssetClass),
        Delivery,
    }

    if symbol.status != AsterTradingStatus::Trading {
        anyhow::bail!(
            "Symbol '{}' is not trading (status: {:?})",
            symbol.symbol,
            symbol.status
        );
    }

    let contract_kind = match symbol.contract_type.as_str() {
        CONTRACT_TYPE_PERPETUAL => ContractKind::CryptoPerpetual,
        CONTRACT_TYPE_TRADIFI_PERPETUAL => ContractKind::TradFi(parse_tradifi_asset_class(symbol)?),
        CONTRACT_TYPE_CURRENT_WEEK
        | CONTRACT_TYPE_NEXT_WEEK
        | CONTRACT_TYPE_CURRENT_MONTH
        | CONTRACT_TYPE_NEXT_MONTH
        | CONTRACT_TYPE_CURRENT_QUARTER
        | CONTRACT_TYPE_NEXT_QUARTER => ContractKind::Delivery,
        other => anyhow::bail!(
            "Unsupported Aster contractType '{other}' for symbol '{}'",
            symbol.symbol
        ),
    };

    let quote_currency = resolve_currency(symbol.quote_asset.as_str());
    let settlement_currency = resolve_currency(symbol.margin_asset.as_str());
    let instrument_id = format_instrument_id(&symbol.symbol, venue);
    let raw_symbol = Symbol::new(symbol.symbol.as_str());

    let price_filter = get_filter(&symbol.filters, "PRICE_FILTER")
        .context("Missing PRICE_FILTER in symbol filters")?;
    let tick_size = parse_filter_price(price_filter, "tickSize")?;
    anyhow::ensure!(
        !tick_size.is_zero(),
        "Invalid tickSize of 0 for symbol '{}'",
        symbol.symbol
    );
    let max_price = parse_filter_price(price_filter, "maxPrice").ok();
    let min_price = parse_filter_price(price_filter, "minPrice").ok();

    let lot_filter =
        get_filter(&symbol.filters, "LOT_SIZE").context("Missing LOT_SIZE in symbol filters")?;
    let step_size = parse_filter_quantity(lot_filter, "stepSize")?;
    anyhow::ensure!(
        !step_size.is_zero(),
        "Invalid stepSize of 0 for symbol '{}'",
        symbol.symbol
    );
    let max_quantity = parse_filter_quantity(lot_filter, "maxQty").ok();
    let min_quantity = parse_filter_quantity(lot_filter, "minQty").ok();

    let min_notional = parse_min_notional(&symbol.filters, quote_currency);

    let contract_info = Params::new(
        [(
            CONTRACT_TYPE_INFO_KEY.to_owned(),
            Value::from(symbol.contract_type.as_str()),
        )]
        .into_iter()
        .collect(),
    );

    let margin_init = parse_margin_fraction(&symbol.required_margin_percent, Decimal::ONE);
    let margin_maint = parse_margin_fraction(&symbol.maint_margin_percent, Decimal::new(1, 1));

    match contract_kind {
        ContractKind::TradFi(asset_class) => {
            let instrument = PerpetualContract::builder()
                .instrument_id(instrument_id)
                .raw_symbol(raw_symbol)
                .underlying(symbol.base_asset)
                .asset_class(asset_class)
                .quote_currency(quote_currency)
                .settlement_currency(settlement_currency)
                .is_inverse(false)
                .price_precision(tick_size.precision)
                .size_precision(step_size.precision)
                .price_increment(tick_size)
                .size_increment(step_size)
                .lot_size(step_size)
                .maybe_max_quantity(max_quantity)
                .maybe_min_quantity(min_quantity)
                .maybe_min_notional(min_notional)
                .maybe_max_price(max_price)
                .maybe_min_price(min_price)
                .margin_init(margin_init)
                .margin_maint(margin_maint)
                .info(contract_info)
                .ts_event(ts_event)
                .ts_init(ts_init)
                .build()?;
            Ok(InstrumentAny::PerpetualContract(instrument))
        }
        ContractKind::CryptoPerpetual => {
            let instrument = CryptoPerpetual::builder()
                .instrument_id(instrument_id)
                .raw_symbol(raw_symbol)
                .base_currency(resolve_currency(symbol.base_asset.as_str()))
                .quote_currency(quote_currency)
                .settlement_currency(settlement_currency)
                .is_inverse(false)
                .price_precision(tick_size.precision)
                .size_precision(step_size.precision)
                .price_increment(tick_size)
                .size_increment(step_size)
                .lot_size(step_size)
                .maybe_max_quantity(max_quantity)
                .maybe_min_quantity(min_quantity)
                .maybe_min_notional(min_notional)
                .maybe_max_price(max_price)
                .maybe_min_price(min_price)
                .margin_init(margin_init)
                .margin_maint(margin_maint)
                .info(contract_info)
                .ts_event(ts_event)
                .ts_init(ts_init)
                .build()?;
            Ok(InstrumentAny::CryptoPerpetual(instrument))
        }
        ContractKind::Delivery => {
            let activation_ns = parse_millis(symbol.onboard_date, "onboardDate")?;
            let expiration_ns = parse_millis(symbol.delivery_date, "deliveryDate")?;
            let instrument = CryptoFuture::builder()
                .instrument_id(instrument_id)
                .raw_symbol(raw_symbol)
                .underlying(resolve_currency(symbol.base_asset.as_str()))
                .quote_currency(quote_currency)
                .settlement_currency(settlement_currency)
                .is_inverse(false)
                .activation_ns(activation_ns)
                .expiration_ns(expiration_ns)
                .price_precision(tick_size.precision)
                .size_precision(step_size.precision)
                .price_increment(tick_size)
                .size_increment(step_size)
                .lot_size(step_size)
                .maybe_max_quantity(max_quantity)
                .maybe_min_quantity(min_quantity)
                .maybe_min_notional(min_notional)
                .maybe_max_price(max_price)
                .maybe_min_price(min_price)
                .margin_init(margin_init)
                .margin_maint(margin_maint)
                .info(contract_info)
                .ts_event(ts_event)
                .ts_init(ts_init)
                .build()?;
            Ok(InstrumentAny::CryptoFuture(instrument))
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::instruments::Instrument;
    use rstest::rstest;

    use super::*;
    use crate::{common::consts::ASTER_VENUE, http::models::AsterExchangeInfo};

    const EXCHANGE_INFO: &str = include_str!("../../test_data/http_exchange_info.json");

    #[rstest]
    fn test_parse_exchange_info_fixture_instruments() {
        let doc: Value = serde_json::from_str(EXCHANGE_INFO).unwrap();
        let info: AsterExchangeInfo = serde_json::from_value(doc["response"].clone()).unwrap();
        assert_eq!(info.symbols.len(), 2);

        let btc = parse_aster_instrument(
            &info.symbols[0],
            *ASTER_VENUE,
            millis_to_nanos(info.server_time),
            UnixNanos::from(1),
        )
        .unwrap();

        assert_eq!(btc.id(), InstrumentId::from("BTCUSDT-PERP.ASTER"));
        assert_eq!(btc.raw_symbol().as_str(), "BTCUSDT");
        assert_eq!(btc.price_precision(), 2);
        assert_eq!(btc.size_precision(), 3);
        assert_eq!(btc.price_increment(), Price::from("0.10"));
        assert_eq!(btc.size_increment(), Quantity::from("0.001"));
        assert_eq!(btc.min_notional(), Some(Money::new(5.0, Currency::USDT())));
    }

    #[rstest]
    fn test_selector_rejects_foreign_venue_and_filter_callable() {
        let foreign = InstrumentProviderConfig {
            load_all: false,
            load_ids: Some(vec!["BTCUSDT-PERP.BINANCE".to_string()]),
            ..Default::default()
        };
        let err = AsterInstrumentSelector::new(&foreign, *ASTER_VENUE)
            .unwrap_err()
            .to_string();
        assert!(err.contains("must use venue ASTER"), "{err}");

        let callable = InstrumentProviderConfig {
            filter_callable: Some("pkg:fn".to_string()),
            ..Default::default()
        };
        assert!(AsterInstrumentSelector::new(&callable, *ASTER_VENUE).is_err());
    }

    #[rstest]
    fn test_selector_prioritizes_load_ids_over_load_all() {
        let default_cfg = InstrumentProviderConfig::default();
        let default_sel = AsterInstrumentSelector::new(&default_cfg, *ASTER_VENUE).unwrap();
        assert!(!default_sel.should_fetch_exchange_info());

        let scoped_cfg = InstrumentProviderConfig {
            load_all: false,
            load_ids: Some(vec!["BTCUSDT-PERP.ASTER".to_string()]),
            ..Default::default()
        };
        let sel = AsterInstrumentSelector::new(&scoped_cfg, *ASTER_VENUE).unwrap();
        assert!(sel.should_fetch_exchange_info());
        assert!(sel.includes(
            InstrumentId::from("BTCUSDT-PERP.ASTER"),
            "BTCUSDT",
            "BTC",
            "USDT",
            "PERPETUAL"
        ));
        assert!(!sel.includes(
            InstrumentId::from("ETHUSDT-PERP.ASTER"),
            "ETHUSDT",
            "ETH",
            "USDT",
            "PERPETUAL"
        ));
    }
}
