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

//! Exact timestamp, decimal, grid-alignment, and Nautilus value parsing helpers.

use jiff::{Timestamp, civil::DateTime, tz::TimeZone};
use nautilus_core::UnixNanos;
use nautilus_model::types::{Price, Quantity, fixed::FIXED_PRECISION};
use rust_decimal::Decimal;

/// Converts Unix microseconds (`E` / `T` WS fields, `/api/v1/depth` `timestamp`) to [`UnixNanos`].
///
/// # Errors
///
/// Returns an error if `us * 1_000` overflows `u64`.
pub fn micros_to_unix_nanos(us: u64) -> anyhow::Result<UnixNanos> {
    let ns = us
        .checked_mul(1_000)
        .ok_or_else(|| anyhow::anyhow!("microsecond timestamp overflow: {us}"))?;
    Ok(UnixNanos::from(ns))
}

/// Converts Unix milliseconds (`nextFundingTimestamp`, trade `timestamp`, resting `createdAt`)
/// to [`UnixNanos`].
///
/// # Errors
///
/// Returns an error if `ms * 1_000_000` overflows `u64`.
pub fn millis_to_unix_nanos(ms: u64) -> anyhow::Result<UnixNanos> {
    let ns = ms
        .checked_mul(1_000_000)
        .ok_or_else(|| anyhow::anyhow!("millisecond timestamp overflow: {ms}"))?;
    Ok(UnixNanos::from(ns))
}

/// Converts a signed Unix millisecond timestamp to [`UnixNanos`].
///
/// # Errors
///
/// Returns an error if `ms` is negative or overflows `u64` nanoseconds.
pub fn signed_millis_to_unix_nanos(ms: i64) -> anyhow::Result<UnixNanos> {
    let ms =
        u64::try_from(ms).map_err(|_| anyhow::anyhow!("negative millisecond timestamp: {ms}"))?;
    millis_to_unix_nanos(ms)
}

/// Parses a Backpack UTC ISO-8601 timestamp (naive datetime such as
/// `2026-12-13T05:00:00` or `2026-12-13T05:00:00.123456`, or offset/Z-suffixed) to [`UnixNanos`].
///
/// # Errors
///
/// Returns an error if the timestamp cannot be parsed or is pre-epoch.
pub fn parse_utc_datetime_to_unix_nanos(raw: &str) -> anyhow::Result<UnixNanos> {
    let ts = if let Ok(ts) = raw.parse::<Timestamp>() {
        ts
    } else {
        let dt: DateTime = raw
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid Backpack UTC datetime '{raw}': {e}"))?;
        dt.to_zoned(TimeZone::UTC)
            .map_err(|e| anyhow::anyhow!("failed to resolve UTC datetime '{raw}': {e}"))?
            .timestamp()
    };

    let ns = u64::try_from(ts.as_nanosecond())
        .map_err(|_| anyhow::anyhow!("Backpack timestamp out of UnixNanos range: '{raw}'"))?;
    Ok(UnixNanos::from(ns))
}

/// Returns the decimal precision (scale after stripping trailing zeros) of a positive increment.
///
/// # Errors
///
/// Returns an error if the increment is non-positive or exceeds [`FIXED_PRECISION`].
pub fn increment_precision(increment: Decimal, field: &str) -> anyhow::Result<u8> {
    anyhow::ensure!(
        increment > Decimal::ZERO,
        "Backpack {field} must be positive, was {increment}"
    );
    let scale = increment.normalize().scale();
    let precision = u8::try_from(scale)
        .map_err(|_| anyhow::anyhow!("Backpack {field} scale exceeds u8: {scale}"))?;
    anyhow::ensure!(
        precision <= FIXED_PRECISION,
        "Backpack {field} precision {precision} exceeds FIXED_PRECISION ({FIXED_PRECISION})"
    );
    Ok(precision)
}

/// Rounds venue min/max bounds inward onto the instrument's tick/step grid.
///
/// # Errors
///
/// Returns an error if `max < min`, arithmetic overflows, or no valid grid point lies in `[min, max]`.
pub fn align_bounds_inward(
    min: Decimal,
    max: Option<Decimal>,
    increment: Decimal,
    field: &str,
) -> anyhow::Result<(Decimal, Option<Decimal>)> {
    anyhow::ensure!(max.is_none_or(|m| m >= min), "Backpack {field} max < min");

    let min_rem = min
        .checked_rem(increment)
        .ok_or_else(|| anyhow::anyhow!("Backpack {field} min remainder overflow"))?;
    let aligned_min = if min_rem.is_zero() {
        min
    } else {
        increment
            .checked_sub(min_rem)
            .and_then(|offset| min.checked_add(offset))
            .ok_or_else(|| anyhow::anyhow!("Backpack {field} min alignment overflow"))?
    };

    let aligned_max = max
        .map(|value| {
            value
                .checked_rem(increment)
                .and_then(|rem| value.checked_sub(rem))
                .ok_or_else(|| anyhow::anyhow!("Backpack {field} max alignment overflow"))
        })
        .transpose()?;

    anyhow::ensure!(
        aligned_max.is_none_or(|m| m >= aligned_min),
        "Backpack {field} aligned max < aligned min"
    );
    Ok((aligned_min, aligned_max))
}

/// Constructs a [`Price`] from a [`Decimal`] at `precision`.
///
/// # Errors
///
/// Returns an error if `precision > FIXED_PRECISION` or conversion fails.
pub fn price_from_decimal(value: Decimal, precision: u8) -> anyhow::Result<Price> {
    anyhow::ensure!(
        precision <= FIXED_PRECISION,
        "price precision {precision} exceeds FIXED_PRECISION"
    );
    Price::from_decimal_dp(value, precision).map_err(|e| anyhow::anyhow!("{e}"))
}

/// Constructs a [`Quantity`] from a [`Decimal`] at `precision`.
///
/// # Errors
///
/// Returns an error if `value` is negative, `precision > FIXED_PRECISION`, or conversion fails.
pub fn quantity_from_decimal(value: Decimal, precision: u8) -> anyhow::Result<Quantity> {
    anyhow::ensure!(
        value >= Decimal::ZERO,
        "quantity must be non-negative, was {value}"
    );
    anyhow::ensure!(
        precision <= FIXED_PRECISION,
        "quantity precision {precision} exceeds FIXED_PRECISION"
    );
    Quantity::from_decimal_dp(value, precision).map_err(|e| anyhow::anyhow!("{e}"))
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_timestamp_conversions() {
        assert_eq!(
            micros_to_unix_nanos(1_790_915_525_118_154)
                .unwrap()
                .as_u64(),
            1_790_915_525_118_154_000
        );
        assert_eq!(
            millis_to_unix_nanos(1_797_138_000_000).unwrap().as_u64(),
            1_797_138_000_000_000_000
        );
        assert!(micros_to_unix_nanos(u64::MAX).is_err());
        assert!(signed_millis_to_unix_nanos(-1).is_err());

        let naive = parse_utc_datetime_to_unix_nanos("2026-12-13T05:00:00").unwrap();
        let suffixed = parse_utc_datetime_to_unix_nanos("2026-12-13T05:00:00Z").unwrap();
        assert_eq!(naive, suffixed);
        assert!(parse_utc_datetime_to_unix_nanos("2026-12-13T05:00:00.123456").is_ok());
    }

    #[rstest]
    fn test_align_bounds_inward() {
        let tick = Decimal::from_str("0.1").unwrap();
        let min = Decimal::from_str("0.15").unwrap();
        let max = Some(Decimal::from_str("10.09").unwrap());
        let (aligned_min, aligned_max) = align_bounds_inward(min, max, tick, "price").unwrap();
        assert_eq!(aligned_min, Decimal::from_str("0.2").unwrap());
        assert_eq!(aligned_max, Some(Decimal::from_str("10.0").unwrap()));
    }
}
