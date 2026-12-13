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

//! Backpack USDC perpetual symbol validation and Nautilus `InstrumentId` mapping.

use nautilus_model::identifiers::{InstrumentId, Symbol, Venue};

use crate::common::consts::BACKPACK_VENUE;

/// Validates a native Backpack USDC perpetual symbol.
///
/// Accepts standard crypto perps (`<BASE>_USDC_PERP`) and single-dot RWA perps
/// (`<STEM>.<SUFFIX>_USDC_PERP`, e.g. `NVDA.US_USDC_PERP`, `MU.US_USDC_PERP`).
#[must_use]
pub fn is_valid_usdc_perp_symbol(symbol: &str) -> bool {
    let Some(base) = symbol.strip_suffix("_USDC_PERP") else {
        return false;
    };
    let is_segment = |seg: &str| {
        !seg.is_empty()
            && seg
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    };
    match base.split_once('.') {
        Some((stem, suffix)) => is_segment(stem) && is_segment(suffix),
        None => is_segment(base),
    }
}

/// Converts a native Backpack symbol to a Nautilus [`InstrumentId`] on [`BACKPACK_VENUE`].
///
/// # Errors
///
/// Returns an error if `symbol` is not a valid USDC perpetual symbol or fails `Symbol` creation.
pub fn symbol_to_instrument_id(symbol: &str) -> anyhow::Result<InstrumentId> {
    symbol_to_instrument_id_with_venue(symbol, *BACKPACK_VENUE)
}

/// Converts a native Backpack symbol to a Nautilus [`InstrumentId`] for the given venue.
///
/// # Errors
///
/// Returns an error if `symbol` is not a valid USDC perpetual symbol or fails `Symbol` creation.
pub fn symbol_to_instrument_id_with_venue(
    symbol: &str,
    venue: Venue,
) -> anyhow::Result<InstrumentId> {
    anyhow::ensure!(
        is_valid_usdc_perp_symbol(symbol),
        "unsupported Backpack USDC perpetual symbol: {symbol}"
    );
    let sym = Symbol::new_checked(symbol)?;
    Ok(InstrumentId::new(sym, venue))
}

/// Extracts and validates the native Backpack symbol from a Nautilus [`InstrumentId`].
///
/// # Errors
///
/// Returns an error if the instrument symbol is not a valid Backpack USDC perpetual symbol.
pub fn instrument_id_to_symbol(instrument_id: InstrumentId) -> anyhow::Result<String> {
    let symbol = instrument_id.symbol.as_str();
    anyhow::ensure!(
        is_valid_usdc_perp_symbol(symbol),
        "unsupported Backpack USDC perpetual instrument: {instrument_id}"
    );
    Ok(symbol.to_string())
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("BTC_USDC_PERP")]
    #[case("SOL_USDC_PERP")]
    #[case("1000PEPE_USDC_PERP")]
    #[case("NVDA.US_USDC_PERP")]
    #[case("MU.US_USDC_PERP")]
    #[case("SPY.US_USDC_PERP")]
    fn test_valid_usdc_perp_symbols(#[case] symbol: &str) {
        assert!(is_valid_usdc_perp_symbol(symbol));
        let id = symbol_to_instrument_id(symbol).unwrap();
        assert_eq!(id.symbol.as_str(), symbol);
        assert_eq!(id.venue, *BACKPACK_VENUE);
        let roundtrip = InstrumentId::from_str(&format!("{symbol}.BACKPACK")).unwrap();
        assert_eq!(roundtrip, id);
        assert_eq!(instrument_id_to_symbol(roundtrip).unwrap(), symbol);
    }

    #[rstest]
    #[case("")]
    #[case("BTC_USDC")]
    #[case("BTC_USDT_PERP")]
    #[case("BTC_USDC_IPERP")]
    #[case("BTC_USDC_PERP.BACKPACK")]
    #[case("_USDC_PERP")]
    #[case(".US_USDC_PERP")]
    #[case("NVDA._USDC_PERP")]
    #[case("NVDA..US_USDC_PERP")]
    #[case("A.B.C_USDC_PERP")]
    #[case("NVDA.us_USDC_PERP")]
    #[case("btc_USDC_PERP")]
    #[case("NVDA-US_USDC_PERP")]
    fn test_invalid_usdc_perp_symbols_rejected(#[case] symbol: &str) {
        assert!(!is_valid_usdc_perp_symbol(symbol));
        assert!(symbol_to_instrument_id(symbol).is_err());
    }
}
