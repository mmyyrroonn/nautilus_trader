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

//! Aster symbol conversion utilities.

use nautilus_model::identifiers::{InstrumentId, Venue};
use ustr::Ustr;

/// Converts an Aster raw symbol to a Nautilus [`InstrumentId`] on `venue`.
///
/// Perpetual contracts append `-PERP` (`BTCUSDT` -> `BTCUSDT-PERP.ASTER`); dated delivery
/// contracts (`BTCUSDT_260925`) preserve their raw symbol.
#[must_use]
pub fn format_instrument_id(symbol: &Ustr, venue: Venue) -> InstrumentId {
    let nautilus_symbol = if is_delivery_symbol(symbol.as_str()) {
        symbol.to_string()
    } else {
        format!("{symbol}-PERP")
    };
    InstrumentId::new(nautilus_symbol.into(), venue)
}

/// Converts a Nautilus [`InstrumentId`] back to an uppercase Aster wire symbol.
#[must_use]
pub fn format_aster_symbol(instrument_id: &InstrumentId) -> String {
    let symbol = instrument_id.symbol.as_str();
    symbol.strip_suffix("-PERP").unwrap_or(symbol).to_string()
}

/// Converts a Nautilus [`InstrumentId`] to a lowercase Aster WebSocket stream symbol.
#[must_use]
pub fn format_aster_stream_symbol(instrument_id: &InstrumentId) -> String {
    format_aster_symbol(instrument_id).to_lowercase()
}

fn is_delivery_symbol(symbol: &str) -> bool {
    symbol
        .rsplit_once('_')
        .is_some_and(|(_, expiry)| expiry.len() == 6 && expiry.bytes().all(|b| b.is_ascii_digit()))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::common::consts::ASTER_VENUE;

    #[rstest]
    #[case("BTCUSDT", "BTCUSDT-PERP.ASTER")]
    #[case("ETHUSDT", "ETHUSDT-PERP.ASTER")]
    #[case("NVDAUSDT", "NVDAUSDT-PERP.ASTER")]
    #[case("GPROUSD1", "GPROUSD1-PERP.ASTER")]
    #[case("BTCUSDT_260925", "BTCUSDT_260925.ASTER")]
    fn test_format_instrument_id(#[case] raw: &str, #[case] expected: &str) {
        let id = format_instrument_id(&Ustr::from(raw), *ASTER_VENUE);
        assert_eq!(id.to_string(), expected);
    }

    #[rstest]
    #[case("BTCUSDT-PERP.ASTER", "BTCUSDT", "btcusdt")]
    #[case("NVDAUSDT-PERP.ASTER", "NVDAUSDT", "nvdausdt")]
    #[case("BTCUSDT_260925.ASTER", "BTCUSDT_260925", "btcusdt_260925")]
    fn test_format_aster_symbol_and_stream(
        #[case] id_str: &str,
        #[case] expected_symbol: &str,
        #[case] expected_stream: &str,
    ) {
        let id = InstrumentId::from(id_str);
        assert_eq!(format_aster_symbol(&id), expected_symbol);
        assert_eq!(format_aster_stream_symbol(&id), expected_stream);
    }
}
