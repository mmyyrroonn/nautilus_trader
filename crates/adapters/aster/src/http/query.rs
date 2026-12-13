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

//! Insertion-ordered request parameters for Aster REST APIs.
//!
//! Aster verifies EIP-712 signatures over the exact ordered parameter string sent on the wire.

/// Insertion-ordered key/value parameter list.
#[derive(Debug, Clone, Default)]
pub struct AsterParams {
    entries: Vec<(String, String)>,
}

impl AsterParams {
    /// Creates an empty parameter list.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Appends a key/value pair while preserving insertion order.
    #[must_use]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "builder ergonomics for string literals and temporaries"
    )]
    pub fn with(mut self, key: &str, value: impl ToString) -> Self {
        self.entries.push((key.to_string(), value.to_string()));
        self
    }

    /// Appends a key/value pair when `value` is `Some`.
    #[must_use]
    pub fn with_opt(self, key: &str, value: Option<impl ToString>) -> Self {
        match value {
            Some(value) => self.with(key, value),
            None => self,
        }
    }

    /// Returns whether no parameters have been added.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the number of parameters.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns the ordered key/value slice.
    #[must_use]
    pub fn entries(&self) -> &[(String, String)] {
        &self.entries
    }

    /// Consumes the builder and returns the ordered pairs.
    #[must_use]
    pub fn into_entries(self) -> Vec<(String, String)> {
        self.entries
    }

    /// Returns the first value recorded for `key`, if any.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }
}

impl FromIterator<(String, String)> for AsterParams {
    fn from_iter<T: IntoIterator<Item = (String, String)>>(iter: T) -> Self {
        Self {
            entries: iter.into_iter().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_builder_preserves_insertion_order_and_skips_none() {
        let params = AsterParams::new()
            .with("symbol", "BTCUSDT")
            .with("side", "BUY")
            .with_opt("orderId", None::<i64>)
            .with_opt("origClientOrderId", Some("O-1"));

        let keys: Vec<&str> = params.entries().iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys, ["symbol", "side", "origClientOrderId"]);
        assert_eq!(params.get("origClientOrderId"), Some("O-1"));
        assert_eq!(params.get("orderId"), None);
    }
}
