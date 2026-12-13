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

//! Typed query and body parameter builders for Backpack Exchange REST endpoints.

use rust_decimal::Decimal;

use crate::{
    common::{
        consts::BACKPACK_VALID_DEPTH_LIMITS,
        enums::{BackpackOrderType, BackpackSide, BackpackSortDirection, BackpackTimeInForce},
    },
    signing::{BackpackParameters, BackpackScalar},
};

/// Parameters for `POST /api/v1/order` (`orderExecute`).
#[derive(Clone, Debug)]
pub struct BackpackExecuteOrderParams {
    pub symbol: String,
    pub side: BackpackSide,
    pub order_type: BackpackOrderType,
    pub time_in_force: Option<BackpackTimeInForce>,
    pub quantity: Decimal,
    pub price: Option<Decimal>,
    pub client_id: Option<u32>,
    pub post_only: Option<bool>,
    pub reduce_only: bool,
}

impl BackpackExecuteOrderParams {
    /// Builds canonical signing & JSON body parameters for `orderExecute`.
    ///
    /// # Errors
    ///
    /// Returns an error if any field violates Backpack signing token or order constraints.
    pub fn to_parameters(&self) -> anyhow::Result<BackpackParameters> {
        let mut params = BackpackParameters::default();
        params.insert("symbol", Some(BackpackScalar::Token(self.symbol.clone())))?;
        params.insert(
            "side",
            Some(BackpackScalar::Token(self.side.as_ref().to_string())),
        )?;
        params.insert(
            "orderType",
            Some(BackpackScalar::Token(self.order_type.as_ref().to_string())),
        )?;
        params.insert(
            "timeInForce",
            self.time_in_force
                .map(|tif| BackpackScalar::Token(tif.as_ref().to_string())),
        )?;
        params.insert("quantity", Some(BackpackScalar::Decimal(self.quantity)))?;
        params.insert("price", self.price.map(BackpackScalar::Decimal))?;
        params.insert(
            "clientId",
            self.client_id
                .map(|id| BackpackScalar::Unsigned(u64::from(id))),
        )?;
        params.insert("postOnly", self.post_only.map(BackpackScalar::Boolean))?;
        params.insert(
            "reduceOnly",
            Some(BackpackScalar::Boolean(self.reduce_only)),
        )?;
        Ok(params)
    }
}

/// Parameters for `DELETE /api/v1/order` (`orderCancel`) or `GET /api/v1/order` (`orderQuery`).
///
/// Backpack requires **exclusively** one of `order_id` or `client_id`.
#[derive(Clone, Debug)]
pub struct BackpackOrderTargetParams {
    pub symbol: String,
    pub order_id: Option<String>,
    pub client_id: Option<u32>,
}

impl BackpackOrderTargetParams {
    /// Creates a target identified by venue `orderId`.
    #[must_use]
    pub fn by_order_id(symbol: impl Into<String>, order_id: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            order_id: Some(order_id.into()),
            client_id: None,
        }
    }

    /// Creates a target identified by numeric `clientId`.
    #[must_use]
    pub fn by_client_id(symbol: impl Into<String>, client_id: u32) -> Self {
        Self {
            symbol: symbol.into(),
            order_id: None,
            client_id: Some(client_id),
        }
    }

    /// Builds canonical parameters, enforcing mutual exclusion of `orderId` and `clientId`.
    ///
    /// # Errors
    ///
    /// Returns an error unless exactly one of `order_id` or `client_id` is set.
    pub fn to_parameters(&self) -> anyhow::Result<BackpackParameters> {
        anyhow::ensure!(
            self.order_id.is_some() ^ self.client_id.is_some(),
            "Backpack order lookup/cancel requires exclusively one of orderId or clientId"
        );
        let mut params = BackpackParameters::default();
        params.insert("symbol", Some(BackpackScalar::Token(self.symbol.clone())))?;
        params.insert("orderId", self.order_id.clone().map(BackpackScalar::Token))?;
        params.insert(
            "clientId",
            self.client_id
                .map(|id| BackpackScalar::Unsigned(u64::from(id))),
        )?;
        Ok(params)
    }
}

/// Parameters for `GET /api/v1/depth`.
#[derive(Clone, Debug)]
pub struct BackpackDepthQuery {
    pub symbol: String,
    pub limit: Option<u32>,
}

impl BackpackDepthQuery {
    /// Builds validated query parameters for `GET /api/v1/depth`.
    ///
    /// # Errors
    ///
    /// Returns an error if `limit` is not in Backpack's supported depth limits.
    pub fn to_parameters(&self) -> anyhow::Result<BackpackParameters> {
        if let Some(limit) = self.limit {
            anyhow::ensure!(
                BACKPACK_VALID_DEPTH_LIMITS.contains(&limit),
                "unsupported Backpack depth limit {limit}; expected one of {BACKPACK_VALID_DEPTH_LIMITS:?}"
            );
        }
        let mut params = BackpackParameters::default();
        params.insert("symbol", Some(BackpackScalar::Token(self.symbol.clone())))?;
        params.insert(
            "limit",
            self.limit.map(|l| BackpackScalar::Unsigned(u64::from(l))),
        )?;
        Ok(params)
    }
}

/// Parameters for `GET /wapi/v1/history/orders` (`orderHistoryQueryAll`).
#[derive(Clone, Debug, Default)]
pub struct BackpackOrderHistoryQuery {
    pub symbol: Option<String>,
    pub order_id: Option<String>,
    pub limit: Option<u32>,
    pub offset: Option<u64>,
    pub sort_direction: Option<BackpackSortDirection>,
}

impl BackpackOrderHistoryQuery {
    /// Builds canonical parameters for `orderHistoryQueryAll`.
    ///
    /// # Errors
    ///
    /// Returns an error if `limit` is zero or exceeds 1,000.
    pub fn to_parameters(&self) -> anyhow::Result<BackpackParameters> {
        if let Some(limit) = self.limit {
            anyhow::ensure!(
                (1..=1_000).contains(&limit),
                "Backpack order history limit must be in 1..=1000, was {limit}"
            );
        }
        let mut params = BackpackParameters::default();
        params.insert("symbol", self.symbol.clone().map(BackpackScalar::Token))?;
        params.insert("orderId", self.order_id.clone().map(BackpackScalar::Token))?;
        params.insert(
            "limit",
            self.limit.map(|v| BackpackScalar::Unsigned(u64::from(v))),
        )?;
        params.insert("offset", self.offset.map(BackpackScalar::Unsigned))?;
        params.insert(
            "sortDirection",
            self.sort_direction
                .map(|d| BackpackScalar::Token(d.as_ref().to_string())),
        )?;
        Ok(params)
    }
}

/// Parameters for `GET /wapi/v1/history/fills` (`fillHistoryQueryAll`).
#[derive(Clone, Debug, Default)]
pub struct BackpackFillHistoryQuery {
    pub symbol: Option<String>,
    pub order_id: Option<String>,
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub limit: Option<u32>,
    pub offset: Option<u64>,
    pub sort_direction: Option<BackpackSortDirection>,
}

impl BackpackFillHistoryQuery {
    /// Builds canonical parameters for `fillHistoryQueryAll`.
    ///
    /// # Errors
    ///
    /// Returns an error if `limit` is invalid or `from >= to`.
    pub fn to_parameters(&self) -> anyhow::Result<BackpackParameters> {
        if let Some(limit) = self.limit {
            anyhow::ensure!(
                (1..=1_000).contains(&limit),
                "Backpack fill history limit must be in 1..=1000, was {limit}"
            );
        }
        if let (Some(from), Some(to)) = (self.from, self.to) {
            anyhow::ensure!(from < to, "Backpack fill history requires from < to");
        }
        let mut params = BackpackParameters::default();
        params.insert("symbol", self.symbol.clone().map(BackpackScalar::Token))?;
        params.insert("orderId", self.order_id.clone().map(BackpackScalar::Token))?;
        params.insert("from", self.from.map(BackpackScalar::Signed))?;
        params.insert("to", self.to.map(BackpackScalar::Signed))?;
        params.insert(
            "limit",
            self.limit.map(|v| BackpackScalar::Unsigned(u64::from(v))),
        )?;
        params.insert("offset", self.offset.map(BackpackScalar::Unsigned))?;
        params.insert(
            "sortDirection",
            self.sort_direction
                .map(|d| BackpackScalar::Token(d.as_ref().to_string())),
        )?;
        Ok(params)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_order_target_exclusive_id_enforcement() {
        let both = BackpackOrderTargetParams {
            symbol: "BTC_USDC_PERP".to_string(),
            order_id: Some("123".to_string()),
            client_id: Some(7),
        };
        assert!(both.to_parameters().is_err());

        let neither = BackpackOrderTargetParams {
            symbol: "BTC_USDC_PERP".to_string(),
            order_id: None,
            client_id: None,
        };
        assert!(neither.to_parameters().is_err());

        let ok = BackpackOrderTargetParams::by_order_id("NVDA.US_USDC_PERP", "42");
        assert_eq!(
            ok.to_parameters().unwrap().query_string(),
            "orderId=42&symbol=NVDA.US_USDC_PERP"
        );
    }
}
