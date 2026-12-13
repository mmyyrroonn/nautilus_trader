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

//! [NautilusTrader](https://nautilustrader.io) adapter for the [Aster](https://asterdex.com)
//! USD-M Futures DEX.
//!
//! `nautilus-aster` is a self-contained Rust adapter built directly on `nautilus-network`
//! (`HttpClient` and `WebSocketClient`), implementing:
//!
//! - Public USD-M market data over REST (`/fapi/v1/*`) and WebSocket (`bookTicker`, `aggTrade`,
//!   `depth@100ms` with REST snapshot synchronization, `markPrice@1s`, `kline_*`).
//! - Authenticated Futures V3 execution over EIP-712 signed REST (`/fapi/v3/*`) and the
//!   listen-key User Data Stream (`ORDER_TRADE_UPDATE`, `ACCOUNT_UPDATE`, `listenKeyExpired`).
//!
//! # Feature Flags
//!
//! - `high-precision` (default): Enables 128-bit value types in `nautilus-model`.
//! - `python`: Enables PyO3 bindings and stub generation for `nautilus_trader.adapters.aster`.
//! - `extension-module`: Builds as a Python extension module.

#![warn(rustc::all)]
#![deny(unsafe_code)]
#![deny(nonstandard_style)]
#![deny(missing_debug_implementations)]
#![deny(clippy::missing_panics_doc)]
#![deny(rustdoc::broken_intra_doc_links)]
// pyo3's `from_py_object` generates `.clone()` on `Copy` fields that clippy flags from the
// macro expansion; an item-level `allow` cannot reach the expansion.
#![allow(clippy::clone_on_copy)]

pub mod book;
pub mod common;
pub mod config;
pub mod data;
pub mod execution;
pub mod factories;
pub mod http;
pub mod signing;
pub mod websocket;

#[cfg(feature = "python")]
pub mod python;
