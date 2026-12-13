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

//! Generation-tagged order book synchronizer (`GET /api/v1/depth` + `depth.<symbol>` `U`/`u`).

use std::collections::{BTreeMap, VecDeque};

use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas, OrderBookDepth},
    enums::{BookAction, OrderSide, RecordFlag},
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use thiserror::Error;

use crate::{
    common::parse::{micros_to_unix_nanos, price_from_decimal, quantity_from_decimal},
    http::models::BackpackDepthSnapshot,
};

/// Maximum buffered `depth.<symbol>` updates held while waiting for a REST snapshot.
pub const MAX_BUFFERED_DEPTH_UPDATES: usize = 16_384;

/// Decoded `depth.<symbol>` WebSocket update ready for book synchronization.
#[derive(Clone, Debug)]
pub struct BackpackDepthUpdate {
    pub instrument_id: InstrumentId,
    pub first_update_id: u64,
    pub last_update_id: u64,
    pub bids: Vec<(Price, Quantity)>,
    pub asks: Vec<(Price, Quantity)>,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

/// Synchronization failure requiring a fresh REST snapshot.
#[derive(Debug, Error)]
pub enum BookSyncError {
    #[error("sequence gap: expected next={expected}, received U={first}..=u={last}")]
    SequenceGap {
        expected: u64,
        first: u64,
        last: u64,
    },
    #[error("buffered depth updates exceeded cap ({MAX_BUFFERED_DEPTH_UPDATES})")]
    BufferOverflow,
    #[error("crossed or locked order book: best_bid={best_bid} >= best_ask={best_ask}")]
    CrossedBook { best_bid: Price, best_ask: Price },
    #[error("invalid book data: {0}")]
    Invalid(String),
}

/// Outcome of feeding one live WebSocket depth update into [`BackpackBookSync`].
#[derive(Debug)]
pub enum DepthApplyOutcome {
    /// Book is still waiting for its REST snapshot; update was buffered.
    Buffered,
    /// Stale update with `u <= last_update_id` was ignored.
    IgnoredStale,
    /// Update applied cleanly and produced deltas (or `None` if empty).
    Applied(Option<OrderBookDeltas>),
    /// Sequence gap or invalid state detected; synchronizer was reset to a new generation and
    /// caller must fetch a fresh REST snapshot for `new_generation`.
    NeedsResync {
        new_generation: u64,
        reason: BookSyncError,
    },
}

#[derive(Debug)]
enum BookState {
    Buffering {
        buffered: VecDeque<BackpackDepthUpdate>,
    },
    Synced {
        last_update_id: u64,
        /// Remains `true` after snapshot application if no buffered update bridged `last_update_id + 1`.
        awaiting_bridge: bool,
        bids: BTreeMap<Price, Quantity>,
        asks: BTreeMap<Price, Quantity>,
    },
}

/// Per-instrument order book synchronizer combining REST snapshots with contiguous `U`/`u` deltas.
#[derive(Debug)]
pub struct BackpackBookSync {
    instrument_id: InstrumentId,
    generation: u64,
    state: BookState,
}

impl BackpackBookSync {
    /// Creates a new synchronizer in `Buffering` state at generation `1`.
    #[must_use]
    pub fn new(instrument_id: InstrumentId) -> Self {
        Self {
            instrument_id,
            generation: 1,
            state: BookState::Buffering {
                buffered: VecDeque::new(),
            },
        }
    }

    /// Returns the current recovery/subscription generation tag.
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Returns `true` when the book is synchronized with the venue stream.
    #[must_use]
    pub const fn is_synced(&self) -> bool {
        matches!(self.state, BookState::Synced { .. })
    }

    /// Resets the synchronizer to `Buffering` under a fresh generation and returns that generation.
    pub fn reset(&mut self) -> u64 {
        self.generation = self.generation.saturating_add(1);
        self.state = BookState::Buffering {
            buffered: VecDeque::new(),
        };
        self.generation
    }

    /// Feeds a live WebSocket depth update into the synchronizer.
    pub fn apply_delta(&mut self, update: BackpackDepthUpdate) -> DepthApplyOutcome {
        match &mut self.state {
            BookState::Buffering { buffered } => {
                if buffered.len() >= MAX_BUFFERED_DEPTH_UPDATES {
                    let new_gen = self.reset();
                    return DepthApplyOutcome::NeedsResync {
                        new_generation: new_gen,
                        reason: BookSyncError::BufferOverflow,
                    };
                }
                buffered.push_back(update);
                DepthApplyOutcome::Buffered
            }
            BookState::Synced {
                last_update_id,
                awaiting_bridge,
                bids,
                asks,
            } => {
                if update.last_update_id <= *last_update_id {
                    return DepthApplyOutcome::IgnoredStale;
                }
                let Some(expected) = last_update_id.checked_add(1) else {
                    let new_gen = self.reset();
                    return DepthApplyOutcome::NeedsResync {
                        new_generation: new_gen,
                        reason: BookSyncError::Invalid("last_update_id overflow".to_string()),
                    };
                };

                let contiguous = if *awaiting_bridge {
                    update.first_update_id <= expected && expected <= update.last_update_id
                } else {
                    update.first_update_id == expected
                };

                if !contiguous {
                    let reason = BookSyncError::SequenceGap {
                        expected,
                        first: update.first_update_id,
                        last: update.last_update_id,
                    };
                    let new_gen = self.reset();
                    return DepthApplyOutcome::NeedsResync {
                        new_generation: new_gen,
                        reason,
                    };
                }

                apply_levels(bids, &update.bids);
                apply_levels(asks, &update.asks);
                if let Err(err) = check_uncrossed(bids, asks) {
                    let new_gen = self.reset();
                    return DepthApplyOutcome::NeedsResync {
                        new_generation: new_gen,
                        reason: err,
                    };
                }

                *last_update_id = update.last_update_id;
                *awaiting_bridge = false;

                match build_delta_batch(self.instrument_id, &update) {
                    Ok(batch) => DepthApplyOutcome::Applied(batch),
                    Err(err) => {
                        let new_gen = self.reset();
                        DepthApplyOutcome::NeedsResync {
                            new_generation: new_gen,
                            reason: err,
                        }
                    }
                }
            }
        }
    }

    /// Applies a REST `GET /api/v1/depth` snapshot tagged with `snapshot_generation`.
    ///
    /// Returns `Ok(None)` if `snapshot_generation != self.generation` (stale delayed response).
    /// Returns `Err` and resets to a new generation if buffered updates fail the bridge check or
    /// produce an invalid/crossed book.
    ///
    /// # Errors
    ///
    /// Returns [`BookSyncError`] on invalid prices/sizes, sequence gaps, or crossed books.
    pub fn apply_snapshot(
        &mut self,
        snapshot_generation: u64,
        snapshot: &BackpackDepthSnapshot,
        instrument: &InstrumentAny,
        ts_init: UnixNanos,
    ) -> Result<Option<OrderBookDeltas>, BookSyncError> {
        if snapshot_generation != self.generation {
            return Ok(None);
        }

        let price_precision = instrument.price_precision();
        let size_precision = instrument.size_precision();
        let mut ts_event = micros_to_unix_nanos(snapshot.timestamp)
            .map_err(|e| BookSyncError::Invalid(e.to_string()))?;
        let mut out_ts_init = ts_init;

        let mut bids = BTreeMap::new();
        for lvl in &snapshot.bids {
            if lvl.1 > Decimal::ZERO {
                let price = price_from_decimal(lvl.0, price_precision)
                    .map_err(|e| BookSyncError::Invalid(e.to_string()))?;
                let qty = quantity_from_decimal(lvl.1, size_precision)
                    .map_err(|e| BookSyncError::Invalid(e.to_string()))?;
                bids.insert(price, qty);
            }
        }

        let mut asks = BTreeMap::new();
        for lvl in &snapshot.asks {
            if lvl.1 > Decimal::ZERO {
                let price = price_from_decimal(lvl.0, price_precision)
                    .map_err(|e| BookSyncError::Invalid(e.to_string()))?;
                let qty = quantity_from_decimal(lvl.1, size_precision)
                    .map_err(|e| BookSyncError::Invalid(e.to_string()))?;
                asks.insert(price, qty);
            }
        }

        if let Err(err) = check_uncrossed(&bids, &asks) {
            self.reset();
            return Err(err);
        }

        let mut last = snapshot.last_update_id;
        let mut awaiting_bridge = true;

        let buffered = match &mut self.state {
            BookState::Buffering { buffered } => std::mem::take(buffered),
            BookState::Synced { .. } => return Ok(None),
        };

        for update in buffered {
            if update.last_update_id <= last {
                continue;
            }
            let expected = last
                .checked_add(1)
                .ok_or_else(|| BookSyncError::Invalid("last_update_id overflow".to_string()))?;

            let contiguous = if awaiting_bridge {
                update.first_update_id <= expected && expected <= update.last_update_id
            } else {
                update.first_update_id == expected
            };

            if !contiguous {
                self.reset();
                return Err(BookSyncError::SequenceGap {
                    expected,
                    first: update.first_update_id,
                    last: update.last_update_id,
                });
            }

            apply_levels(&mut bids, &update.bids);
            apply_levels(&mut asks, &update.asks);
            if let Err(err) = check_uncrossed(&bids, &asks) {
                self.reset();
                return Err(err);
            }

            last = update.last_update_id;
            ts_event = update.ts_event;
            out_ts_init = update.ts_init;
            awaiting_bridge = false;
        }

        let batch = build_snapshot_batch(
            self.instrument_id,
            &bids,
            &asks,
            last,
            ts_event,
            out_ts_init,
        )?;

        self.state = BookState::Synced {
            last_update_id: last,
            awaiting_bridge,
            bids,
            asks,
        };

        Ok(Some(batch))
    }

    /// Builds an [`OrderBookDepth`] snapshot from the current synchronized book, capped to `depth`
    /// levels per side (or all levels when `depth == 0`).
    #[must_use]
    pub fn to_book_depth(
        &self,
        depth: usize,
        ts_event: UnixNanos,
        ts_init: UnixNanos,
    ) -> Option<OrderBookDepth> {
        let BookState::Synced {
            last_update_id,
            bids,
            asks,
            ..
        } = &self.state
        else {
            return None;
        };

        let max_levels = if depth == 0 { usize::MAX } else { depth };
        let bid_orders: Vec<BookOrder> = bids
            .iter()
            .rev()
            .take(max_levels)
            .map(|(px, qty)| BookOrder::new(OrderSide::Buy, *px, *qty, 0))
            .collect();
        let ask_orders: Vec<BookOrder> = asks
            .iter()
            .take(max_levels)
            .map(|(px, qty)| BookOrder::new(OrderSide::Sell, *px, *qty, 0))
            .collect();
        let bid_counts = vec![1_u32; bid_orders.len()];
        let ask_counts = vec![1_u32; ask_orders.len()];

        Some(OrderBookDepth::new(
            self.instrument_id,
            bid_orders,
            ask_orders,
            bid_counts,
            ask_counts,
            (RecordFlag::F_SNAPSHOT as u8) | (RecordFlag::F_LAST as u8),
            *last_update_id,
            ts_event,
            ts_init,
        ))
    }
}

fn apply_levels(side: &mut BTreeMap<Price, Quantity>, levels: &[(Price, Quantity)]) {
    for (price, qty) in levels {
        if qty.is_zero() {
            side.remove(price);
        } else {
            side.insert(*price, *qty);
        }
    }
}

fn check_uncrossed(
    bids: &BTreeMap<Price, Quantity>,
    asks: &BTreeMap<Price, Quantity>,
) -> Result<(), BookSyncError> {
    if let (Some((best_bid, _)), Some((best_ask, _))) =
        (bids.last_key_value(), asks.first_key_value())
        && best_bid >= best_ask
    {
        return Err(BookSyncError::CrossedBook {
            best_bid: *best_bid,
            best_ask: *best_ask,
        });
    }
    Ok(())
}

fn build_snapshot_batch(
    instrument_id: InstrumentId,
    bids: &BTreeMap<Price, Quantity>,
    asks: &BTreeMap<Price, Quantity>,
    sequence: u64,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
) -> Result<OrderBookDeltas, BookSyncError> {
    let mut deltas = Vec::with_capacity(1 + bids.len() + asks.len());
    deltas.push(OrderBookDelta::clear(
        instrument_id,
        sequence,
        ts_event,
        ts_init,
    ));

    for (price, qty) in bids.iter().rev() {
        deltas.push(
            OrderBookDelta::new_checked(
                instrument_id,
                BookAction::Add,
                BookOrder::new(OrderSide::Buy, *price, *qty, 0),
                RecordFlag::F_SNAPSHOT as u8,
                sequence,
                ts_event,
                ts_init,
            )
            .map_err(|e| BookSyncError::Invalid(e.to_string()))?,
        );
    }

    for (price, qty) in asks {
        deltas.push(
            OrderBookDelta::new_checked(
                instrument_id,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, *price, *qty, 0),
                RecordFlag::F_SNAPSHOT as u8,
                sequence,
                ts_event,
                ts_init,
            )
            .map_err(|e| BookSyncError::Invalid(e.to_string()))?,
        );
    }

    if let Some(last) = deltas.last_mut() {
        last.flags |= (RecordFlag::F_SNAPSHOT as u8) | (RecordFlag::F_LAST as u8);
    }

    OrderBookDeltas::new_checked(instrument_id, deltas)
        .map_err(|e| BookSyncError::Invalid(e.to_string()))
}

fn build_delta_batch(
    instrument_id: InstrumentId,
    update: &BackpackDepthUpdate,
) -> Result<Option<OrderBookDeltas>, BookSyncError> {
    let mut deltas = Vec::with_capacity(update.bids.len() + update.asks.len());
    for (side, levels) in [
        (OrderSide::Buy, &update.bids),
        (OrderSide::Sell, &update.asks),
    ] {
        for (price, qty) in levels {
            let action = if qty.is_zero() {
                BookAction::Delete
            } else {
                BookAction::Update
            };
            deltas.push(
                OrderBookDelta::new_checked(
                    instrument_id,
                    action,
                    BookOrder::new(side, *price, *qty, 0),
                    0,
                    update.last_update_id,
                    update.ts_event,
                    update.ts_init,
                )
                .map_err(|e| BookSyncError::Invalid(e.to_string()))?,
            );
        }
    }

    if deltas.is_empty() {
        return Ok(None);
    }

    if let Some(last) = deltas.last_mut() {
        last.flags |= RecordFlag::F_LAST as u8;
    }

    OrderBookDeltas::new_checked(instrument_id, deltas)
        .map(Some)
        .map_err(|e| BookSyncError::Invalid(e.to_string()))
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::BookType,
        orderbook::OrderBook,
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;
    use crate::{
        common::consts::BACKPACK_VENUE,
        http::{models::BackpackMarket, parse::parse_perp_instrument},
    };

    fn test_instrument() -> InstrumentAny {
        let json = r#"{"baseSymbol":"BTC","filters":{"price":{"maxPrice":"1000000","minPrice":"0.1","tickSize":"0.1"},"quantity":{"maxQuantity":null,"minQuantity":"0.00001","stepSize":"0.00001"}},"fundingInterval":3600000,"marketType":"PERP","orderBookState":"Open","quoteSymbol":"USDC","symbol":"BTC_USDC_PERP","visible":true}"#;
        let m: BackpackMarket = serde_json::from_str(json).unwrap();
        parse_perp_instrument(&m, *BACKPACK_VENUE, UnixNanos::from(1)).unwrap()
    }

    fn make_update(
        id: InstrumentId,
        first: u64,
        last: u64,
        bids: Vec<(&str, &str)>,
        asks: Vec<(&str, &str)>,
    ) -> BackpackDepthUpdate {
        BackpackDepthUpdate {
            instrument_id: id,
            first_update_id: first,
            last_update_id: last,
            bids: bids
                .into_iter()
                .map(|(p, q)| (Price::from(p), Quantity::from(q)))
                .collect(),
            asks: asks
                .into_iter()
                .map(|(p, q)| (Price::from(p), Quantity::from(q)))
                .collect(),
            ts_event: UnixNanos::from(last * 1_000),
            ts_init: UnixNanos::from(last * 1_000),
        }
    }

    #[rstest]
    fn test_snapshot_bridge_deferred_until_first_post_snapshot_update() {
        let inst = test_instrument();
        let id = inst.id();
        let mut sync = BackpackBookSync::new(id);
        let generation = sync.generation();

        // Buffer only a stale update (u <= 100) before snapshot arrives.
        assert!(matches!(
            sync.apply_delta(make_update(id, 99, 100, vec![("100.0", "1.00000")], vec![])),
            DepthApplyOutcome::Buffered
        ));

        let snap: BackpackDepthSnapshot = serde_json::from_str(
            r#"{"bids":[["100.0","2.00000"]],"asks":[["101.0","3.00000"]],"lastUpdateId":"100","timestamp":100}"#,
        )
        .unwrap();
        let initial = sync
            .apply_snapshot(generation, &snap, &inst, UnixNanos::from(100_000))
            .unwrap()
            .unwrap();
        assert!(sync.is_synced());

        let mut book = OrderBook::new(id, BookType::L2_MBP);
        book.apply_deltas(&initial).unwrap();

        // First post-snapshot update bridges 101 via U=100..=u=102 (allowed while awaiting_bridge).
        let DepthApplyOutcome::Applied(Some(deltas)) = sync.apply_delta(make_update(
            id,
            100,
            102,
            vec![("100.5", "1.50000")],
            vec![],
        )) else {
            panic!("expected bridge delta to apply");
        };
        book.apply_deltas(&deltas).unwrap();
        assert_eq!(book.best_bid_price().unwrap(), Price::from("100.5"));

        // Subsequent update MUST be strictly U == 103; U == 104 triggers resync.
        let outcome = sync.apply_delta(make_update(
            id,
            104,
            105,
            vec![("100.6", "1.00000")],
            vec![],
        ));
        assert!(matches!(outcome, DepthApplyOutcome::NeedsResync { .. }));
        assert!(!sync.is_synced());
    }

    #[rstest]
    fn test_stale_snapshot_generation_ignored() {
        let inst = test_instrument();
        let id = inst.id();
        let mut sync = BackpackBookSync::new(id);
        let old_gen = sync.generation();
        let new_gen = sync.reset();
        assert_ne!(old_gen, new_gen);

        let snap: BackpackDepthSnapshot = serde_json::from_str(
            r#"{"bids":[["100.0","2.00000"]],"asks":[["101.0","3.00000"]],"lastUpdateId":"100","timestamp":100}"#,
        )
        .unwrap();
        assert!(
            sync.apply_snapshot(old_gen, &snap, &inst, UnixNanos::from(100_000))
                .unwrap()
                .is_none()
        );
        assert!(!sync.is_synced());
    }
}
