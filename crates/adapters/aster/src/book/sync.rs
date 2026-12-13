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

//! Aster USD-M L2 order book snapshot and incremental diff synchronization.
//!
//! Implements the Futures `lastUpdateId` / `U` / `u` / `pu` protocol:
//! - Incoming `@depth@100ms` updates are buffered while waiting for a REST `/fapi/v1/depth`
//!   snapshot.
//! - After applying a snapshot at `last_update_id`, events with `u < last_update_id` are
//!   discarded; the first applied event must bridge the snapshot (`U <= last_update_id <= u` or
//!   `pu == last_update_id`).
//! - Subsequent events must satisfy `pu == prev_u`; any gap resets the book to buffering and
//!   requests a fresh snapshot.

use std::collections::VecDeque;

use ahash::AHashMap;
use nautilus_model::{data::OrderBookDeltas, identifiers::InstrumentId};
use parking_lot::Mutex;

const MAX_BUFFERED_DIFFS: usize = 2_048;

/// A single WebSocket depth diff event ready for sequence alignment.
#[derive(Clone, Debug)]
pub struct AsterDepthDiff {
    /// First update ID in this event (`U`).
    pub first_update_id: u64,
    /// Final update ID in this event (`u`).
    pub final_update_id: u64,
    /// Previous final update ID (`pu`).
    pub prev_final_update_id: u64,
    /// Parsed deltas (`None` for empty sequence-only updates).
    pub deltas: Option<OrderBookDeltas>,
}

/// Outcome returned when processing a live diff or applying a snapshot.
#[derive(Debug)]
pub struct BookSyncOutcome {
    /// Ordered delta batches to emit downstream.
    pub emit: Vec<OrderBookDeltas>,
    /// Generation token when the caller should fetch a fresh REST snapshot.
    pub fetch_snapshot_gen: Option<u64>,
}

#[derive(Debug)]
enum BookState {
    Buffering {
        buffer: VecDeque<AsterDepthDiff>,
        snapshot_in_flight: bool,
    },
    /// Snapshot was accepted, awaiting the first bridging diff.
    AwaitingBridge { last_update_id: u64 },
    /// Book is live and contiguous at `last_update_id`.
    Synced { last_update_id: u64 },
}

#[derive(Debug)]
struct SymbolBook {
    generation: u64,
    state: BookState,
}

impl SymbolBook {
    fn new(generation: u64) -> Self {
        Self {
            generation,
            state: BookState::Buffering {
                buffer: VecDeque::new(),
                snapshot_in_flight: false,
            },
        }
    }
}

/// Thread-safe L2 order book synchronization tracker across subscribed Aster instruments.
#[derive(Debug, Default)]
pub struct AsterBookSync {
    books: Mutex<AHashMap<InstrumentId, SymbolBook>>,
    next_generation: Mutex<u64>,
}

impl AsterBookSync {
    /// Creates an empty tracker.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn alloc_generation(&self) -> u64 {
        let mut generation = self.next_generation.lock();
        *generation = generation.wrapping_add(1).max(1);
        *generation
    }

    /// Registers a book subscription and returns the initial snapshot generation if new.
    pub fn subscribe(&self, instrument_id: InstrumentId) -> u64 {
        let generation = self.alloc_generation();
        let mut books = self.books.lock();
        let mut book = SymbolBook::new(generation);
        if let BookState::Buffering {
            snapshot_in_flight, ..
        } = &mut book.state
        {
            *snapshot_in_flight = true;
        }
        books.insert(instrument_id, book);
        generation
    }

    /// Removes a book subscription.
    pub fn remove(&self, instrument_id: &InstrumentId) {
        self.books.lock().remove(instrument_id);
    }

    /// Clears all tracked books.
    pub fn clear(&self) {
        self.books.lock().clear();
    }

    /// Resets all tracked books to buffering after a WebSocket reconnect and returns
    /// `(instrument_id, generation)` pairs needing fresh snapshots.
    pub fn reset_all_on_reconnect(&self) -> Vec<(InstrumentId, u64)> {
        let mut books = self.books.lock();
        let mut to_fetch = Vec::with_capacity(books.len());
        for (&instrument_id, book) in books.iter_mut() {
            let generation = self.alloc_generation();
            book.generation = generation;
            book.state = BookState::Buffering {
                buffer: VecDeque::new(),
                snapshot_in_flight: true,
            };
            to_fetch.push((instrument_id, generation));
        }
        to_fetch
    }

    /// Marks an in-flight snapshot fetch as failed so the next diff can trigger a retry.
    pub fn fail_snapshot(&self, instrument_id: InstrumentId, generation: u64) {
        let mut books = self.books.lock();
        if let Some(book) = books.get_mut(&instrument_id)
            && book.generation == generation
            && let BookState::Buffering {
                snapshot_in_flight, ..
            } = &mut book.state
        {
            *snapshot_in_flight = false;
        }
    }

    /// Feeds an incoming WebSocket `@depth@100ms` diff update.
    pub fn handle_diff(
        &self,
        instrument_id: InstrumentId,
        diff: AsterDepthDiff,
    ) -> BookSyncOutcome {
        let mut books = self.books.lock();
        let Some(book) = books.get_mut(&instrument_id) else {
            return BookSyncOutcome {
                emit: Vec::new(),
                fetch_snapshot_gen: None,
            };
        };

        match &mut book.state {
            BookState::Buffering {
                buffer,
                snapshot_in_flight,
            } => {
                if buffer.len() >= MAX_BUFFERED_DIFFS {
                    buffer.pop_front();
                }
                buffer.push_back(diff);
                let fetch = if *snapshot_in_flight {
                    None
                } else {
                    *snapshot_in_flight = true;
                    Some(book.generation)
                };
                BookSyncOutcome {
                    emit: Vec::new(),
                    fetch_snapshot_gen: fetch,
                }
            }
            BookState::AwaitingBridge { last_update_id } => {
                let snap_id = *last_update_id;
                if diff.final_update_id < snap_id {
                    return BookSyncOutcome {
                        emit: Vec::new(),
                        fetch_snapshot_gen: None,
                    };
                }

                let bridges = (diff.first_update_id <= snap_id && diff.final_update_id >= snap_id)
                    || diff.prev_final_update_id == snap_id;

                if bridges {
                    book.state = BookState::Synced {
                        last_update_id: diff.final_update_id,
                    };
                    BookSyncOutcome {
                        emit: diff.deltas.into_iter().collect(),
                        fetch_snapshot_gen: None,
                    }
                } else {
                    log::warn!(
                        "Aster book bridge gap for {instrument_id}: snapshot={snap_id}, \
                         U={}, u={}, pu={}; re-fetching snapshot",
                        diff.first_update_id,
                        diff.final_update_id,
                        diff.prev_final_update_id,
                    );
                    let generation = self.alloc_generation();
                    let mut buffer = VecDeque::new();
                    buffer.push_back(diff);
                    book.generation = generation;
                    book.state = BookState::Buffering {
                        buffer,
                        snapshot_in_flight: true,
                    };
                    BookSyncOutcome {
                        emit: Vec::new(),
                        fetch_snapshot_gen: Some(generation),
                    }
                }
            }
            BookState::Synced { last_update_id } => {
                let prev_u = *last_update_id;
                if diff.final_update_id <= prev_u {
                    return BookSyncOutcome {
                        emit: Vec::new(),
                        fetch_snapshot_gen: None,
                    };
                }

                if diff.prev_final_update_id == prev_u {
                    *last_update_id = diff.final_update_id;
                    BookSyncOutcome {
                        emit: diff.deltas.into_iter().collect(),
                        fetch_snapshot_gen: None,
                    }
                } else {
                    log::warn!(
                        "Aster book sequence gap for {instrument_id}: expected pu={prev_u}, \
                         got pu={} (U={}, u={}); triggering recovery snapshot",
                        diff.prev_final_update_id,
                        diff.first_update_id,
                        diff.final_update_id,
                    );
                    let generation = self.alloc_generation();
                    let mut buffer = VecDeque::new();
                    buffer.push_back(diff);
                    book.generation = generation;
                    book.state = BookState::Buffering {
                        buffer,
                        snapshot_in_flight: true,
                    };
                    BookSyncOutcome {
                        emit: Vec::new(),
                        fetch_snapshot_gen: Some(generation),
                    }
                }
            }
        }
    }

    /// Applies a REST `/fapi/v1/depth` snapshot for `generation` and drains contiguous buffered diffs.
    pub fn apply_snapshot(
        &self,
        instrument_id: InstrumentId,
        generation: u64,
        last_update_id: u64,
        snapshot_deltas: OrderBookDeltas,
    ) -> BookSyncOutcome {
        let mut books = self.books.lock();
        let Some(book) = books.get_mut(&instrument_id) else {
            return BookSyncOutcome {
                emit: Vec::new(),
                fetch_snapshot_gen: None,
            };
        };

        if book.generation != generation {
            return BookSyncOutcome {
                emit: Vec::new(),
                fetch_snapshot_gen: None,
            };
        }

        let mut buffer = match &mut book.state {
            BookState::Buffering { buffer, .. } => std::mem::take(buffer),
            BookState::AwaitingBridge { .. } | BookState::Synced { .. } => {
                return BookSyncOutcome {
                    emit: Vec::new(),
                    fetch_snapshot_gen: None,
                };
            }
        };

        // Discard buffered events strictly older than the snapshot.
        while buffer
            .front()
            .is_some_and(|d| d.final_update_id < last_update_id)
        {
            buffer.pop_front();
        }

        // If the oldest remaining buffered event is already strictly ahead of the snapshot without
        // bridging it, the REST snapshot is stale: keep the buffer and request a newer snapshot.
        if let Some(first) = buffer.front() {
            let bridges = (first.first_update_id <= last_update_id
                && first.final_update_id >= last_update_id)
                || first.prev_final_update_id == last_update_id;
            if !bridges {
                log::warn!(
                    "Aster depth snapshot for {instrument_id} is stale (lastUpdateId={last_update_id}, \
                     first buffered U={}, u={}, pu={}); retrying snapshot",
                    first.first_update_id,
                    first.final_update_id,
                    first.prev_final_update_id,
                );
                let new_gen = self.alloc_generation();
                book.generation = new_gen;
                book.state = BookState::Buffering {
                    buffer,
                    snapshot_in_flight: true,
                };
                return BookSyncOutcome {
                    emit: Vec::new(),
                    fetch_snapshot_gen: Some(new_gen),
                };
            }
        }

        let mut emit = vec![snapshot_deltas];
        if buffer.is_empty() {
            book.state = BookState::AwaitingBridge { last_update_id };
            return BookSyncOutcome {
                emit,
                fetch_snapshot_gen: None,
            };
        }

        let mut current_u = last_update_id;
        let mut bridged = false;

        while let Some(diff) = buffer.pop_front() {
            if !bridged {
                let bridges = (diff.first_update_id <= last_update_id
                    && diff.final_update_id >= last_update_id)
                    || diff.prev_final_update_id == last_update_id;
                if !bridges {
                    let new_gen = self.alloc_generation();
                    let mut remaining = VecDeque::new();
                    remaining.push_back(diff);
                    remaining.extend(buffer);
                    book.generation = new_gen;
                    book.state = BookState::Buffering {
                        buffer: remaining,
                        snapshot_in_flight: true,
                    };
                    return BookSyncOutcome {
                        emit: Vec::new(),
                        fetch_snapshot_gen: Some(new_gen),
                    };
                }
                bridged = true;
                current_u = diff.final_update_id;
                if let Some(d) = diff.deltas {
                    emit.push(d);
                }
            } else if diff.final_update_id <= current_u {
            } else if diff.prev_final_update_id == current_u {
                current_u = diff.final_update_id;
                if let Some(d) = diff.deltas {
                    emit.push(d);
                }
            } else {
                log::warn!(
                    "Aster buffered depth gap for {instrument_id}: expected pu={current_u}, \
                     got pu={}; requesting fresh snapshot",
                    diff.prev_final_update_id
                );
                let new_gen = self.alloc_generation();
                let mut remaining = VecDeque::new();
                remaining.push_back(diff);
                remaining.extend(buffer);
                book.generation = new_gen;
                book.state = BookState::Buffering {
                    buffer: remaining,
                    snapshot_in_flight: true,
                };
                return BookSyncOutcome {
                    emit,
                    fetch_snapshot_gen: Some(new_gen),
                };
            }
        }

        book.state = BookState::Synced {
            last_update_id: current_u,
        };
        BookSyncOutcome {
            emit,
            fetch_snapshot_gen: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::UnixNanos;
    use nautilus_model::{
        data::{BookOrder, OrderBookDelta},
        enums::{BookAction, OrderSide, RecordFlag},
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;

    fn sample_deltas(instrument_id: InstrumentId, seq: u64, snapshot: bool) -> OrderBookDeltas {
        let mut deltas = Vec::new();
        if snapshot {
            deltas.push(OrderBookDelta::clear(
                instrument_id,
                seq,
                UnixNanos::from(1),
                UnixNanos::from(1),
            ));
        }
        let flags = if snapshot {
            (RecordFlag::F_SNAPSHOT as u8) | (RecordFlag::F_LAST as u8)
        } else {
            RecordFlag::F_LAST as u8
        };
        deltas.push(OrderBookDelta::new(
            instrument_id,
            if snapshot {
                BookAction::Add
            } else {
                BookAction::Update
            },
            BookOrder::new(
                OrderSide::Buy,
                Price::from("100.00"),
                Quantity::from("1.0"),
                0,
            ),
            flags,
            seq,
            UnixNanos::from(1),
            UnixNanos::from(1),
        ));
        OrderBookDeltas::new(instrument_id, deltas)
    }

    #[rstest]
    fn test_snapshot_drains_buffered_diffs_and_detects_gap() {
        let sync = AsterBookSync::new();
        let id = InstrumentId::from("BTCUSDT-PERP.ASTER");
        let generation = sync.subscribe(id);

        // Stale diff (u < 100), bridging diff (U=98..u=102), and contiguous next diff (pu=102..u=105).
        assert!(
            sync.handle_diff(
                id,
                AsterDepthDiff {
                    first_update_id: 90,
                    final_update_id: 95,
                    prev_final_update_id: 89,
                    deltas: Some(sample_deltas(id, 95, false)),
                }
            )
            .emit
            .is_empty()
        );
        sync.handle_diff(
            id,
            AsterDepthDiff {
                first_update_id: 98,
                final_update_id: 102,
                prev_final_update_id: 95,
                deltas: Some(sample_deltas(id, 102, false)),
            },
        );
        sync.handle_diff(
            id,
            AsterDepthDiff {
                first_update_id: 103,
                final_update_id: 105,
                prev_final_update_id: 102,
                deltas: Some(sample_deltas(id, 105, false)),
            },
        );

        let applied = sync.apply_snapshot(id, generation, 100, sample_deltas(id, 100, true));
        assert_eq!(applied.emit.len(), 3); // snapshot + 102 + 105
        assert!(applied.fetch_snapshot_gen.is_none());

        // Contiguous live update.
        let live = sync.handle_diff(
            id,
            AsterDepthDiff {
                first_update_id: 106,
                final_update_id: 108,
                prev_final_update_id: 105,
                deltas: Some(sample_deltas(id, 108, false)),
            },
        );
        assert_eq!(live.emit.len(), 1);
        assert!(live.fetch_snapshot_gen.is_none());

        // Sequence gap (pu=107 != 108) triggers snapshot recovery.
        let gap = sync.handle_diff(
            id,
            AsterDepthDiff {
                first_update_id: 110,
                final_update_id: 112,
                prev_final_update_id: 107,
                deltas: Some(sample_deltas(id, 112, false)),
            },
        );
        assert!(gap.emit.is_empty());
        assert!(gap.fetch_snapshot_gen.is_some());
    }

    #[rstest]
    fn test_stale_snapshot_triggers_retry() {
        let sync = AsterBookSync::new();
        let id = InstrumentId::from("ETHUSDT-PERP.ASTER");
        let generation = sync.subscribe(id);

        sync.handle_diff(
            id,
            AsterDepthDiff {
                first_update_id: 200,
                final_update_id: 205,
                prev_final_update_id: 199,
                deltas: Some(sample_deltas(id, 205, false)),
            },
        );

        let stale = sync.apply_snapshot(id, generation, 150, sample_deltas(id, 150, true));
        assert!(stale.emit.is_empty());
        assert!(stale.fetch_snapshot_gen.is_some());
        assert_ne!(stale.fetch_snapshot_gen, Some(generation));
    }
}
