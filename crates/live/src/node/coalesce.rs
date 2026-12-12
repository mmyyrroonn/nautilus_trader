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

use std::collections::{BTreeMap, VecDeque, hash_map::Entry};

use ahash::AHashMap;
use nautilus_common::{live::dispatch::DispatchMessage, messages::DataEvent};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{Data, OrderBookDelta, OrderBookDeltas},
    enums::{BookAction, OrderSide, RecordFlag},
    identifiers::InstrumentId,
    instruments::Instrument,
    types::Price,
};
use tokio::sync::mpsc::UnboundedReceiver;

const MAX_DRAIN_BATCH: usize = 4096;

#[derive(Debug)]
enum QueueSlot {
    Event(Box<DispatchMessage<DataEvent>>),
    Book(InstrumentId, u64),
}

#[derive(Debug)]
struct BookSlot {
    is_snapshot: bool,
    sequence: u64,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
    bids: BTreeMap<Price, OrderBookDelta>,
    asks: BTreeMap<Price, OrderBookDelta>,
}

#[derive(Debug)]
struct ActiveBookSlot {
    generation: u64,
    slot: BookSlot,
}

fn is_coalesceable_level(delta: &OrderBookDelta) -> bool {
    matches!(delta.order.side, Some(OrderSide::Buy | OrderSide::Sell))
        && !RecordFlag::F_TOB.matches(delta.flags)
        && (delta.order.order_id == 0 || RecordFlag::F_MBP.matches(delta.flags))
}

fn barrier_instrument_id(event: &DataEvent) -> Option<InstrumentId> {
    match event {
        DataEvent::Data(Data::Instrument(instrument)) => Some(instrument.id()),
        DataEvent::Data(Data::InstrumentStatus(status)) => Some(status.instrument_id),
        DataEvent::Data(Data::InstrumentClose(close)) => Some(close.instrument_id),
        DataEvent::Data(Data::BookDelta(delta)) => Some(delta.instrument_id),
        DataEvent::Data(Data::BookDepth(depth)) => Some(depth.instrument_id),
        DataEvent::Data(Data::BookDeltas(deltas)) => Some(deltas.instrument_id),
        _ => None,
    }
}

fn apply_snapshot_deltas(
    bids: &mut BTreeMap<Price, OrderBookDelta>,
    asks: &mut BTreeMap<Price, OrderBookDelta>,
    deltas: &[OrderBookDelta],
    instrument_id: InstrumentId,
) {
    for &delta in deltas {
        let Some(side) = delta.order.side else {
            continue;
        };
        let side_map = match side {
            OrderSide::Buy => &mut *bids,
            OrderSide::Sell => &mut *asks,
        };
        if delta.action == BookAction::Delete || delta.order.size.is_zero() {
            side_map.remove(&delta.order.price);
        } else {
            let flags = (delta.flags & RecordFlag::F_MBP as u8) | RecordFlag::F_SNAPSHOT as u8;
            side_map.insert(
                delta.order.price,
                OrderBookDelta::new(
                    instrument_id,
                    BookAction::Add,
                    delta.order,
                    flags,
                    delta.sequence,
                    delta.ts_event,
                    delta.ts_init,
                ),
            );
        }
    }
}

fn apply_incremental_deltas(
    bids: &mut BTreeMap<Price, OrderBookDelta>,
    asks: &mut BTreeMap<Price, OrderBookDelta>,
    deltas: Vec<OrderBookDelta>,
) {
    for mut delta in deltas {
        delta.flags &= !(RecordFlag::F_LAST as u8);
        match delta.order.side {
            Some(OrderSide::Buy) => {
                bids.insert(delta.order.price, delta);
            }
            Some(OrderSide::Sell) => {
                asks.insert(delta.order.price, delta);
            }
            None => {}
        }
    }
}

fn build_coalesced_deltas(
    instrument_id: InstrumentId,
    mut deltas: Vec<OrderBookDelta>,
    sequence: u64,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
) -> DataEvent {
    // Coalescing groups by price rather than ingestion order, so stamp the batch
    // high-water metadata across all deltas to preserve monotonic OrderBook updates.
    for delta in &mut deltas {
        delta.sequence = sequence;
        delta.ts_event = ts_event;
        delta.ts_init = ts_init;
    }
    if let Some(last) = deltas.last_mut() {
        last.flags |= RecordFlag::F_LAST as u8;
    }
    DataEvent::Data(Data::BookDeltas(Box::new(OrderBookDeltas::new(
        instrument_id,
        deltas,
    ))))
}

impl BookSlot {
    fn from_snapshot(
        deltas: &[OrderBookDelta],
        sequence: u64,
        ts_event: UnixNanos,
        ts_init: UnixNanos,
        instrument_id: InstrumentId,
    ) -> Self {
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        apply_snapshot_deltas(&mut bids, &mut asks, deltas, instrument_id);
        Self {
            is_snapshot: true,
            sequence,
            ts_event,
            ts_init,
            bids,
            asks,
        }
    }

    fn from_incremental(deltas: OrderBookDeltas) -> Self {
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        let sequence = deltas.sequence;
        let ts_event = deltas.ts_event;
        let ts_init = deltas.ts_init;
        apply_incremental_deltas(&mut bids, &mut asks, deltas.deltas);
        Self {
            is_snapshot: false,
            sequence,
            ts_event,
            ts_init,
            bids,
            asks,
        }
    }

    fn apply_incremental(&mut self, deltas: OrderBookDeltas, instrument_id: InstrumentId) {
        self.sequence = self.sequence.max(deltas.sequence);
        self.ts_event = self.ts_event.max(deltas.ts_event);
        self.ts_init = self.ts_init.max(deltas.ts_init);
        if self.is_snapshot {
            apply_snapshot_deltas(
                &mut self.bids,
                &mut self.asks,
                &deltas.deltas,
                instrument_id,
            );
        } else {
            apply_incremental_deltas(&mut self.bids, &mut self.asks, deltas.deltas);
        }
    }

    fn into_data_event(self, instrument_id: InstrumentId) -> DataEvent {
        let mut deltas =
            Vec::with_capacity(usize::from(self.is_snapshot) + self.bids.len() + self.asks.len());
        if self.is_snapshot {
            deltas.push(OrderBookDelta::clear(
                instrument_id,
                self.sequence,
                self.ts_event,
                self.ts_init,
            ));
        }
        deltas.extend(self.bids.into_values().rev());
        deltas.extend(self.asks.into_values());
        build_coalesced_deltas(
            instrument_id,
            deltas,
            self.sequence,
            self.ts_event,
            self.ts_init,
        )
    }
}

/// Coalesces queued complete L2 `OrderBookDeltas` per instrument without reordering barriers.
#[derive(Debug, Default)]
pub(crate) struct DataEventCoalescer {
    queue: VecDeque<QueueSlot>,
    books: AHashMap<InstrumentId, ActiveBookSlot>,
    sealed_books: AHashMap<(InstrumentId, u64), DataEvent>,
    next_generation: u64,
}

impl DataEventCoalescer {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    #[must_use]
    pub(crate) fn pending_len(&self) -> usize {
        self.queue.len()
    }

    pub(crate) fn drain_from(
        &mut self,
        rx: &mut UnboundedReceiver<DispatchMessage<DataEvent>>,
        max_drain: usize,
    ) {
        for _ in 0..max_drain {
            match rx.try_recv() {
                Ok(message) => self.push(message),
                Err(_) => break,
            }
        }
    }

    pub(crate) fn push(&mut self, message: DispatchMessage<DataEvent>) {
        if message.is_rooted() {
            message.dispatch(|event| {
                if let Some(instrument_id) = barrier_instrument_id(&event) {
                    self.seal_instrument(instrument_id);
                }
                let preserved = DispatchMessage::new(event, std::thread::current().id());
                self.queue.push_back(QueueSlot::Event(Box::new(preserved)));
            });
            return;
        }

        message.dispatch(|event| match event {
            DataEvent::Data(Data::BookDeltas(deltas)) => self.push_deltas(*deltas),
            other => {
                if let Some(instrument_id) = barrier_instrument_id(&other) {
                    self.seal_instrument(instrument_id);
                }
                self.queue
                    .push_back(QueueSlot::Event(Box::new(DispatchMessage::from(other))));
            }
        });
    }

    fn push_deltas(&mut self, deltas: OrderBookDeltas) {
        let instrument_id = deltas.instrument_id;
        let is_last = RecordFlag::F_LAST.matches(deltas.flags);
        let last_clear_idx = deltas
            .deltas
            .iter()
            .rposition(|d| d.action == BookAction::Clear);

        if is_last && let Some(clear_idx) = last_clear_idx {
            let clear = &deltas.deltas[clear_idx];
            let tail = &deltas.deltas[clear_idx + 1..];
            if RecordFlag::F_SNAPSHOT.matches(clear.flags)
                && !RecordFlag::F_TOB.matches(clear.flags)
                && tail.iter().all(is_coalesceable_level)
            {
                let slot = BookSlot::from_snapshot(
                    tail,
                    deltas.sequence,
                    deltas.ts_event,
                    deltas.ts_init,
                    instrument_id,
                );
                if let Some(active) = self.books.get_mut(&instrument_id) {
                    active.slot = slot;
                } else {
                    self.insert_active_book(instrument_id, slot);
                }
                return;
            }
        }

        let has_snapshot = deltas
            .deltas
            .iter()
            .any(|d| RecordFlag::F_SNAPSHOT.matches(d.flags));

        if is_last
            && last_clear_idx.is_none()
            && !has_snapshot
            && !deltas.deltas.is_empty()
            && deltas.deltas.iter().all(is_coalesceable_level)
        {
            if let Some(active) = self.books.get_mut(&instrument_id) {
                active.slot.apply_incremental(deltas, instrument_id);
            } else {
                let slot = BookSlot::from_incremental(deltas);
                self.insert_active_book(instrument_id, slot);
            }
            return;
        }

        self.seal_instrument(instrument_id);
        self.queue
            .push_back(QueueSlot::Event(Box::new(DispatchMessage::from(
                DataEvent::Data(Data::BookDeltas(Box::new(deltas))),
            ))));
    }

    fn insert_active_book(&mut self, instrument_id: InstrumentId, slot: BookSlot) {
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1);
        self.books
            .insert(instrument_id, ActiveBookSlot { generation, slot });
        self.queue
            .push_back(QueueSlot::Book(instrument_id, generation));
    }

    fn seal_instrument(&mut self, instrument_id: InstrumentId) {
        if let Some(active) = self.books.remove(&instrument_id) {
            self.sealed_books.insert(
                (instrument_id, active.generation),
                active.slot.into_data_event(instrument_id),
            );
        }
    }

    pub(crate) fn pop_next(&mut self) -> Option<DispatchMessage<DataEvent>> {
        while let Some(slot) = self.queue.pop_front() {
            match slot {
                QueueSlot::Event(event) => return Some(*event),
                QueueSlot::Book(instrument_id, generation) => {
                    if let Some(event) = self.sealed_books.remove(&(instrument_id, generation)) {
                        return Some(DispatchMessage::from(event));
                    }
                    if let Entry::Occupied(entry) = self.books.entry(instrument_id)
                        && entry.get().generation == generation
                    {
                        return Some(DispatchMessage::from(
                            entry.remove().slot.into_data_event(instrument_id),
                        ));
                    }
                }
            }
        }
        None
    }
}

pub(crate) async fn recv_data_event(
    data_evt_rx: &mut UnboundedReceiver<DispatchMessage<DataEvent>>,
    coalescer: Option<&mut DataEventCoalescer>,
) -> Option<DispatchMessage<DataEvent>> {
    match coalescer {
        None => data_evt_rx.recv().await,
        Some(coalescer) => {
            if coalescer.is_empty() {
                let first = data_evt_rx.recv().await?;
                if data_evt_rx.is_empty() {
                    return Some(first);
                }
                coalescer.push(first);
            }
            coalescer.drain_from(data_evt_rx, MAX_DRAIN_BATCH);
            coalescer.pop_next()
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        data::{BookOrder, InstrumentStatus, QuoteTick},
        enums::{BookType, MarketStatusAction},
        orderbook::OrderBook,
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;

    fn inst_a() -> InstrumentId {
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
    }

    fn snap(
        id: InstrumentId,
        seq: u64,
        ts: u64,
        bids: &[(&str, &str)],
        asks: &[(&str, &str)],
    ) -> OrderBookDeltas {
        let mut deltas = vec![OrderBookDelta::clear(id, seq, ts.into(), ts.into())];
        for (px, qty) in bids {
            deltas.push(OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(OrderSide::Buy, Price::from(*px), Quantity::from(*qty), 0),
                RecordFlag::F_SNAPSHOT as u8,
                seq,
                ts.into(),
                ts.into(),
            ));
        }
        for (px, qty) in asks {
            deltas.push(OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, Price::from(*px), Quantity::from(*qty), 0),
                RecordFlag::F_SNAPSHOT as u8,
                seq,
                ts.into(),
                ts.into(),
            ));
        }
        if let Some(last) = deltas.last_mut() {
            last.flags |= RecordFlag::F_LAST as u8;
        }
        OrderBookDeltas::new(id, deltas)
    }

    fn inc(
        id: InstrumentId,
        seq: u64,
        ts: u64,
        updates: &[(BookAction, OrderSide, &str, &str)],
        is_last: bool,
    ) -> OrderBookDeltas {
        let mut deltas: Vec<_> = updates
            .iter()
            .map(|&(action, side, px, qty)| {
                OrderBookDelta::new(
                    id,
                    action,
                    BookOrder::new(side, Price::from(px), Quantity::from(qty), 0),
                    0,
                    seq,
                    ts.into(),
                    ts.into(),
                )
            })
            .collect();
        if is_last && let Some(last) = deltas.last_mut() {
            last.flags |= RecordFlag::F_LAST as u8;
        }
        OrderBookDeltas::new(id, deltas)
    }

    fn delta_event(deltas: OrderBookDeltas) -> DispatchMessage<DataEvent> {
        DispatchMessage::from(DataEvent::Data(Data::BookDeltas(Box::new(deltas))))
    }

    fn unwrap_event(message: DispatchMessage<DataEvent>) -> DataEvent {
        message.dispatch(|event| event)
    }

    fn apply_all(book: &mut OrderBook, events: &[OrderBookDeltas]) {
        for deltas in events {
            book.apply_deltas(deltas).unwrap();
        }
    }

    #[rstest]
    fn test_multiple_snapshots_collapse_to_latest() {
        let id = inst_a();
        let raw = vec![
            snap(id, 1, 100, &[("99.0", "1.0")], &[("100.0", "1.0")]),
            snap(id, 2, 200, &[("99.5", "2.0")], &[("100.5", "2.0")]),
            snap(id, 3, 300, &[("98.0", "5.0")], &[("101.0", "4.0")]),
        ];
        let mut expected = OrderBook::new(id, BookType::L2_MBP);
        apply_all(&mut expected, &raw);

        let mut coalescer = DataEventCoalescer::new();
        for ev in raw {
            coalescer.push(delta_event(ev));
        }
        assert_eq!(coalescer.pending_len(), 1);
        let merged = match unwrap_event(coalescer.pop_next().unwrap()) {
            DataEvent::Data(Data::BookDeltas(d)) => *d,
            other => panic!("unexpected event: {other:?}"),
        };
        assert!(coalescer.is_empty());

        let mut actual = OrderBook::new(id, BookType::L2_MBP);
        apply_all(&mut actual, &[merged]);

        assert_eq!(actual.bids_as_map(None), expected.bids_as_map(None));
        assert_eq!(actual.asks_as_map(None), expected.asks_as_map(None));
        assert_eq!(actual.ts_last, expected.ts_last);
        assert_eq!(actual.sequence, expected.sequence);
    }

    #[rstest]
    fn test_incremental_updates_fold_exact_final_book() {
        let id = inst_a();
        let seed = snap(
            id,
            10,
            100,
            &[("100.0", "1.0"), ("99.0", "2.0")],
            &[("101.0", "1.0")],
        );
        let updates = vec![
            inc(
                id,
                11,
                110,
                &[
                    (BookAction::Update, OrderSide::Buy, "100.0", "3.0"),
                    (BookAction::Update, OrderSide::Buy, "98.5", "4.0"),
                ],
                true,
            ),
            inc(
                id,
                12,
                120,
                &[
                    (BookAction::Delete, OrderSide::Buy, "100.0", "0.0"),
                    (BookAction::Update, OrderSide::Sell, "101.5", "5.0"),
                ],
                true,
            ),
            inc(
                id,
                13,
                130,
                &[
                    (BookAction::Update, OrderSide::Buy, "98.5", "7.0"),
                    (BookAction::Delete, OrderSide::Sell, "101.0", "0.0"),
                ],
                true,
            ),
        ];

        let mut expected = OrderBook::new(id, BookType::L2_MBP);
        apply_all(&mut expected, std::slice::from_ref(&seed));
        apply_all(&mut expected, &updates);

        let mut actual = OrderBook::new(id, BookType::L2_MBP);
        apply_all(&mut actual, &[seed]);
        let mut coalescer = DataEventCoalescer::new();
        for ev in updates {
            coalescer.push(delta_event(ev));
        }
        assert_eq!(coalescer.pending_len(), 1);
        let merged = match unwrap_event(coalescer.pop_next().unwrap()) {
            DataEvent::Data(Data::BookDeltas(d)) => *d,
            other => panic!("unexpected event: {other:?}"),
        };
        apply_all(&mut actual, &[merged]);

        assert_eq!(actual.bids_as_map(None), expected.bids_as_map(None));
        assert_eq!(actual.asks_as_map(None), expected.asks_as_map(None));
        assert_eq!(actual.ts_last, expected.ts_last);
        assert_eq!(actual.sequence, expected.sequence);
    }

    #[rstest]
    fn test_snapshot_then_incrementals_fold_into_single_snapshot() {
        let id = inst_a();
        let events = vec![
            snap(
                id,
                1,
                100,
                &[("100.0", "1.0"), ("99.0", "2.0")],
                &[("101.0", "3.0")],
            ),
            inc(
                id,
                2,
                200,
                &[
                    (BookAction::Delete, OrderSide::Buy, "100.0", "0.0"),
                    (BookAction::Update, OrderSide::Buy, "99.5", "4.0"),
                    (BookAction::Update, OrderSide::Sell, "102.0", "5.0"),
                ],
                true,
            ),
        ];

        let mut expected = OrderBook::new(id, BookType::L2_MBP);
        apply_all(&mut expected, &events);

        let mut coalescer = DataEventCoalescer::new();
        for ev in events {
            coalescer.push(delta_event(ev));
        }
        assert_eq!(coalescer.pending_len(), 1);
        let merged = unwrap_event(coalescer.pop_next().unwrap());
        let DataEvent::Data(Data::BookDeltas(ref d)) = merged else {
            panic!("expected coalesced deltas");
        };
        assert_eq!(d.deltas[0].action, BookAction::Clear);

        let mut actual = OrderBook::new(id, BookType::L2_MBP);
        apply_all(&mut actual, &[*d.clone()]);
        assert_eq!(actual.bids_as_map(None), expected.bids_as_map(None));
        assert_eq!(actual.asks_as_map(None), expected.asks_as_map(None));
        assert_eq!(actual.ts_last, 200);
        assert_eq!(actual.sequence, 2);
    }

    #[rstest]
    fn test_status_and_partial_barriers_preserve_exact_order() {
        let id = inst_a();
        let status = DispatchMessage::from(DataEvent::Data(Data::InstrumentStatus(
            InstrumentStatus::new(
                id,
                MarketStatusAction::Trading,
                150.into(),
                150.into(),
                None,
                None,
                None,
                None,
                None,
            ),
        )));
        let quote = DispatchMessage::from(DataEvent::Data(Data::Quote(QuoteTick::default())));

        let mut coalescer = DataEventCoalescer::new();
        coalescer.push(delta_event(snap(
            id,
            1,
            100,
            &[("99.0", "1.0")],
            &[("100.0", "1.0")],
        )));
        coalescer.push(quote);
        coalescer.push(status);
        coalescer.push(delta_event(inc(
            id,
            2,
            200,
            &[(BookAction::Update, OrderSide::Buy, "98.0", "2.0")],
            false,
        )));
        coalescer.push(delta_event(inc(
            id,
            3,
            300,
            &[(BookAction::Update, OrderSide::Buy, "97.0", "3.0")],
            true,
        )));

        assert_eq!(coalescer.pending_len(), 5);
        assert!(matches!(
            unwrap_event(coalescer.pop_next().unwrap()),
            DataEvent::Data(Data::BookDeltas(d)) if d.sequence == 1
        ));
        assert!(matches!(
            unwrap_event(coalescer.pop_next().unwrap()),
            DataEvent::Data(Data::Quote(_))
        ));
        assert!(matches!(
            unwrap_event(coalescer.pop_next().unwrap()),
            DataEvent::Data(Data::InstrumentStatus(_))
        ));
        assert!(matches!(
            unwrap_event(coalescer.pop_next().unwrap()),
            DataEvent::Data(Data::BookDeltas(d)) if d.sequence == 2
        ));
        assert!(matches!(
            unwrap_event(coalescer.pop_next().unwrap()),
            DataEvent::Data(Data::BookDeltas(d)) if d.sequence == 3
        ));
        assert!(coalescer.is_empty());
    }

    #[rstest]
    fn test_coalesced_deltas_keep_monotonic_metadata() {
        let id = inst_a();
        let mut inc_coalescer = DataEventCoalescer::new();
        inc_coalescer.push(delta_event(inc(
            id,
            11,
            110,
            &[
                (BookAction::Update, OrderSide::Buy, "98.5", "2.0"),
                (BookAction::Update, OrderSide::Sell, "102.0", "3.0"),
            ],
            true,
        )));
        inc_coalescer.push(delta_event(inc(
            id,
            12,
            120,
            &[(BookAction::Update, OrderSide::Buy, "100.0", "1.0")],
            true,
        )));

        let merged_inc = match unwrap_event(inc_coalescer.pop_next().unwrap()) {
            DataEvent::Data(Data::BookDeltas(d)) => *d,
            other => panic!("unexpected event: {other:?}"),
        };
        assert_eq!(merged_inc.deltas.len(), 3);
        for (idx, delta) in merged_inc.deltas.iter().enumerate() {
            assert_eq!(delta.sequence, 12);
            assert_eq!(delta.ts_event, UnixNanos::from(120));
            assert_eq!(delta.ts_init, UnixNanos::from(120));
            assert_eq!(
                RecordFlag::F_LAST.matches(delta.flags),
                idx + 1 == merged_inc.deltas.len()
            );
        }

        let mut snap_coalescer = DataEventCoalescer::new();
        snap_coalescer.push(delta_event(snap(
            id,
            1,
            100,
            &[("99.0", "1.0")],
            &[("101.0", "1.0")],
        )));
        snap_coalescer.push(delta_event(inc(
            id,
            2,
            200,
            &[(BookAction::Update, OrderSide::Buy, "100.0", "2.0")],
            true,
        )));

        let merged_snap = match unwrap_event(snap_coalescer.pop_next().unwrap()) {
            DataEvent::Data(Data::BookDeltas(d)) => *d,
            other => panic!("unexpected event: {other:?}"),
        };
        for delta in &merged_snap.deltas {
            assert_eq!(delta.sequence, 2);
            assert_eq!(delta.ts_event, UnixNanos::from(200));
            assert_eq!(delta.ts_init, UnixNanos::from(200));
        }
    }

    #[rstest]
    fn test_l3_and_tob_batches_bypass_coalescing() {
        let id = inst_a();
        let l3_batch = OrderBookDeltas::new(
            id,
            vec![OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(
                    OrderSide::Buy,
                    Price::from("100.0"),
                    Quantity::from("1.0"),
                    42,
                ),
                RecordFlag::F_LAST as u8,
                1,
                100.into(),
                100.into(),
            )],
        );
        let tob_batch = OrderBookDeltas::new(
            id,
            vec![OrderBookDelta::new(
                id,
                BookAction::Update,
                BookOrder::new(
                    OrderSide::Buy,
                    Price::from("99.5"),
                    Quantity::from("2.0"),
                    0,
                ),
                (RecordFlag::F_TOB as u8) | (RecordFlag::F_LAST as u8),
                2,
                200.into(),
                200.into(),
            )],
        );

        let mut coalescer = DataEventCoalescer::new();
        coalescer.push(delta_event(l3_batch));
        coalescer.push(delta_event(tob_batch));

        assert_eq!(coalescer.pending_len(), 2);
        assert!(matches!(
            unwrap_event(coalescer.pop_next().unwrap()),
            DataEvent::Data(Data::BookDeltas(d)) if d.sequence == 1 && d.deltas[0].order.order_id == 42
        ));
        assert!(matches!(
            unwrap_event(coalescer.pop_next().unwrap()),
            DataEvent::Data(Data::BookDeltas(d)) if d.sequence == 2 && RecordFlag::F_TOB.matches(d.flags)
        ));
    }

    #[rstest]
    fn test_rooted_dispatch_message_seals_book_and_preserves_root() {
        let id = inst_a();
        let mut coalescer = DataEventCoalescer::new();

        coalescer.push(delta_event(snap(
            id,
            1,
            100,
            &[("99.0", "1.0")],
            &[("100.0", "1.0")],
        )));
        let rooted = DispatchMessage::from(()).dispatch(|()| {
            DispatchMessage::new(
                DataEvent::Data(Data::BookDeltas(Box::new(snap(
                    id,
                    2,
                    200,
                    &[("99.5", "2.0")],
                    &[("100.5", "2.0")],
                )))),
                std::thread::current().id(),
            )
        });
        assert!(rooted.is_rooted());
        coalescer.push(rooted);
        coalescer.push(delta_event(snap(
            id,
            3,
            300,
            &[("98.0", "3.0")],
            &[("101.0", "3.0")],
        )));

        assert_eq!(coalescer.pending_len(), 3);
        let first = coalescer.pop_next().unwrap();
        assert!(!first.is_rooted());
        assert!(matches!(
            unwrap_event(first),
            DataEvent::Data(Data::BookDeltas(d)) if d.sequence == 1
        ));
        let second = coalescer.pop_next().unwrap();
        assert!(second.is_rooted());
        assert!(matches!(
            unwrap_event(second),
            DataEvent::Data(Data::BookDeltas(d)) if d.sequence == 2
        ));
        let third = coalescer.pop_next().unwrap();
        assert!(!third.is_rooted());
        assert!(matches!(
            unwrap_event(third),
            DataEvent::Data(Data::BookDeltas(d)) if d.sequence == 3
        ));
    }

    #[tokio::test]
    async fn test_recv_data_event_coalesces_queued_snapshots() {
        let id = inst_a();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut coalescer = DataEventCoalescer::new();

        tx.send(delta_event(snap(
            id,
            1,
            100,
            &[("99.0", "1.0")],
            &[("100.0", "1.0")],
        )))
        .unwrap();
        tx.send(delta_event(snap(
            id,
            2,
            200,
            &[("99.5", "2.0")],
            &[("100.5", "2.0")],
        )))
        .unwrap();

        let received = recv_data_event(&mut rx, Some(&mut coalescer))
            .await
            .unwrap();
        assert!(coalescer.is_empty());
        assert!(rx.is_empty());
        assert!(matches!(
            unwrap_event(received),
            DataEvent::Data(Data::BookDeltas(d)) if d.sequence == 2
        ));
    }
}
