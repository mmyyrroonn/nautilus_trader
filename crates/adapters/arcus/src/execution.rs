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

//! Bounded Arcus execution dispatch and REST reconciliation.
//!
//! A transport acknowledgment does not imply exchange acceptance. Every write is sent once;
//! uncertain outcomes remain pending until an authoritative order record resolves them.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use arc_swap::ArcSwap;
use async_trait::async_trait;
use nautilus_common::{
    clients::ExecutionClient,
    live::{
        get_runtime,
        runner::{get_exec_event_sender, try_get_data_event_sender, try_get_exec_event_sender},
    },
    messages::{
        DataEvent,
        execution::{
            BatchCancelOrders, CancelAllOrders, CancelOrder, ExecutionReport, GenerateFillReports,
            GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
            ModifyOrder, QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
        },
    },
};
use nautilus_core::{Params, UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::{ExecutionClientCore, ExecutionEventEmitter};
use nautilus_model::{
    accounts::AccountAny,
    data::Data,
    enums::{
        AccountType, LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, PositionSide,
        TimeInForce,
    },
    events::{OrderEventAny, OrderPendingUpdate, OrderUpdated},
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, TradeId, Venue, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, MarginBalance, Quantity},
};
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;

use crate::{
    common::{
        enums::{ArcusOrderSide, ArcusOrderType, ArcusTimeInForce},
        parse::{
            exact_money, exact_price, exact_quantity, micros_to_nanos, parse_instrument,
            parse_order_side, settlement_currency,
        },
    },
    config::ArcusExecutionClientConfig,
    http::{
        client::ArcusHttpClient,
        error::ArcusHttpError,
        models::{
            ArcusCancelRequest, ArcusFill, ArcusMarket, ArcusModifyRequest, ArcusOrder,
            ArcusOrderRequest, ArcusPosition, ArcusWsOrderUpdate,
        },
    },
    websocket::{ArcusPrivateStream, ArcusWsEvent},
};

const MAX_DEDUPE_FILLS: usize = 100_000;
const FILL_OVERLAP_US: u64 = 60_000_000;

type FillIdentity = (InstrumentId, VenueOrderId, TradeId);

struct MessageRevision<'a>(&'a AtomicU64);

impl Drop for MessageRevision<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}

#[derive(Debug, Default)]
struct DeliveredFills {
    identities: HashMap<FillIdentity, u64>,
    times: BTreeSet<(u64, FillIdentity)>,
    latest: u64,
}

impl DeliveredFills {
    fn key(fill: &FillReport) -> FillIdentity {
        (fill.instrument_id, fill.venue_order_id, fill.trade_id)
    }

    fn contains(&self, fill: &FillReport) -> bool {
        self.identities.contains_key(&Self::key(fill))
    }

    fn validate_capacity(&self, additional: usize) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.identities.len().saturating_add(additional) <= MAX_DEDUPE_FILLS,
            "Arcus fill deduplication capacity reached"
        );
        Ok(())
    }

    fn prune(&mut self, timestamp: u64) {
        self.latest = self.latest.max(timestamp);
        let floor = self.latest.saturating_sub(FILL_OVERLAP_US * 1_000);

        while let Some((time, key)) = self.times.first().copied() {
            if time >= floor {
                break;
            }
            self.times.pop_first();
            self.identities.remove(&key);
        }
    }

    fn remember(&mut self, timestamp: u64, identity: FillIdentity) -> anyhow::Result<()> {
        self.prune(timestamp);
        anyhow::ensure!(
            self.identities.len() < MAX_DEDUPE_FILLS || self.identities.contains_key(&identity),
            "Arcus fill deduplication capacity reached"
        );
        self.identities.insert(identity, timestamp);
        self.times.insert((timestamp, identity));
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct MarketContext {
    market: ArcusMarket,
    instrument: InstrumentAny,
}

#[derive(Clone, Debug)]
struct SubmittedIntent {
    request: ArcusOrderRequest,
    order_type: OrderType,
}

#[derive(Clone, Debug)]
struct PendingModify {
    command: ModifyOrder,
    request: ArcusModifyRequest,
    prior: ArcusOrder,
    baseline_filled: Decimal,
    sent: bool,
    uncertain: bool,
    rejection_reported: bool,
    emit_pending: bool,
}

type SequencedFill = (Option<u64>, FillReport);

#[derive(Debug)]
enum ModifyResolution {
    Suppress { flushed_fills: Vec<SequencedFill> },
    Emit { flushed_fills: Vec<SequencedFill> },
}

/// Transactional execution state guarded by one lock so WS updates, command dispatch,
/// and staged reconciliation commits share a single atomic boundary.
#[derive(Debug, Default)]
struct ExecutionState {
    pending: HashSet<ClientOrderId>,
    queued_submits: HashMap<ClientOrderId, OrderAny>,
    queued_cancels: HashMap<UUID4, CancelOrder>,
    delivered: DeliveredFills,
    order_records: HashMap<String, ArcusOrder>,
    submitted: HashMap<String, SubmittedIntent>,
    modifications: HashMap<ClientOrderId, PendingModify>,
    replacements: HashMap<VenueOrderId, (InstrumentId, Decimal)>,
    deferred_fills: HashMap<InstrumentId, Vec<SequencedFill>>,
}

impl ExecutionState {
    fn has_uncertain_modify(&self) -> bool {
        self.modifications.values().any(|pending| pending.uncertain)
            || !self.replacements.is_empty()
    }

    fn has_sent_modify_for_venue(&self, venue_order_id: &str) -> bool {
        self.modifications
            .values()
            .any(|pending| pending.sent && pending.request.order_id == venue_order_id)
    }

    fn has_pending_modify_or_replacement_for_instrument(
        &self,
        instrument_id: InstrumentId,
    ) -> bool {
        self.replacements
            .values()
            .any(|(id, _)| *id == instrument_id)
            || self
                .modifications
                .values()
                .any(|pending| pending.sent && pending.command.instrument_id == instrument_id)
    }

    /// Buffers a fill while its instrument has an unresolved sent modification or external
    /// replacement so per-instrument fill ordering stays strictly chronological.
    ///
    /// Returns `Ok(true)` if the fill was newly inserted, or `Ok(false)` if an identical fill
    /// was already buffered.
    fn defer_fill(&mut self, seq: Option<u64>, fill: FillReport) -> anyhow::Result<bool> {
        let key = DeliveredFills::key(&fill);
        if self
            .deferred_fills
            .get(&fill.instrument_id)
            .is_some_and(|entry| {
                entry
                    .iter()
                    .any(|(_, existing)| DeliveredFills::key(existing) == key)
            })
        {
            return Ok(false);
        }
        let total_deferred: usize = self.deferred_fills.values().map(Vec::len).sum();
        anyhow::ensure!(
            total_deferred < MAX_DEDUPE_FILLS,
            "Arcus deferred fill buffer capacity reached"
        );
        self.deferred_fills
            .entry(fill.instrument_id)
            .or_default()
            .push((seq, fill));
        Ok(true)
    }

    fn defer_fill_and_update_baseline(
        &mut self,
        seq: Option<u64>,
        fill: FillReport,
    ) -> anyhow::Result<()> {
        let venue_order_id = fill.venue_order_id;
        let fill_qty = fill.last_qty.as_decimal();
        if !self.defer_fill(seq, fill)? {
            return Ok(());
        }
        for pending in self
            .modifications
            .values_mut()
            .filter(|pending| pending.sent && pending.request.order_id == venue_order_id.as_str())
        {
            if seq
                .zip(pending.prior.sequence_number)
                .is_some_and(|(new, old)| new > old)
            {
                pending.baseline_filled += fill_qty;
            }
        }
        Ok(())
    }

    /// Drains all deferred fills for `instrument_id` in chronological order once no sent
    /// modification or external replacement remains unresolved for that instrument.
    fn take_ready_deferred_fills(&mut self, instrument_id: InstrumentId) -> Vec<SequencedFill> {
        if self.has_pending_modify_or_replacement_for_instrument(instrument_id) {
            return Vec::new();
        }
        let mut fills = self
            .deferred_fills
            .remove(&instrument_id)
            .unwrap_or_default();
        sort_sequenced_fills(&mut fills);
        fills
    }
}

fn sort_sequenced_fills(fills: &mut [SequencedFill]) {
    fills.sort_by(|(seq_a, a), (seq_b, b)| {
        a.ts_event
            .cmp(&b.ts_event)
            .then_with(|| seq_a.unwrap_or(u64::MAX).cmp(&seq_b.unwrap_or(u64::MAX)))
            .then_with(|| a.venue_order_id.cmp(&b.venue_order_id))
            .then_with(|| a.trade_id.cmp(&b.trade_id))
    });
}

#[derive(Debug)]
struct Session {
    http: ArcusHttpClient,
    config: ArcusExecutionClientConfig,
    address: String,
    emitter: ExecutionEventEmitter,
    markets: RwLock<HashMap<InstrumentId, Arc<MarketContext>>>,
    ready: AtomicBool,
    stream_health: ArcSwap<AtomicBool>,
    stream_epoch: ArcSwap<AtomicU64>,
    ready_epoch: AtomicU64,
    fill_cursor_us: AtomicU64,
    order_cursor_us: AtomicU64,
    account_sequence: AtomicU64,
    reconcile_gate: tokio::sync::Mutex<()>,
    reconcile_notify: tokio::sync::Notify,
    state_revision: AtomicU64,
    modify_uncertain: AtomicBool,
    state: Mutex<ExecutionState>,
}

impl Session {
    fn now() -> UnixNanos {
        get_atomic_clock_realtime().get_time_ns()
    }

    fn current_epoch(&self) -> u64 {
        self.stream_epoch.load().load(Ordering::Acquire)
    }

    fn stream_healthy(&self) -> bool {
        self.stream_health.load().load(Ordering::Acquire)
    }

    fn ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
            && !self.modify_uncertain.load(Ordering::Acquire)
            && self.stream_healthy()
            && self.ready_epoch.load(Ordering::Acquire) == self.current_epoch()
    }

    fn context(&self, id: InstrumentId) -> anyhow::Result<Arc<MarketContext>> {
        self.markets
            .read()
            .get(&id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Arcus instrument {id} is not loaded"))
    }

    fn context_for_market(&self, id: u16) -> anyhow::Result<Arc<MarketContext>> {
        self.markets
            .read()
            .values()
            .find(|c| c.market.market_id == id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Unknown Arcus market ID {id}"))
    }

    fn sync_modify_uncertainty(&self, state: &ExecutionState) {
        self.modify_uncertain
            .store(state.has_uncertain_modify(), Ordering::Release);
    }

    fn reject_modify(&self, pending: &PendingModify, reason: &str) {
        self.emitter.emit_order_modify_rejected_event(
            pending.command.strategy_id,
            pending.command.instrument_id,
            pending.command.client_order_id,
            Some(VenueOrderId::from(pending.request.order_id.as_str())),
            reason,
            Self::now(),
            Some(pending.command.command_id),
        );
    }

    fn mark_modifies_uncertain(&self, state: &mut ExecutionState) {
        for pending in state.modifications.values_mut() {
            if pending.sent {
                pending.uncertain = true;
            }
        }
        self.sync_modify_uncertainty(state);
    }

    fn reject_unsent_modifies(&self, state: &mut ExecutionState, reason: &str) {
        state.modifications.retain(|_, pending| {
            if pending.sent {
                return true;
            }
            self.reject_modify(pending, reason);
            false
        });
        self.sync_modify_uncertainty(state);
    }

    fn reject_unsent_commands(&self, state: &mut ExecutionState, reason: &str) {
        for (client_id, order) in state.queued_submits.drain() {
            state.submitted.remove(client_id.as_str());
            self.emitter.emit_order_denied(&order, reason);
        }

        for (_, cmd) in state.queued_cancels.drain() {
            self.emitter.emit_order_cancel_rejected_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                cmd.venue_order_id,
                reason,
                Self::now(),
                Some(cmd.command_id),
            );
        }
        self.reject_unsent_modifies(state, reason);
    }

    fn flush_fills(
        &self,
        state: &mut ExecutionState,
        mut fills: Vec<SequencedFill>,
    ) -> anyhow::Result<()> {
        sort_sequenced_fills(&mut fills);
        for (_, fill) in fills {
            if state.delivered.contains(&fill) {
                continue;
            }
            let key = (fill.ts_event.as_u64(), DeliveredFills::key(&fill));
            state.delivered.prune(key.0);
            state.delivered.validate_capacity(1)?;
            self.emitter
                .try_send_execution_report(ExecutionReport::Fill(Box::new(fill)))?;
            state.delivered.remember(key.0, key.1)?;
        }
        Ok(())
    }

    // Called while holding `state`; never performs network I/O.
    fn resolve_modify(
        &self,
        state: &mut ExecutionState,
        record: &ArcusOrder,
        report: &mut OrderStatusReport,
    ) -> anyhow::Result<ModifyResolution> {
        if matches!(
            report.order_status,
            OrderStatus::Submitted | OrderStatus::PendingUpdate | OrderStatus::PendingCancel
        ) {
            return Ok(ModifyResolution::Suppress {
                flushed_fills: Vec::new(),
            });
        }
        let venue_id = report.venue_order_id;
        let client_id = record
            .client_id
            .as_deref()
            .and_then(|id| ClientOrderId::new_checked(id).ok())
            .filter(|id| state.modifications.contains_key(id))
            .or_else(|| {
                state
                    .modifications
                    .iter()
                    .find(|(_, pending)| pending.request.order_id == record.order_id)
                    .map(|(id, _)| *id)
            });

        let Some(client_id) = client_id else {
            if let Some((_, baseline)) = state.replacements.get(&venue_id).copied() {
                anyhow::ensure!(
                    report.filled_qty.as_decimal() >= baseline,
                    "Arcus external replacement decreased cumulative fills; refusing to infer a reset"
                );
            }

            if report.order_status == OrderStatus::Rejected
                && state.replacements.contains_key(&venue_id)
            {
                report.order_status = OrderStatus::Canceled;
            }
            state.replacements.remove(&venue_id);
            let flushed_fills = state.take_ready_deferred_fills(report.instrument_id);
            self.sync_modify_uncertainty(state);
            return Ok(ModifyResolution::Emit { flushed_fills });
        };

        let pending = state
            .modifications
            .get_mut(&client_id)
            .context("Arcus pending modify disappeared")?;

        if !pending.sent {
            return Ok(ModifyResolution::Emit {
                flushed_fills: Vec::new(),
            });
        }

        if record
            .sequence_number
            .zip(pending.prior.sequence_number)
            .is_none_or(|(new, old)| new <= old)
        {
            return Ok(ModifyResolution::Suppress {
                flushed_fills: Vec::new(),
            });
        }

        anyhow::ensure!(
            report.filled_qty.as_decimal() >= pending.baseline_filled,
            "Arcus replacement decreased cumulative fills; refusing to infer a fill reset"
        );
        anyhow::ensure!(
            record.original_size - record.remaining_size == report.filled_qty.as_decimal(),
            "Arcus modified order cumulative fills disagree with total minus remaining quantity"
        );
        anyhow::ensure!(
            record.side == pending.request.side
                && record.time_in_force == Some(pending.request.time_in_force)
                && record.reduce_only == pending.request.reduce_only
                && record
                    .good_til_time
                    .as_ref()
                    .is_none_or(|expiry| expiry == &pending.request.good_til_time),
            "Arcus modified order changed immutable attributes"
        );

        let replaced = state.replacements.contains_key(&venue_id);
        let reason = record
            .rejection_reason
            .as_deref()
            .unwrap_or("Arcus modify was rejected");

        if report.order_status == OrderStatus::Rejected {
            if !pending.rejection_reported {
                self.reject_modify(pending, reason);
                pending.rejection_reported = true;
            }

            if !replaced && modify_rejection_preserves_order(reason) {
                let mut prior = pending.prior.clone();
                prior.sequence_number = record.sequence_number;
                prior.updated_at = record.updated_at;
                state.order_records.insert(record.order_id.clone(), prior);
                state.modifications.remove(&client_id);
                let flushed_fills = state.take_ready_deferred_fills(report.instrument_id);
                self.sync_modify_uncertainty(state);
                return Ok(ModifyResolution::Suppress { flushed_fills });
            }

            if replaced || modify_rejection_cancels_order(reason) {
                report.order_status = OrderStatus::Canceled;
            } else {
                pending.uncertain = true;
                let mut prior = pending.prior.clone();
                prior.sequence_number = record.sequence_number;
                prior.updated_at = record.updated_at;
                state.order_records.insert(record.order_id.clone(), prior);
                self.sync_modify_uncertainty(state);
                self.reconcile_notify.notify_one();
                return Ok(ModifyResolution::Suppress {
                    flushed_fills: Vec::new(),
                });
            }
        } else if report.quantity.as_decimal() != pending.request.quantity
            || report
                .price
                .is_none_or(|price| price.as_decimal() != pending.request.price)
        {
            anyhow::ensure!(
                record.original_size == pending.prior.original_size
                    && record.price == pending.prior.price,
                "Arcus modify outcome matches neither original nor requested total quantity and price"
            );

            if !is_terminal(report.order_status) {
                return Ok(ModifyResolution::Emit {
                    flushed_fills: Vec::new(),
                });
            }

            if !pending.rejection_reported {
                self.reject_modify(
                    pending,
                    "Arcus target terminated before the requested modification was confirmed",
                );
            }
        }

        if report.quantity.as_decimal() == pending.request.quantity
            && report
                .price
                .is_some_and(|price| price.as_decimal() == pending.request.price)
            && record.state.as_deref().unwrap_or(&record.status) != "REJECTED"
            && !matches!(
                report.order_status,
                OrderStatus::Submitted | OrderStatus::PendingUpdate | OrderStatus::PendingCancel
            )
        {
            // Generic Accepted reconciliation clears PendingUpdate without applying amended fields.
            // Confirm the operation explicitly before publishing its authoritative state and fills.
            let mut updated = OrderUpdated::new(
                pending.command.trader_id,
                pending.command.strategy_id,
                pending.command.instrument_id,
                client_id,
                report.quantity,
                UUID4::new(),
                report.ts_last,
                Self::now(),
                false,
                Some(report.venue_order_id),
                Some(self.config.account_id),
                report.price,
                None,
                None,
                false,
            );
            updated.causation_id = Some(pending.command.command_id);
            self.emitter
                .send_order_event(OrderEventAny::Updated(updated));
        }

        state.modifications.remove(&client_id);
        state.replacements.remove(&venue_id);
        let flushed_fills = state.take_ready_deferred_fills(report.instrument_id);
        self.sync_modify_uncertainty(state);
        Ok(ModifyResolution::Emit { flushed_fills })
    }

    fn validate_public_order_report(
        state: &ExecutionState,
        report: &OrderStatusReport,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !state.replacements.contains_key(&report.venue_order_id),
            "Arcus replacement outcome is pending; refusing a terminal public report"
        );

        if state.has_sent_modify_for_venue(report.venue_order_id.as_str()) {
            anyhow::bail!(
                "Arcus pending modification requires operation reconciliation before public order reporting"
            );
        }
        Ok(())
    }

    async fn load_markets(&self) -> anyhow::Result<()> {
        let markets = self.http.markets().await?;
        let mut contexts = HashMap::new();
        let data_sender = try_get_data_event_sender();

        for market in markets {
            let instrument = parse_instrument(&market, Self::now())?;
            // All market definitions are needed to preserve external account exposure.
            if let Some(sender) = &data_sender {
                sender
                    .send(DataEvent::Data(Data::Instrument(Box::new(
                        instrument.clone(),
                    ))))
                    .map_err(|_| anyhow::anyhow!("Arcus data event receiver is closed"))?;
            }
            contexts.insert(
                instrument.id(),
                Arc::new(MarketContext { market, instrument }),
            );
        }

        for id in &self.config.load_ids {
            anyhow::ensure!(
                contexts.contains_key(id),
                "Configured Arcus instrument {id} is absent"
            );
        }
        *self.markets.write() = contexts;
        Ok(())
    }

    async fn account(&self) -> anyhow::Result<()> {
        let epoch = self.current_epoch();
        let account = self
            .http
            .account(&self.address, self.config.subaccount_id)
            .await?;
        anyhow::ensure!(
            epoch == self.current_epoch(),
            "Arcus account response crossed a connection boundary"
        );
        anyhow::ensure!(
            account.address.eq_ignore_ascii_case(&self.address)
                && account.account_index == self.config.subaccount_id,
            "Arcus account identity mismatch"
        );
        anyhow::ensure!(
            account.loan_balance.is_none_or(|loan| loan.is_zero()),
            "Arcus lending and multi-asset collateral accounts are unsupported"
        );
        anyhow::ensure!(
            account.spot_positions.is_empty(),
            "Arcus spot collateral accounts are unsupported"
        );
        let currency = settlement_currency()?;
        anyhow::ensure!(
            account.free_collateral >= Decimal::ZERO && account.equity >= account.free_collateral,
            "Arcus account collateral is inconsistent"
        );
        let balance = AccountBalance::new(
            exact_money(account.equity, currency)?,
            exact_money(account.equity - account.free_collateral, currency)?,
            exact_money(account.free_collateral, currency)?,
        );
        let _state = self.state.lock();
        anyhow::ensure!(
            epoch == self.current_epoch(),
            "Arcus account publication crossed a connection boundary"
        );

        if account.sequence_number < self.account_sequence.load(Ordering::Acquire) {
            return Ok(());
        }
        self.emitter
            .try_emit_account_state(vec![balance], vec![], true, Self::now(), None)?;
        self.account_sequence
            .fetch_max(account.sequence_number, Ordering::AcqRel);
        Ok(())
    }

    async fn orders(
        &self,
        id: Option<InstrumentId>,
        start: Option<u64>,
        end: Option<u64>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let market = id.map(|id| self.context(id)).transpose()?;
        let records = self
            .http
            .orders(
                &self.address,
                self.config.subaccount_id,
                market
                    .as_ref()
                    .map(|c| c.market.market_display_name.as_str()),
                start,
                end,
            )
            .await?;
        let mut state = self.state.lock();
        let committed = self.commit_order_records(&mut state, records)?;
        Ok(committed.into_iter().map(|(_, report)| report).collect())
    }

    fn commit_order_records(
        &self,
        state: &mut ExecutionState,
        mut records: Vec<ArcusOrder>,
    ) -> anyhow::Result<Vec<(ArcusOrder, OrderStatusReport)>> {
        for record in &mut records {
            if let Some(previous) = state.order_records.get(&record.order_id)
                && previous
                    .sequence_number
                    .is_some_and(|old| record.sequence_number.is_none_or(|new| old >= new))
            {
                *record = previous.clone();
            }
        }
        let mut reports = Vec::with_capacity(records.len());
        let mut cacheable = Vec::with_capacity(records.len());

        for record in records {
            if is_modify_cancel(&record) {
                let instrument_id = self.context_for_market(record.market_id)?.instrument.id();
                let baseline = state
                    .order_records
                    .get(&record.order_id)
                    .filter(|prior| !is_modify_cancel(prior))
                    .map_or(Decimal::ZERO, |prior| {
                        prior
                            .filled_size
                            .unwrap_or(prior.original_size - prior.remaining_size)
                    });
                state
                    .replacements
                    .entry(VenueOrderId::new_checked(&record.order_id)?)
                    .or_insert((instrument_id, baseline));
                self.sync_modify_uncertainty(state);
                cacheable.push(record);
                continue;
            }
            let report = self.order_report(state, &record)?;
            // Non-confirming ACK / PENDING records must not be published (the engine promotes
            // Submitted orders to Accepted on any non-rejected report) or overwrite resting state.
            if report.order_status == OrderStatus::Submitted {
                continue;
            }
            cacheable.push(record.clone());
            reports.push((record, report));
        }

        for order in cacheable {
            anyhow::ensure!(
                state.order_records.len() < MAX_DEDUPE_FILLS
                    || state.order_records.contains_key(&order.order_id),
                "Arcus order identity capacity reached"
            );
            state.order_records.insert(order.order_id.clone(), order);
        }
        Ok(reports)
    }

    async fn fills(
        &self,
        id: Option<InstrumentId>,
        start: Option<u64>,
        end: Option<u64>,
    ) -> anyhow::Result<Vec<SequencedFill>> {
        let market = id.map(|id| self.context(id)).transpose()?;
        self.http
            .fills(
                &self.address,
                self.config.subaccount_id,
                market
                    .as_ref()
                    .map(|c| c.market.market_display_name.as_str()),
                start,
                end,
            )
            .await?
            .iter()
            .map(|fill| Ok((fill.sequence_number, self.fill_report(fill)?)))
            .collect()
    }

    async fn positions(
        &self,
        id: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let epoch = self.current_epoch();
        let positions = self
            .http
            .positions(&self.address, self.config.subaccount_id)
            .await?;
        anyhow::ensure!(
            epoch == self.current_epoch(),
            "Arcus position response crossed a connection boundary"
        );
        let mut reports = Vec::new();
        let mut seen = HashSet::new();

        for position in positions {
            let context = self.context_for_market(position.market_id)?;
            let instrument_id = context.instrument.id();
            anyhow::ensure!(
                seen.insert(instrument_id),
                "Duplicate Arcus position for {instrument_id}"
            );

            if id.is_none_or(|id| id == instrument_id) {
                reports.push(self.position_report(&position, &context)?);
            }
        }
        // Only a successfully decoded complete HTTP snapshot proves omitted markets flat.
        for (instrument_id, context) in self.markets.read().iter() {
            if !seen.contains(instrument_id) && id.is_none_or(|id| id == *instrument_id) {
                reports.push(PositionStatusReport::new(
                    self.config.account_id,
                    *instrument_id,
                    PositionSide::Flat,
                    Quantity::from_decimal_dp(Decimal::ZERO, context.instrument.size_precision())?,
                    Self::now(),
                    Self::now(),
                    None,
                    None,
                    None,
                ));
            }
        }
        Ok(reports)
    }

    async fn reconcile(&self) -> anyhow::Result<()> {
        let _gate = self.reconcile_gate.lock().await;
        let epoch = self.current_epoch();
        let revision = self.state_revision.load(Ordering::Acquire);
        let cutoff = Self::now().as_u64() / 1_000;
        let cursor = self.order_cursor_us.load(Ordering::Acquire);
        let order_start = (cursor != 0).then(|| cursor.saturating_sub(FILL_OVERLAP_US));

        let old_active = {
            let state = self.state.lock();
            let mut active: Vec<String> = state
                .order_records
                .values()
                .filter(|record| {
                    order_status(record.state.as_deref().unwrap_or(&record.status))
                        .is_ok_and(|status| !is_terminal(status))
                })
                .map(|record| record.order_id.clone())
                .collect();

            for id in state.replacements.keys() {
                if !active.iter().any(|old| old == id.as_str()) {
                    active.push(id.to_string());
                }
            }
            active
        };

        // Stage all REST reads locally before mutating `ExecutionState`.
        self.account().await?;
        let history_records = self
            .http
            .orders(
                &self.address,
                self.config.subaccount_id,
                None,
                order_start,
                Some(cutoff),
            )
            .await?;
        let open_records = self
            .http
            .open_orders(&self.address, self.config.subaccount_id)
            .await?;

        let open_ids: HashSet<String> = open_records
            .iter()
            .map(|record| record.order_id.clone())
            .collect();
        let mut staged_records: HashMap<String, ArcusOrder> = HashMap::new();
        for record in history_records.into_iter().chain(open_records) {
            merge_staged_record(&mut staged_records, record);
        }

        // An older resting order can terminate while its update is absent from the history
        // window. Absence from openOrders never implies cancellation: query that ID directly.
        for order_id in old_active {
            let already_terminal = staged_records.get(&order_id).is_some_and(|record| {
                !is_modify_cancel(record)
                    && order_status(record.state.as_deref().unwrap_or(&record.status))
                        .is_ok_and(is_terminal)
            });

            if !open_ids.contains(&order_id) && !already_terminal {
                let record = self
                    .http
                    .order_status(&self.address, self.config.subaccount_id, &order_id)
                    .await?;
                merge_staged_record(&mut staged_records, record);
            }
        }

        let fill_cursor = self.fill_cursor_us.load(Ordering::Acquire);
        let fill_start = (fill_cursor != 0).then(|| fill_cursor.saturating_sub(FILL_OVERLAP_US));
        let fills = self.fills(None, fill_start, None).await?;
        let positions = self.positions(None).await?;
        anyhow::ensure!(
            epoch == self.current_epoch(),
            "Arcus stream changed during reconciliation"
        );

        let mut by_order: HashMap<VenueOrderId, Vec<SequencedFill>> = HashMap::new();
        {
            let state = self.state.lock();
            for (seq, fill) in fills {
                if !state.delivered.contains(&fill) {
                    by_order
                        .entry(fill.venue_order_id)
                        .or_default()
                        .push((seq, fill));
                }
            }
        }

        // History windows can omit an old order with a recent fill; fetch it explicitly.
        for order_id in by_order.keys() {
            if !staged_records.contains_key(order_id.as_str()) {
                let record = self
                    .http
                    .order_status(&self.address, self.config.subaccount_id, order_id.as_str())
                    .await?;
                merge_staged_record(&mut staged_records, record);
            }
        }

        let mut state = self.state.lock();
        anyhow::ensure!(
            epoch == self.current_epoch(),
            "Arcus stream changed while linking fills"
        );

        if !self.stream_healthy() {
            self.ready.store(false, Ordering::Release);
            return Ok(());
        }

        if revision & 1 != 0 || revision != self.state_revision.load(Ordering::Acquire) {
            self.reconcile_notify.notify_one();
            return Ok(());
        }

        let mut committed_orders =
            self.commit_order_records(&mut state, staged_records.into_values().collect())?;
        committed_orders.sort_by(|(_, a), (_, b)| {
            a.ts_accepted
                .cmp(&b.ts_accepted)
                .then_with(|| a.venue_order_id.cmp(&b.venue_order_id))
        });

        let mut resolved = Vec::new();
        let mut phase1_orders = Vec::with_capacity(committed_orders.len());
        let mut phase2_fills: Vec<SequencedFill> = Vec::new();
        let mut phase3_terminal_orders = Vec::new();

        let mut deferred_orders: Vec<(OrderStatusReport, Vec<SequencedFill>)> = Vec::new();

        for (record, mut order) in committed_orders {
            let flushed_fills = match self.resolve_modify(&mut state, &record, &mut order)? {
                ModifyResolution::Suppress { flushed_fills } => {
                    phase2_fills.extend(flushed_fills);
                    continue;
                }
                ModifyResolution::Emit { flushed_fills } => flushed_fills,
            };

            if order.order_status != OrderStatus::Submitted
                && let Some(id) = order.client_order_id
            {
                resolved.push(id);
            }

            let mut order_fills = by_order.remove(&order.venue_order_id).unwrap_or_default();
            order_fills.extend(flushed_fills);
            deferred_orders.push((order, order_fills));
        }

        // Now that all modify/replacement resolutions in this batch have updated `state`,
        // check per-instrument pending modify/replacement barriers before scheduling fills so
        // no later fill on an instrument overtakes an earlier deferred fill on the same instrument.
        for (mut order, order_fills) in deferred_orders {
            if state.has_pending_modify_or_replacement_for_instrument(order.instrument_id) {
                for (seq, fill) in order_fills {
                    if !state.delivered.contains(&fill) {
                        state.defer_fill_and_update_baseline(seq, fill)?;
                    }
                }
                phase1_orders.push(order);
                continue;
            }

            let mut order_has_new_fills = false;
            let mut earliest_fill_ts: Option<UnixNanos> = None;

            for (seq, fill) in order_fills {
                if !state.delivered.contains(&fill) {
                    order_has_new_fills = true;
                    earliest_fill_ts = Some(
                        earliest_fill_ts.map_or(fill.ts_event, |prev| prev.min(fill.ts_event)),
                    );
                    phase2_fills.push((seq, fill));
                }
            }

            if let Some(first_ts) = earliest_fill_ts {
                order.ts_accepted = order.ts_accepted.min(first_ts);
            }

            if order_has_new_fills && is_terminal(order.order_status) {
                phase3_terminal_orders.push(order.clone());
            }
            phase1_orders.push(order);
        }

        // Defer remaining fills if their instrument still has an unresolved sent modify or
        // external replacement; otherwise schedule them in the global chronological replay pass.
        for (_, fills) in by_order {
            for (seq, fill) in fills {
                if state.delivered.contains(&fill) {
                    continue;
                }
                if state.has_pending_modify_or_replacement_for_instrument(fill.instrument_id) {
                    state.defer_fill_and_update_baseline(seq, fill)?;
                } else {
                    phase2_fills.push((seq, fill));
                }
            }
        }

        // Re-check any flushed fills in `phase2_fills` against active instrument barriers.
        let mut ready_phase2_fills = Vec::with_capacity(phase2_fills.len());
        for (seq, fill) in phase2_fills {
            if state.delivered.contains(&fill) {
                continue;
            }
            if state.has_pending_modify_or_replacement_for_instrument(fill.instrument_id) {
                state.defer_fill_and_update_baseline(seq, fill)?;
            } else {
                ready_phase2_fills.push((seq, fill));
            }
        }
        let mut phase2_fills = ready_phase2_fills;

        sort_sequenced_fills(&mut phase2_fills);
        let mut unique_fills = Vec::with_capacity(phase2_fills.len());
        let mut seen_keys = HashSet::with_capacity(phase2_fills.len());
        for (seq, fill) in phase2_fills {
            if state.delivered.contains(&fill) {
                continue;
            }
            let key = DeliveredFills::key(&fill);
            if seen_keys.insert(key) {
                unique_fills.push((seq, fill));
            }
        }

        if let Some(max_ts) = unique_fills.iter().map(|(_, f)| f.ts_event.as_u64()).max() {
            state.delivered.prune(max_ts);
        }
        state.delivered.validate_capacity(unique_fills.len())?;

        // Phase 1: accept/bootstrap orders (ExecutionEngine defers fill-dependent terminal
        // status when requires_authoritative_fills is true).
        for order in phase1_orders {
            self.emitter
                .try_send_execution_report(ExecutionReport::Order(Box::new(order)))?;
        }

        // Phase 2: replay all recovered fills in strict global chronological order across orders.
        for (_, fill) in unique_fills {
            let ts = fill.ts_event.as_u64();
            let key = DeliveredFills::key(&fill);
            self.emitter
                .try_send_execution_report(ExecutionReport::Fill(Box::new(fill)))?;
            state.delivered.remember(ts, key)?;
        }

        // Phase 3: finalize terminal order transitions (e.g. Canceled after partial fill) now
        // that all authoritative fills have been applied.
        for order in phase3_terminal_orders {
            self.emitter
                .try_send_execution_report(ExecutionReport::Order(Box::new(order)))?;
        }

        for position in positions {
            self.emitter
                .try_send_execution_report(ExecutionReport::Position(Box::new(position)))?;
        }
        // Commit both REST cursors only after the complete batch was accepted for delivery.
        // WebSocket timestamps and interrupted/rejected snapshots cannot advance these cursors.
        self.order_cursor_us.store(cutoff, Ordering::Release);
        self.fill_cursor_us.store(cutoff, Ordering::Release);

        for id in resolved {
            state.pending.remove(&id);
        }
        self.ready_epoch.store(epoch, Ordering::Release);
        self.ready
            .store(state.pending.is_empty(), Ordering::Release);
        Ok(())
    }

    async fn message(&self, event_epoch: u64, frame: serde_json::Value) -> anyhow::Result<()> {
        let channel = frame["channel"]
            .as_str()
            .context("Arcus private frame has no channel")?;
        anyhow::ensure!(
            frame["id"]
                .as_str()
                .is_some_and(|address| address.eq_ignore_ascii_case(&self.address))
                && frame["accountIndex"].as_u64() == Some(u64::from(self.config.subaccount_id)),
            "Arcus private frame account identity mismatch"
        );

        if frame["type"] == "degraded" {
            // Acquire `state` BEFORE mutating readiness/revision so this transition is strictly
            // serialized with `reconcile()`'s commit section and cannot be overwritten.
            let mut state = self.state.lock();
            self.ready.store(false, Ordering::Release);
            self.state_revision.fetch_add(2, Ordering::AcqRel);
            self.mark_modifies_uncertain(&mut state);
            return Ok(());
        }

        if frame["type"] != "channel_data" {
            return Ok(());
        }
        let _revision = if matches!(channel, "orders" | "userFills") {
            self.state_revision.fetch_add(1, Ordering::AcqRel);
            Some(MessageRevision(&self.state_revision))
        } else {
            None
        };
        let contents = &frame["contents"];

        match channel {
            "userFills" => {
                let values: Vec<&serde_json::Value> =
                    if let Some(fills) = contents["fills"].as_array() {
                        fills.iter().collect()
                    } else if contents.get("tradeId").is_some() {
                        vec![contents]
                    } else {
                        anyhow::bail!("Arcus fill frame has no fills");
                    };

                for value in values {
                    let fill: ArcusFill = serde_json::from_value(value.clone())?;
                    let report = self.fill_report(&fill)?;
                    let key = (report.ts_event.as_u64(), DeliveredFills::key(&report));
                    let mut state = self.state.lock();
                    anyhow::ensure!(
                        event_epoch == self.current_epoch(),
                        "Arcus fill frame crossed a connection boundary"
                    );

                    if state.delivered.contains(&report) {
                        continue;
                    }

                    if state.has_pending_modify_or_replacement_for_instrument(report.instrument_id)
                    {
                        state.defer_fill_and_update_baseline(fill.sequence_number, report)?;
                        continue;
                    }

                    state.delivered.prune(key.0);
                    state.delivered.validate_capacity(1)?;
                    self.emitter
                        .try_send_execution_report(ExecutionReport::Fill(Box::new(report)))?;
                    state.delivered.remember(key.0, key.1)?;
                }
            }
            "orders" => {
                let order_id = contents["orderId"]
                    .as_str()
                    .context("Arcus order frame has no order ID")?;

                let merged = {
                    let state = self.state.lock();
                    let prior = state.order_records.get(order_id);

                    if prior
                        .and_then(|order| order.sequence_number)
                        .zip(contents["sequenceNumber"].as_u64())
                        .is_some_and(|(old, new)| old >= new)
                    {
                        return Ok(());
                    }

                    let submitted = contents["clientId"]
                        .as_str()
                        .and_then(|id| state.submitted.get(id))
                        .map(|intent| &intent.request);
                    serde_json::from_value::<ArcusWsOrderUpdate>(contents.clone())
                        .ok()
                        .and_then(|update| {
                            update.merge_into(
                                prior,
                                submitted,
                                self.config.subaccount_id,
                                Self::now().as_u64() / 1_000,
                            )
                        })
                };

                let record = match merged {
                    Some(record) => record,
                    None => {
                        self.http
                            .order_status(&self.address, self.config.subaccount_id, order_id)
                            .await?
                    }
                };

                let mut state = self.state.lock();
                anyhow::ensure!(
                    event_epoch == self.current_epoch(),
                    "Arcus order update crossed a connection boundary"
                );

                if state
                    .order_records
                    .get(order_id)
                    .and_then(|existing| existing.sequence_number)
                    .zip(record.sequence_number)
                    .is_some_and(|(old, new)| old >= new)
                {
                    return Ok(());
                }

                if is_modify_cancel(&record) {
                    let instrument_id = self.context_for_market(record.market_id)?.instrument.id();
                    let baseline = state
                        .order_records
                        .get(order_id)
                        .filter(|prior| !is_modify_cancel(prior))
                        .map_or(Decimal::ZERO, |prior| {
                            prior
                                .filled_size
                                .unwrap_or(prior.original_size - prior.remaining_size)
                        });
                    state
                        .replacements
                        .entry(VenueOrderId::new_checked(order_id)?)
                        .or_insert((instrument_id, baseline));
                    self.sync_modify_uncertainty(&state);
                    state.order_records.insert(order_id.to_owned(), record);
                    self.reconcile_notify.notify_one();
                    return Ok(());
                }

                let mut report = self.order_report(&state, &record)?;
                if report.order_status == OrderStatus::Submitted {
                    return Ok(());
                }
                let flushed_fills = match self.resolve_modify(&mut state, &record, &mut report)? {
                    ModifyResolution::Suppress { flushed_fills } => {
                        self.flush_fills(&mut state, flushed_fills)?;
                        return Ok(());
                    }
                    ModifyResolution::Emit { flushed_fills } => flushed_fills,
                };

                if report.order_status != OrderStatus::Submitted
                    && let Some(id) = report.client_order_id
                {
                    state.pending.remove(&id);
                }
                self.emitter
                    .try_send_execution_report(ExecutionReport::Order(Box::new(report)))?;
                self.flush_fills(&mut state, flushed_fills)?;

                anyhow::ensure!(
                    state.order_records.len() < MAX_DEDUPE_FILLS
                        || state.order_records.contains_key(order_id),
                    "Arcus order identity capacity reached"
                );
                state.order_records.insert(order_id.to_owned(), record);

                if !self.ready.load(Ordering::Acquire) {
                    self.reconcile_notify.notify_one();
                }
            }
            "positions" | "account" => {
                // Coalesce the distinct private delta schemas into an independent snapshot.
                // Fill consumption never waits on an account or position HTTP request.
                self.reconcile_notify.notify_one();
            }
            other => anyhow::bail!("Unexpected Arcus private channel {other}"),
        }
        Ok(())
    }

    fn order_report(
        &self,
        state: &ExecutionState,
        order: &ArcusOrder,
    ) -> anyhow::Result<OrderStatusReport> {
        anyhow::ensure!(
            !is_modify_cancel(order),
            "Arcus cancel-replace is pending; MODIFY_CANCELED is not terminal"
        );
        anyhow::ensure!(
            order.account_index == self.config.subaccount_id,
            "Arcus order subaccount mismatch"
        );
        let context = self.context_for_market(order.market_id)?;
        anyhow::ensure!(
            order.market_display_name == context.market.market_display_name,
            "Arcus order market identity mismatch"
        );
        let mut status = order_status(order.state.as_deref().unwrap_or(&order.status))?;
        let quantity = order.original_size;
        let filled = order.filled_size.unwrap_or(quantity - order.remaining_size);
        anyhow::ensure!(
            quantity > Decimal::ZERO && filled >= Decimal::ZERO && filled <= quantity,
            "Invalid Arcus cumulative fill quantity"
        );

        if status == OrderStatus::Accepted && filled > Decimal::ZERO {
            status = OrderStatus::PartiallyFilled;
        }

        if status == OrderStatus::PartiallyFilled
            && order.time_in_force == Some(ArcusTimeInForce::Ioc)
        {
            status = OrderStatus::Canceled;
        }
        let mut report = OrderStatusReport::new(
            self.config.account_id,
            context.instrument.id(),
            order
                .client_id
                .as_deref()
                .map(ClientOrderId::new_checked)
                .transpose()?,
            VenueOrderId::new_checked(&order.order_id)?,
            Some(parse_order_side(order.side)),
            order
                .client_id
                .as_deref()
                .and_then(|id| state.submitted.get(id).map(|intent| intent.order_type))
                .unwrap_or(match order.order_type {
                    Some(ArcusOrderType::Market) => OrderType::Market,
                    _ => OrderType::Limit,
                }),
            match order.time_in_force {
                Some(ArcusTimeInForce::Ioc) => TimeInForce::Ioc,
                Some(ArcusTimeInForce::Fok) => TimeInForce::Fok,
                _ => TimeInForce::Gtc,
            },
            status,
            exact_quantity(quantity, context.instrument.size_precision())?,
            exact_quantity(filled, context.instrument.size_precision())?,
            micros_to_nanos(order.created_at.unwrap_or(order.updated_at))?,
            micros_to_nanos(order.updated_at)?,
            Self::now(),
            None,
        );
        report.price = Some(exact_price(
            order.price,
            context.instrument.price_precision(),
        )?);
        report.avg_px = order.avg_fill_price;
        report.reduce_only = order.reduce_only;
        report.post_only = order.time_in_force == Some(ArcusTimeInForce::Alo);
        report.cancel_reason = order
            .cancel_reason
            .clone()
            .or(order.rejection_reason.clone());
        Ok(report)
    }

    fn fill_report(&self, fill: &ArcusFill) -> anyhow::Result<FillReport> {
        let context = self.context_for_market(fill.market_id)?;
        anyhow::ensure!(
            fill.market_display_name == context.market.market_display_name,
            "Arcus fill market identity mismatch"
        );
        anyhow::ensure!(
            fill.size > Decimal::ZERO && fill.price > Decimal::ZERO,
            "Invalid Arcus fill size or price"
        );
        let liquidity = match fill.role.as_str() {
            "MAKER" => LiquiditySide::Maker,
            "TAKER" => LiquiditySide::Taker,
            role => anyhow::bail!("Unknown Arcus fill role {role}"),
        };
        Ok(FillReport::new(
            self.config.account_id,
            context.instrument.id(),
            VenueOrderId::new_checked(&fill.order_id)?,
            TradeId::new_checked(&fill.trade_id)?,
            parse_order_side(fill.side),
            exact_quantity(fill.size, context.instrument.size_precision())?,
            exact_price(fill.price, context.instrument.price_precision())?,
            exact_money(fill.fee, settlement_currency()?)?,
            liquidity,
            fill.client_id
                .as_deref()
                .map(ClientOrderId::new_checked)
                .transpose()?,
            None,
            micros_to_nanos(fill.created_at)?,
            Self::now(),
            None,
        ))
    }

    fn position_report(
        &self,
        position: &ArcusPosition,
        context: &MarketContext,
    ) -> anyhow::Result<PositionStatusReport> {
        anyhow::ensure!(
            position.market_display_name == context.market.market_display_name,
            "Arcus position market identity mismatch"
        );
        let position_side = if position.size.is_zero() {
            PositionSide::Flat
        } else {
            match position.side.as_str() {
                "LONG" => PositionSide::Long,
                "SHORT" => PositionSide::Short,
                other => anyhow::bail!("Unknown Arcus position side {other}"),
            }
        };
        anyhow::ensure!(
            (position_side == PositionSide::Long && position.size > Decimal::ZERO)
                || (position_side == PositionSide::Short && position.size < Decimal::ZERO)
                || (position_side == PositionSide::Flat && position.size.is_zero()),
            "Arcus signed position side mismatch"
        );
        Ok(PositionStatusReport::new(
            self.config.account_id,
            context.instrument.id(),
            position_side,
            exact_quantity(position.size.abs(), context.instrument.size_precision())?,
            Self::now(),
            Self::now(),
            None,
            None,
            (!position.size.is_zero()).then_some(position.average_entry_price),
        ))
    }
}

#[derive(Debug)]
enum Command {
    Submit(
        Box<OrderAny>,
        ArcusOrderRequest,
        Arc<MarketContext>,
        Option<UnixNanos>,
    ),
    Cancel(CancelOrder, ArcusCancelRequest),
    CancelAll(CancelAllOrders),
    Reconcile,
    Modify(ClientOrderId, UUID4, Arc<MarketContext>, bool),
}

/// Arcus perpetuals execution client with bounded commands and fail-closed readiness.
#[derive(Debug)]
pub struct ArcusExecutionClient {
    core: ExecutionClientCore,
    session: Arc<Session>,
    commands: Option<tokio::sync::mpsc::Sender<Command>>,
    cancels: Option<tokio::sync::mpsc::Sender<Command>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    stream: Option<ArcusPrivateStream>,
}

impl Drop for ArcusExecutionClient {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl ArcusExecutionClient {
    /// Creates an Arcus execution client after validating configuration and credentials.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid configuration, credentials, or HTTP client construction.
    pub fn new(
        core: ExecutionClientCore,
        config: ArcusExecutionClientConfig,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        let address = config.resolved_address()?;
        let signer = config.resolved_signer()?;
        let http = ArcusHttpClient::new(
            config.resolved_http_url(),
            config.http_timeout_secs,
            Some(signer),
        )?;
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            core.trader_id,
            core.account_id,
            AccountType::Margin,
            None,
        );
        if let Some(sender) = try_get_exec_event_sender() {
            emitter.set_sender(sender);
        }
        Ok(Self {
            core,
            session: Arc::new(Session {
                http,
                config,
                address,
                emitter,
                markets: RwLock::new(HashMap::new()),
                ready: AtomicBool::new(false),
                stream_health: ArcSwap::from_pointee(AtomicBool::new(false)),
                stream_epoch: ArcSwap::from_pointee(AtomicU64::new(0)),
                ready_epoch: AtomicU64::new(0),
                fill_cursor_us: AtomicU64::new(0),
                order_cursor_us: AtomicU64::new(0),
                account_sequence: AtomicU64::new(0),
                reconcile_gate: tokio::sync::Mutex::new(()),
                reconcile_notify: tokio::sync::Notify::new(),
                state_revision: AtomicU64::new(0),
                modify_uncertain: AtomicBool::new(false),
                state: Mutex::new(ExecutionState::default()),
            }),
            commands: None,
            cancels: None,
            tasks: Vec::new(),
            stream: None,
        })
    }

    fn enqueue(&self, command: Command) -> anyhow::Result<()> {
        let queue = if matches!(
            command,
            Command::Cancel(..) | Command::CancelAll(_) | Command::Modify(_, _, _, true)
        ) {
            &self.cancels
        } else {
            &self.commands
        };
        queue
            .as_ref()
            .context("Arcus execution client is disconnected")?
            .try_send(command)
            .map_err(|_| anyhow::anyhow!("Arcus execution command queue is full or closed"))
    }

    fn request(
        &self,
        order: &OrderAny,
    ) -> anyhow::Result<(ArcusOrderRequest, Arc<MarketContext>, Option<UnixNanos>)> {
        anyhow::ensure!(
            self.session.ready(),
            "Arcus execution is not reconciled and healthy"
        );
        anyhow::ensure!(!order.is_closed(), "Arcus cannot submit a closed order");
        let context = self.session.context(order.instrument_id())?;
        anyhow::ensure!(
            self.session.config.load_ids.is_empty()
                || self
                    .session
                    .config
                    .load_ids
                    .contains(&order.instrument_id()),
            "Arcus instrument is outside execution scope"
        );
        anyhow::ensure!(
            !order.is_quote_quantity(),
            "Arcus quote-quantity orders are unsupported"
        );
        anyhow::ensure!(
            order.contingency_type().is_none(),
            "Arcus contingent orders are unsupported"
        );
        let quantity = order.quantity().as_decimal();
        let (price, tif, market_quote_ts) = match order.order_type() {
            OrderType::Limit => {
                let tif = match (order.time_in_force(), order.is_post_only()) {
                    (TimeInForce::Gtc, true) => ArcusTimeInForce::Alo,
                    (TimeInForce::Gtc, false) => ArcusTimeInForce::Gtt,
                    (TimeInForce::Ioc, false) => ArcusTimeInForce::Ioc,
                    (TimeInForce::Fok, false) => ArcusTimeInForce::Fok,
                    _ => anyhow::bail!("Unsupported Arcus time in force or post-only combination"),
                };
                (
                    order
                        .price()
                        .context("Arcus limit order requires a price")?
                        .as_decimal(),
                    tif,
                    None,
                )
            }
            OrderType::Market => {
                anyhow::ensure!(
                    !order.is_post_only(),
                    "Arcus market orders cannot be post-only"
                );
                anyhow::ensure!(
                    matches!(order.time_in_force(), TimeInForce::Gtc | TimeInForce::Ioc),
                    "Arcus bounded market orders require GTC or IOC"
                );
                let cache = self.core.cache();
                let status = cache
                    .instrument_status(&order.instrument_id())
                    .context("Arcus bounded market order requires a current feed status")?;
                anyhow::ensure!(
                    status.is_quoting == Some(true) && status.is_trading != Some(false),
                    "Arcus bounded market order feed is not quoting or trading"
                );
                let quote = cache
                    .quote(&order.instrument_id())
                    .copied()
                    .context("Arcus bounded market order requires a cached quote")?;
                anyhow::ensure!(
                    quote.ts_init >= status.ts_init,
                    "Arcus cached quote predates feed readiness"
                );
                anyhow::ensure!(
                    Session::now()
                        .as_u64()
                        .saturating_sub(quote.ts_init.as_u64())
                        <= 5_000_000_000,
                    "Arcus bounded market order quote is stale"
                );
                let reference = match order.order_side() {
                    OrderSide::Buy => quote.ask_price.as_decimal(),
                    OrderSide::Sell => quote.bid_price.as_decimal(),
                };
                let slip =
                    Decimal::from(self.session.config.market_slippage_bps) / Decimal::from(10_000);
                let raw = if order.order_side() == OrderSide::Buy {
                    reference * (Decimal::ONE + slip)
                } else {
                    reference * (Decimal::ONE - slip)
                };
                let tick = context.market.tick_size;
                let rounded = if order.order_side() == OrderSide::Buy {
                    (raw / tick).floor() * tick
                } else {
                    (raw / tick).ceil() * tick
                };
                (rounded, ArcusTimeInForce::Ioc, Some(quote.ts_init))
            }
            _ => anyhow::bail!("Arcus conditional and trailing orders are unsupported"),
        };
        anyhow::ensure!(
            context.market.status == "ONLINE",
            "Arcus market is not online"
        );
        anyhow::ensure!(
            quantity >= context.market.min_order_size
                && quantity <= context.market.max_order_size
                && quantity % context.market.step_size == Decimal::ZERO,
            "Arcus order quantity violates market limits"
        );
        anyhow::ensure!(
            price > Decimal::ZERO
                && price % context.market.tick_size == Decimal::ZERO
                && (order.is_reduce_only()
                    || price * quantity >= context.market.min_order_notional),
            "Arcus order price or notional violates market limits"
        );

        if !context.market.tick_tiers.is_empty() {
            let tier = context
                .market
                .tick_tiers
                .iter()
                .find(|tier| tier.up_to_price.is_none_or(|upper| price < upper))
                .context("Arcus order price has no valid tick tier")?;
            anyhow::ensure!(
                tier.tick > Decimal::ZERO && price % tier.tick == Decimal::ZERO,
                "Arcus order price violates its tick tier"
            );
        }
        let now = Session::now().as_u64();
        let request = ArcusOrderRequest {
            address: self.session.address.clone(),
            account_index: self.session.config.subaccount_id,
            market_id: context.market.market_id,
            order_side: match order.order_side() {
                OrderSide::Buy => ArcusOrderSide::Buy,
                OrderSide::Sell => ArcusOrderSide::Sell,
            },
            // A bounded IOC limit implements market semantics without unbounded price exposure.
            order_type: ArcusOrderType::Limit,
            time_in_force: tif,
            quantity,
            price,
            good_til_time: (now / 1_000 + 33 * 86_400 * 1_000_000).to_string(),
            reduce_only: order.is_reduce_only(),
            client_id: Some(order.client_order_id().to_string()),
            timestamp: now,
        };
        crate::signing::order_signing_payload(&request, &context.market, now)?;
        Ok((request, context, market_quote_ts))
    }

    fn modification(
        &self,
        cmd: &ModifyOrder,
    ) -> anyhow::Result<(PendingModify, Arc<MarketContext>)> {
        anyhow::ensure!(
            self.session.ready(),
            "Arcus modification requires a healthy reconciled session"
        );
        anyhow::ensure!(
            cmd.trigger_price.is_none() && (cmd.price.is_some() || cmd.quantity.is_some()),
            "Arcus modify requires price or total quantity and does not support trigger changes"
        );
        let order = self.core.get_order(&cmd.client_order_id)?;
        anyhow::ensure!(
            order.instrument_id() == cmd.instrument_id && order.strategy_id() == cmd.strategy_id,
            "Arcus modify command does not match the cached order identity"
        );
        anyhow::ensure!(
            order.order_type() == OrderType::Limit
                && !order.is_closed()
                && !order.is_pending_cancel(),
            "Arcus can modify only an open resting limit order"
        );
        let venue_id = cmd
            .venue_order_id
            .or(order.venue_order_id())
            .context("Arcus modify requires a confirmed server order ID")?;
        anyhow::ensure!(
            order.venue_order_id().is_none_or(|id| id == venue_id),
            "Arcus modify server order ID mismatch"
        );
        let (prior, submitted_gtt) = {
            let state = self.session.state.lock();
            let prior = state
                .order_records
                .get(venue_id.as_str())
                .cloned()
                .context("Arcus modify requires a confirmed venue order record")?;
            let submitted_gtt = state
                .submitted
                .get(cmd.client_order_id.as_str())
                .map(|intent| intent.request.good_til_time.clone());
            (prior, submitted_gtt)
        };
        anyhow::ensure!(
            prior.account_index == self.session.config.subaccount_id
                && prior
                    .client_id
                    .as_deref()
                    .is_none_or(|id| id == cmd.client_order_id.as_str()),
            "Arcus modify venue record identity mismatch"
        );
        anyhow::ensure!(
            matches!(
                order_status(prior.state.as_deref().unwrap_or(&prior.status))?,
                OrderStatus::Accepted | OrderStatus::PartiallyFilled
            ) && prior.cancel_reason.as_deref() != Some("MODIFY_CANCELED"),
            "Arcus modify target is not resting"
        );
        anyhow::ensure!(
            prior.sequence_number.is_some(),
            "Arcus modify requires an authoritative order sequence"
        );
        let context = self.session.context(cmd.instrument_id)?;
        anyhow::ensure!(
            prior.market_id == context.market.market_id
                && prior.market_display_name == context.market.market_display_name
                && context.market.status == "ONLINE",
            "Arcus modify market identity or trading status mismatch"
        );
        let expected_tif = if order.is_post_only() {
            ArcusTimeInForce::Alo
        } else {
            ArcusTimeInForce::Gtt
        };
        anyhow::ensure!(
            order.time_in_force() == TimeInForce::Gtc
                && prior.time_in_force == Some(expected_tif)
                && prior
                    .order_type
                    .is_none_or(|kind| kind == ArcusOrderType::Limit)
                && prior.reduce_only == order.is_reduce_only()
                && parse_order_side(prior.side) == order.order_side(),
            "Arcus modify cannot change side, type, time in force, or reduce-only"
        );
        let baseline_filled = prior
            .filled_size
            .unwrap_or(prior.original_size - prior.remaining_size)
            .max(order.filled_qty().as_decimal());
        anyhow::ensure!(
            baseline_filled >= Decimal::ZERO && baseline_filled <= prior.original_size,
            "Arcus modify cumulative fills are inconsistent"
        );
        let quantity = cmd
            .quantity
            .map_or(prior.original_size, |quantity| quantity.as_decimal());
        let price = cmd.price.map_or(prior.price, |price| price.as_decimal());
        anyhow::ensure!(
            quantity > baseline_filled,
            "Arcus modify total quantity must exceed already filled quantity; use cancel to stop the remainder"
        );
        anyhow::ensure!(
            quantity != prior.original_size || price != prior.price,
            "Arcus modify does not change price or total quantity"
        );
        let good_til_time = prior
            .good_til_time
            .clone()
            .or(submitted_gtt)
            .context("Arcus modify requires the resting order's exact goodTilTime")?;
        let request = ArcusModifyRequest {
            address: self.session.address.clone(),
            account_index: self.session.config.subaccount_id,
            market_id: prior.market_id,
            order_id: venue_id.to_string(),
            quantity,
            price,
            side: prior.side,
            time_in_force: expected_tif,
            reduce_only: prior.reduce_only,
            good_til_time,
            client_time: Session::now().as_u64().to_string(),
        };
        crate::signing::modify_signing_payload(
            &request,
            &context.market,
            request.client_time.parse()?,
        )
        .context("Arcus modify cannot preserve an invalid or insufficiently distant expiry")?;
        Ok((
            PendingModify {
                command: cmd.clone(),
                request,
                prior,
                baseline_filled,
                sent: false,
                uncertain: false,
                rejection_reported: false,
                emit_pending: !order.is_pending_update(),
            },
            context,
        ))
    }
}

#[async_trait(?Send)]
impl ExecutionClient for ArcusExecutionClient {
    fn is_connected(&self) -> bool {
        self.core.is_connected() && self.session.ready()
    }

    fn client_id(&self) -> ClientId {
        self.core.client_id
    }

    fn account_id(&self) -> AccountId {
        self.core.account_id
    }

    fn venue(&self) -> Venue {
        self.core.venue
    }

    fn oms_type(&self) -> OmsType {
        self.core.oms_type
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.core.cache().account_owned(&self.core.account_id)
    }

    fn retain_unresolved_submissions(&self) -> bool {
        true
    }

    fn requires_authoritative_fills(&self) -> bool {
        true
    }

    fn provides_bulk_position_coverage(&self, instrument_id: InstrumentId) -> bool {
        self.session.markets.read().contains_key(&instrument_id)
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        self.session
            .emitter
            .try_emit_account_state(balances, margins, reported, ts_event, info)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        if !self.core.is_started() {
            let mut emitter = self.session.emitter.clone();
            emitter.set_sender(get_exec_event_sender());
            self.core.set_started();
        }
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        {
            let mut state = self.session.state.lock();
            self.session.ready.store(false, Ordering::Release);
            self.session.mark_modifies_uncertain(&mut state);

            if let Some(stream) = self.stream.take() {
                stream.abort();
            }

            for task in self.tasks.drain(..) {
                task.abort();
            }
            self.commands.take();
            self.cancels.take();
            self.session.reject_unsent_commands(
                &mut state,
                "Arcus execution stopped before command dispatch",
            );
        }
        self.core.set_disconnected();
        self.core.set_stopped();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.core.is_connected()
            && self
                .commands
                .as_ref()
                .is_some_and(|sender| !sender.is_closed())
        {
            return Ok(());
        }

        if self.commands.is_some() {
            self.disconnect().await?;
        }

        if !self.core.is_started() {
            self.start()?;
        }
        self.session.load_markets().await?;
        let (stream, mut events) = ArcusPrivateStream::connect(
            self.session.config.resolved_ws_url(),
            &self.session.address,
            self.session.config.subaccount_id,
            self.session.config.queue_capacity,
            Duration::from_secs(self.session.config.ws_idle_timeout_secs),
        )
        .await?;
        self.session.stream_health.store(stream.health());
        self.session.stream_epoch.store(stream.epoch());
        let (tx, mut rx) = tokio::sync::mpsc::channel(self.session.config.queue_capacity);
        let (cancel_tx, mut cancel_rx) =
            tokio::sync::mpsc::channel(self.session.config.queue_capacity);

        let session = Arc::clone(&self.session);
        self.tasks.push(get_runtime().spawn(async move {
            while let Some(event) = events.recv().await {
                let result = match event {
                    ArcusWsEvent::Disconnected
                    | ArcusWsEvent::Error(_)
                    | ArcusWsEvent::Connected => {
                        session.ready.store(false, Ordering::Release);
                        let mut state = session.state.lock();
                        session.mark_modifies_uncertain(&mut state);
                        Ok(())
                    }
                    ArcusWsEvent::Ready => {
                        session.reconcile_notify.notify_one();
                        Ok(())
                    }
                    ArcusWsEvent::Message { epoch, value } => {
                        if epoch == session.current_epoch() {
                            session.message(epoch, value).await
                        } else {
                            session.ready.store(false, Ordering::Release);
                            Ok(())
                        }
                    }
                };

                if let Err(e) = result {
                    session.ready.store(false, Ordering::Release);
                    log::warn!("Arcus private execution update failed: {e}");
                }
            }
            session.ready.store(false, Ordering::Release);
        }));

        let session = Arc::clone(&self.session);
        self.tasks.push(get_runtime().spawn(async move {
            loop {
                let result = tokio::select! {
                    biased;
                    command = cancel_rx.recv() => match command {
                        Some(command) => dispatch(&session, command).await,
                        None => break,
                    },
                    command = rx.recv() => match command {
                        Some(command) => dispatch(&session, command).await,
                        None => break,
                    },
                };

                if let Err(e) = result {
                    session.ready.store(false, Ordering::Release);
                    log::warn!("Arcus execution reconciliation or dispatch failed: {e}");
                }
            }
            session.ready.store(false, Ordering::Release);
        }));

        let session = Arc::clone(&self.session);
        self.tasks.push(get_runtime().spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(
                session.config.reconciliation_interval_secs,
            ));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_reconciliation: Option<tokio::time::Instant> = None;

            loop {
                tokio::select! {
                    () = session.reconcile_notify.notified() => {},
                    _ = interval.tick() => {},
                }

                if !session.stream_healthy() {
                    continue;
                }
                // A one-page snapshot costs 214 read-weight units; ten seconds between starts
                // keeps event-driven refreshes inside the sustained 25-weight/s budget.
                if let Some(previous) = last_reconciliation {
                    tokio::time::sleep_until(previous + Duration::from_secs(10)).await;
                }

                if !session.stream_healthy() {
                    continue;
                }
                last_reconciliation = Some(tokio::time::Instant::now());

                if let Err(e) = session.reconcile().await {
                    session.ready.store(false, Ordering::Release);
                    log::warn!("Arcus reconciliation failed: {e}");
                }
            }
        }));

        self.commands = Some(tx);
        self.cancels = Some(cancel_tx);
        self.stream = Some(stream);
        self.core.set_connected();
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        {
            let mut state = self.session.state.lock();
            self.session.ready.store(false, Ordering::Release);
            self.session.mark_modifies_uncertain(&mut state);
        }

        if let Some(mut stream) = self.stream.take() {
            stream.close().await;
        }

        for task in self.tasks.drain(..) {
            task.abort();
            let _ = task.await;
        }
        self.commands.take();
        self.cancels.take();
        {
            let mut state = self.session.state.lock();
            self.session.reject_unsent_commands(
                &mut state,
                "Arcus execution disconnected before command dispatch",
            );
        }
        self.core.set_disconnected();
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        let result = self
            .request(&order)
            .and_then(|(request, market, market_quote_ts)| {
                let mut state = self.session.state.lock();
                anyhow::ensure!(
                    state.submitted.len() < MAX_DEDUPE_FILLS,
                    "Arcus order intent capacity reached"
                );
                anyhow::ensure!(
                    !state
                        .submitted
                        .contains_key(order.client_order_id().as_str()),
                    "Arcus client order IDs cannot be reused within one session"
                );
                let result = self.enqueue(Command::Submit(
                    Box::new(order.clone()),
                    request.clone(),
                    market,
                    market_quote_ts,
                ));
                if result.is_ok() {
                    state.submitted.insert(
                        order.client_order_id().to_string(),
                        SubmittedIntent {
                            request,
                            order_type: order.order_type(),
                        },
                    );
                    state
                        .queued_submits
                        .insert(order.client_order_id(), order.clone());
                }
                result
            });

        if let Err(e) = &result {
            self.session
                .emitter
                .emit_order_denied(&order, &e.to_string());
        }
        result
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        for order in self.core.get_orders_for_list(&cmd.order_list)? {
            self.session
                .emitter
                .emit_order_denied(&order, "Arcus order lists are unsupported");
        }
        anyhow::bail!("Arcus order lists are unsupported")
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        let result = self.modification(&cmd).and_then(|(pending, market)| {
            let prioritized = pending.request.time_in_force == ArcusTimeInForce::Alo;
            {
                let mut state = self.session.state.lock();
                anyhow::ensure!(
                    !state.modifications.contains_key(&cmd.client_order_id),
                    "Arcus order already has a pending modification"
                );
                anyhow::ensure!(
                    state.modifications.len() < self.session.config.queue_capacity,
                    "Arcus pending modification capacity reached"
                );
                state.modifications.insert(cmd.client_order_id, pending);
            }
            let result = self.enqueue(Command::Modify(
                cmd.client_order_id,
                cmd.command_id,
                market,
                prioritized,
            ));

            if result.is_err() {
                self.session
                    .state
                    .lock()
                    .modifications
                    .remove(&cmd.client_order_id);
            }
            result
        });

        if let Err(e) = &result {
            self.session.emitter.emit_order_modify_rejected_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                cmd.venue_order_id,
                &e.to_string(),
                Session::now(),
                Some(cmd.command_id),
            );
        }
        result
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let result = (|| {
            let context = self.session.context(cmd.instrument_id)?;
            let request = ArcusCancelRequest {
                address: self.session.address.clone(),
                account_index: self.session.config.subaccount_id,
                market_id: context.market.market_id,
                kind: if cmd.venue_order_id.is_some() {
                    "orderId"
                } else {
                    "clientId"
                }
                .to_string(),
                order_id: cmd.venue_order_id.map(|id| id.to_string()),
                client_id: cmd
                    .venue_order_id
                    .is_none()
                    .then(|| cmd.client_order_id.to_string()),
                timestamp: Session::now().as_u64(),
            };
            crate::signing::cancel_signing_payload(&request, request.timestamp)?;
            let mut state = self.session.state.lock();
            if let Some(unsent_order) = state.queued_submits.remove(&cmd.client_order_id) {
                state.submitted.remove(cmd.client_order_id.as_str());
                self.session.emitter.emit_order_denied(
                    &unsent_order,
                    "Arcus queued submission canceled before dispatch",
                );
                return Ok(());
            }
            let result = self.enqueue(Command::Cancel(cmd.clone(), request));
            if result.is_ok() {
                state.queued_cancels.insert(cmd.command_id, cmd.clone());
            }
            result
        })();

        if let Err(e) = &result {
            self.session.emitter.emit_order_cancel_rejected_event(
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                cmd.venue_order_id,
                &e.to_string(),
                Session::now(),
                Some(cmd.command_id),
            );
        }
        result
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        let mut failure = None;

        for cancel in cmd.cancels {
            if let Err(e) = self.cancel_order(cancel) {
                failure = Some(e);
            }
        }

        match failure {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let mut state = self.session.state.lock();
        self.enqueue(Command::CancelAll(cmd.clone()))?;
        let superseded: Vec<ClientOrderId> = state
            .queued_submits
            .iter()
            .filter(|(_, order)| {
                order.instrument_id() == cmd.instrument_id
                    && cmd.order_side.is_none_or(|side| side == order.order_side())
            })
            .map(|(id, _)| *id)
            .collect();
        for client_id in superseded {
            if let Some(order) = state.queued_submits.remove(&client_id) {
                state.submitted.remove(client_id.as_str());
                self.session.emitter.emit_order_denied(
                    &order,
                    "Arcus queued submission canceled by cancel-all before dispatch",
                );
            }
        }
        Ok(())
    }

    fn query_account(&self, _cmd: QueryAccount) -> anyhow::Result<()> {
        self.enqueue(Command::Reconcile)
    }

    fn query_order(&self, _cmd: QueryOrder) -> anyhow::Result<()> {
        self.enqueue(Command::Reconcile)
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        if let Some(id) = cmd.venue_order_id {
            let record = self
                .session
                .http
                .order_status(
                    &self.session.address,
                    self.session.config.subaccount_id,
                    id.as_str(),
                )
                .await?;
            let state = &mut *self.session.state.lock();
            let committed = self.session.commit_order_records(state, vec![record])?;
            anyhow::ensure!(
                !state.replacements.contains_key(&id)
                    && !state.has_sent_modify_for_venue(id.as_str()),
                "Arcus order is in an unresolved replacement or modification transition"
            );
            let Some((_, report)) = committed.into_iter().next() else {
                return Ok(None);
            };
            Session::validate_public_order_report(state, &report)?;
            anyhow::ensure!(
                cmd.instrument_id
                    .is_none_or(|id| id == report.instrument_id),
                "Arcus queried order instrument mismatch"
            );
            anyhow::ensure!(
                cmd.client_order_id
                    .is_none_or(|id| Some(id) == report.client_order_id),
                "Arcus queried order client ID mismatch"
            );
            return Ok(Some(report));
        }
        let id = cmd
            .client_order_id
            .context("Arcus order query requires an order identifier")?;
        let report = self
            .session
            .orders(cmd.instrument_id, None, None)
            .await?
            .into_iter()
            .find(|report| report.client_order_id == Some(id));

        if let Some(report) = &report {
            let state = self.session.state.lock();
            Session::validate_public_order_report(&state, report)?;
        }
        Ok(report)
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let mut reports = self
            .session
            .orders(
                cmd.instrument_id,
                cmd.start.map(|t| t.as_u64() / 1_000),
                cmd.end.map(|t| t.as_u64() / 1_000),
            )
            .await?;

        {
            let state = self.session.state.lock();
            anyhow::ensure!(
                state.replacements.is_empty(),
                "Arcus replacement outcomes remain pending"
            );

            for report in &reports {
                Session::validate_public_order_report(&state, report)?;
            }
        }

        if cmd.open_only {
            reports.retain(|r| !is_terminal(r.order_status));
        }
        Ok(reports)
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        let mut reports: Vec<FillReport> = self
            .session
            .fills(
                cmd.instrument_id,
                cmd.start.map(|t| t.as_u64() / 1_000),
                cmd.end.map(|t| t.as_u64() / 1_000),
            )
            .await?
            .into_iter()
            .map(|(_, report)| report)
            .collect();

        if let Some(id) = cmd.venue_order_id {
            reports.retain(|r| r.venue_order_id == id);
        }

        {
            let state = self.session.state.lock();
            for report in &reports {
                anyhow::ensure!(
                    !state.has_pending_modify_or_replacement_for_instrument(report.instrument_id),
                    "Arcus pending modification requires operation reconciliation before public fill reporting"
                );
            }
        }
        Ok(reports)
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        self.session.positions(cmd.instrument_id).await
    }
}

fn merge_staged_record(staged: &mut HashMap<String, ArcusOrder>, incoming: ArcusOrder) {
    match staged.get(&incoming.order_id) {
        Some(existing)
            if existing
                .sequence_number
                .is_some_and(|old| incoming.sequence_number.is_none_or(|new| old >= new)) => {}
        _ => {
            staged.insert(incoming.order_id.clone(), incoming);
        }
    }
}

async fn dispatch_modify(
    session: &Session,
    client_id: ClientOrderId,
    generation: UUID4,
    market: &MarketContext,
) -> anyhow::Result<()> {
    let pending_to_send = {
        let mut state = session.state.lock();
        let Some(mut pending) = state
            .modifications
            .get(&client_id)
            .filter(|pending| pending.command.command_id == generation)
            .cloned()
        else {
            return Ok(());
        };

        let validation = (|| -> anyhow::Result<()> {
            anyhow::ensure!(
                session.ready(),
                "Arcus modification dispatch requires a healthy reconciled session"
            );
            let latest = state
                .order_records
                .get(&pending.request.order_id)
                .cloned()
                .context("Arcus modify target record disappeared")?;
            anyhow::ensure!(
                !is_modify_cancel(&latest)
                    && matches!(
                        order_status(latest.state.as_deref().unwrap_or(&latest.status))?,
                        OrderStatus::Accepted | OrderStatus::PartiallyFilled
                    ),
                "Arcus modify target is no longer resting"
            );
            anyhow::ensure!(
                latest.sequence_number.is_some(),
                "Arcus modify target lost its authoritative sequence"
            );
            anyhow::ensure!(
                latest.side == pending.request.side
                    && latest.time_in_force == Some(pending.request.time_in_force)
                    && latest.reduce_only == pending.request.reduce_only
                    && latest
                        .good_til_time
                        .as_ref()
                        .is_none_or(|expiry| expiry == &pending.request.good_til_time),
                "Arcus modify immutable attributes changed while queued"
            );

            if pending.command.quantity.is_none() {
                pending.request.quantity = latest.original_size;
            }

            if pending.command.price.is_none() {
                pending.request.price = latest.price;
            }
            pending.baseline_filled = pending.baseline_filled.max(
                latest
                    .filled_size
                    .unwrap_or(latest.original_size - latest.remaining_size),
            );
            anyhow::ensure!(
                pending.request.quantity > pending.baseline_filled,
                "Arcus modify total quantity is no longer above cumulative fills; use cancel"
            );
            pending.prior = latest;
            pending.request.client_time = Session::now().as_u64().to_string();
            crate::signing::modify_signing_payload(
                &pending.request,
                &market.market,
                pending.request.client_time.parse()?,
            )?;
            Ok(())
        })();

        if let Err(e) = validation {
            state.modifications.remove(&client_id);
            session.reject_modify(&pending, &e.to_string());
            session.sync_modify_uncertainty(&state);
            return Ok(());
        }

        pending.sent = true;
        state.modifications.insert(client_id, pending.clone());
        session.state_revision.fetch_add(2, Ordering::AcqRel);

        if pending.emit_pending {
            let mut event = OrderPendingUpdate::new(
                session.emitter.trader_id(),
                pending.command.strategy_id,
                pending.command.instrument_id,
                client_id,
                Some(session.config.account_id),
                UUID4::new(),
                Session::now(),
                Session::now(),
                false,
                Some(VenueOrderId::from(pending.request.order_id.as_str())),
            );
            event.causation_id = Some(pending.command.command_id);
            session
                .emitter
                .send_order_event(OrderEventAny::PendingUpdate(event));
        }

        pending.request
    };

    let result = session
        .http
        .modify_order(&pending_to_send, &market.market)
        .await;

    let mut state = session.state.lock();
    let venue_id = match state
        .modifications
        .get(&client_id)
        .filter(|current| current.command.command_id == generation)
    {
        Some(current) => VenueOrderId::from(current.request.order_id.as_str()),
        None => return Ok(()), // An earlier WS outcome already resolved this generation.
    };
    let is_replaced = state.replacements.contains_key(&venue_id);
    let Some(current) = state
        .modifications
        .get_mut(&client_id)
        .filter(|current| current.command.command_id == generation)
    else {
        return Ok(());
    };

    let mut cleared = false;

    match result {
        Ok(response) => {
            if response
                .order_id
                .as_deref()
                .is_some_and(|id| id != current.request.order_id)
            {
                current.uncertain = true;
                session.reconcile_notify.notify_one();
            } else if response.status == "REJECTED" {
                let reason = response
                    .rejection_reason
                    .as_deref()
                    .unwrap_or("Arcus modify was rejected");

                if !current.rejection_reported {
                    session.reject_modify(current, reason);
                    current.rejection_reported = true;
                }

                if modify_rejection_preserves_order(reason) && !is_replaced {
                    state.modifications.remove(&client_id);
                    cleared = true;
                } else {
                    current.uncertain = true;
                    session.reconcile_notify.notify_one();
                }
            } else if response.status != "ACK" {
                session.reconcile_notify.notify_one();
            }
        }
        Err(e) => {
            if let Some(reason) = definite_modify_error(&e) {
                session.reject_modify(current, &reason);
                state.modifications.remove(&client_id);
                cleared = true;
            } else {
                current.uncertain = true;
                session.reconcile_notify.notify_one();
                log::warn!("Arcus modify outcome requires reconciliation for {client_id}: {e}");
            }
        }
    }

    if cleared {
        let flushed_fills = state.take_ready_deferred_fills(market.instrument.id());
        session.flush_fills(&mut state, flushed_fills)?;
    }
    session.sync_modify_uncertainty(&state);
    Ok(())
}

fn definite_modify_error(error: &ArcusHttpError) -> Option<String> {
    match error {
        ArcusHttpError::Rejected { message, .. }
        | ArcusHttpError::Validation(message)
        | ArcusHttpError::Transport(message) => Some(message.clone()),
        ArcusHttpError::RateLimited {
            reason,
            retry_after_ms,
        } => Some(format!(
            "Arcus rate limited {reason}; retry after {retry_after_ms} ms"
        )),
        _ => None,
    }
}

async fn dispatch(session: &Session, command: Command) -> anyhow::Result<()> {
    match command {
        Command::Modify(client_id, generation, market, _) => {
            dispatch_modify(session, client_id, generation, &market).await
        }
        Command::Submit(order, mut request, market, market_quote_ts) => {
            {
                let mut state = session.state.lock();
                if state
                    .queued_submits
                    .remove(&order.client_order_id())
                    .is_none()
                {
                    return Ok(());
                }
                if !session.ready() {
                    state.submitted.remove(order.client_order_id().as_str());
                    session.emitter.emit_order_denied(
                        &order,
                        "Arcus private stream or reconciliation is unhealthy",
                    );
                    return Ok(());
                }
                if let Some(quote_ts) = market_quote_ts
                    && Session::now().as_u64().saturating_sub(quote_ts.as_u64()) > 5_000_000_000
                {
                    state.submitted.remove(order.client_order_id().as_str());
                    session.emitter.emit_order_denied(
                        &order,
                        "Arcus bounded market order quote became stale before dispatch",
                    );
                    return Ok(());
                }
                request.timestamp = Session::now().as_u64();
                request.good_til_time =
                    (request.timestamp / 1_000 + 33 * 86_400 * 1_000_000).to_string();
                state.submitted.insert(
                    order.client_order_id().to_string(),
                    SubmittedIntent {
                        request: request.clone(),
                        order_type: order.order_type(),
                    },
                );
                state.pending.insert(order.client_order_id());
            }
            session.emitter.emit_order_submitted(&order);

            match session.http.place_order(&request, &market.market).await {
                Ok(_) => {} // HTTP 202 is pending, never an accepted event
                Err(
                    ArcusHttpError::Rejected {
                        message: reason, ..
                    }
                    | ArcusHttpError::Validation(reason)
                    | ArcusHttpError::Transport(reason),
                ) => {
                    session
                        .state
                        .lock()
                        .pending
                        .remove(&order.client_order_id());
                    session.emitter.emit_order_rejected(
                        &order,
                        &reason,
                        Session::now(),
                        order.is_post_only(),
                    );
                }
                Err(ArcusHttpError::RateLimited {
                    retry_after_ms,
                    reason,
                }) => {
                    session
                        .state
                        .lock()
                        .pending
                        .remove(&order.client_order_id());
                    session.emitter.emit_order_rejected(
                        &order,
                        &format!("Arcus rate limited {reason}; retry after {retry_after_ms} ms"),
                        Session::now(),
                        false,
                    );
                }
                Err(e) => {
                    session.ready.store(false, Ordering::Release);
                    session.reconcile_notify.notify_one();
                    log::warn!("Arcus submit outcome requires reconciliation: {e}");
                }
            }
            Ok(())
        }
        Command::Cancel(cmd, mut request) => {
            if session
                .state
                .lock()
                .queued_cancels
                .remove(&cmd.command_id)
                .is_none()
            {
                return Ok(());
            }
            request.timestamp = Session::now().as_u64();

            if let Err(e) = session.http.cancel_order(&request).await {
                match e {
                    ArcusHttpError::Rejected { message, .. }
                    | ArcusHttpError::Validation(message)
                    | ArcusHttpError::Transport(message) => {
                        session.emitter.emit_order_cancel_rejected_event(
                            cmd.strategy_id,
                            cmd.instrument_id,
                            cmd.client_order_id,
                            cmd.venue_order_id,
                            &message,
                            Session::now(),
                            Some(cmd.command_id),
                        );
                    }
                    ArcusHttpError::RateLimited {
                        retry_after_ms,
                        reason,
                    } => {
                        session.emitter.emit_order_cancel_rejected_event(
                            cmd.strategy_id,
                            cmd.instrument_id,
                            cmd.client_order_id,
                            cmd.venue_order_id,
                            &format!(
                                "Arcus rate limited {reason}; retry after {retry_after_ms} ms"
                            ),
                            Session::now(),
                            Some(cmd.command_id),
                        );
                    }
                    other => {
                        session.ready.store(false, Ordering::Release);
                        log::warn!(
                            "Arcus cancel outcome requires reconciliation for {}: {other}",
                            cmd.client_order_id
                        );
                    }
                }
            }
            session.reconcile_notify.notify_one();
            Ok(())
        }
        Command::CancelAll(cmd) => {
            if cmd.order_side.is_none() {
                let context = session.context(cmd.instrument_id)?;

                match session
                    .http
                    .cancel_market(
                        &session.address,
                        session.config.subaccount_id,
                        context.market.market_id,
                    )
                    .await
                {
                    Ok(_) => {}
                    Err(e) => {
                        session.ready.store(false, Ordering::Release);
                        session.reconcile_notify.notify_one();
                        return Err(e.into());
                    }
                }
                session.reconcile_notify.notify_one();
                return Ok(());
            }
            // The venue-wide endpoint exceeds an instrument/side-scoped command's authority.
            // Query raw venue records so PENDING/ACK and MODIFY_CANCELED orders are still cancelled.
            let context = session.context(cmd.instrument_id)?;
            let records = session
                .http
                .orders(
                    &session.address,
                    session.config.subaccount_id,
                    Some(&context.market.market_display_name),
                    None,
                    None,
                )
                .await?;
            let mut canceled_ids = HashSet::new();
            for record in records {
                let raw_status = record.state.as_deref().unwrap_or(&record.status);
                let live_or_replacing = is_modify_cancel(&record)
                    || order_status(raw_status).is_ok_and(|status| !is_terminal(status));
                if !live_or_replacing
                    || cmd
                        .order_side
                        .is_some_and(|side| side != parse_order_side(record.side))
                    || !canceled_ids.insert(record.order_id.clone())
                {
                    continue;
                }
                let request = ArcusCancelRequest {
                    address: session.address.clone(),
                    account_index: session.config.subaccount_id,
                    market_id: context.market.market_id,
                    kind: "orderId".to_string(),
                    order_id: Some(record.order_id),
                    client_id: None,
                    timestamp: Session::now().as_u64(),
                };
                session.http.cancel_order(&request).await?;
            }
            session.reconcile_notify.notify_one();
            Ok(())
        }
        Command::Reconcile => {
            session.reconcile_notify.notify_one();
            Ok(())
        }
    }
}

fn order_status(status: &str) -> anyhow::Result<OrderStatus> {
    Ok(match status {
        "OPEN" | "PLACED" | "RESTING" => OrderStatus::Accepted,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" | "MARGIN_CANCELED" | "TPSL_CANCELED" => OrderStatus::Canceled,
        "LIQUIDATED" | "ADL" => OrderStatus::Filled,
        "PENDING"
        | "ACK"
        | "CANCEL_ACKNOWLEDGED"
        | "CANCEL_ALL_ACKNOWLEDGED"
        | "CANCEL_PENDING" => OrderStatus::Submitted,
        "REJECTED" => OrderStatus::Rejected,
        "EXPIRED" => OrderStatus::Expired,
        other => anyhow::bail!("Unknown or non-final Arcus order status {other}"),
    })
}

fn is_modify_cancel(record: &ArcusOrder) -> bool {
    record.cancel_reason.as_deref() == Some("MODIFY_CANCELED")
        && matches!(
            record.state.as_deref().unwrap_or(&record.status),
            "CANCELED" | "MARGIN_CANCELED"
        )
}

fn modify_rejection_preserves_order(reason: &str) -> bool {
    matches!(
        reason,
        "MODIFY_CHANGED_IMMUTABLE_FIELD"
            | "MODIFY_WOULD_CROSS_OUTSIDE_RTH_TRADING_BOUNDARY"
            | "MODIFY_TPSL_NOT_SUPPORTED"
    )
}

fn modify_rejection_cancels_order(reason: &str) -> bool {
    matches!(
        reason,
        "MODIFY_SIZE_ALREADY_FILLED"
            | "MODIFY_SUPERSEDED_BY_CANCEL"
            | "FILL_WILL_EXCEED_TRADING_BOUND"
    )
}

const fn is_terminal(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Filled | OrderStatus::Canceled | OrderStatus::Expired | OrderStatus::Rejected
    )
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc, sync::atomic::AtomicUsize};

    use axum::{
        Json, Router,
        extract::State,
        http::{HeaderMap, StatusCode},
        routing::{get, post},
    };
    use ed25519_dalek::{Signature, Verifier, VerifyingKey};
    use nautilus_common::{
        cache::Cache, live::runner::replace_exec_event_sender, messages::ExecutionEvent,
    };
    use nautilus_core::string::secret::SecretString;
    use nautilus_model::{
        events::OrderEventAny,
        identifiers::{StrategyId, TraderId},
        orders::OrderTestBuilder,
        types::Price,
    };
    use rstest::rstest;
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};

    use super::*;

    const ADDRESS: &str = "0x1111111111111111111111111111111111111111";

    fn market() -> ArcusMarket {
        serde_json::from_value(json!({
            "marketDisplayName":"BTC-USD", "marketId":1, "baseAsset":"BTC", "quoteAsset":"USD",
            "status":"ONLINE", "type":"PERPETUAL", "tickSize":"0.1", "stepSize":"0.001",
            "minOrderSize":"0.001", "maxOrderSize":"100", "minOrderNotional":"10",
            "oraclePrice":"50000", "markPrice":"50000", "initialMarginFraction":"0.1",
            "maintenanceMarginFraction":"0.05"
        }))
        .unwrap()
    }

    fn order(kind: OrderType) -> OrderAny {
        let mut builder = OrderTestBuilder::new(kind);
        builder
            .trader_id(TraderId::from("TESTER-001"))
            .strategy_id(StrategyId::from("S-001"))
            .instrument_id(InstrumentId::from("BTC-USD-PERP.ARCUS"))
            .client_order_id(ClientOrderId::from("ORDER-1"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("0.010"))
            .time_in_force(TimeInForce::Gtc);

        if kind == OrderType::Limit {
            builder.price(Price::from("50000.0"));
        }
        builder.build()
    }

    fn client(
        url: String,
    ) -> (
        ArcusExecutionClient,
        tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    ) {
        let (client, events, _) = client_with_cache(url);
        (client, events)
    }

    type TestCache = Rc<RefCell<Cache>>;

    fn client_with_cache(
        url: String,
    ) -> (
        ArcusExecutionClient,
        tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        TestCache,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        replace_exec_event_sender(tx);
        let cache = Rc::new(RefCell::new(Cache::default()));
        let config = ArcusExecutionClientConfig {
            address: Some(ADDRESS.into()),
            api_secret: Some(SecretString::from("07".repeat(32))),
            base_url_http: Some(url),
            ..Default::default()
        };
        let core = ExecutionClientCore::new(
            TraderId::from("TESTER-001"),
            ClientId::from("ARCUS"),
            Venue::from("ARCUS"),
            OmsType::Netting,
            config.account_id,
            AccountType::Margin,
            None,
            cache.clone(),
        );
        let mut client = ArcusExecutionClient::new(core, config).unwrap();
        client.start().unwrap();
        let market = market();
        let instrument = parse_instrument(&market, Session::now()).unwrap();
        client.session.markets.write().insert(
            instrument.id(),
            Arc::new(MarketContext { market, instrument }),
        );
        client.session.ready.store(true, Ordering::Release);
        client
            .session
            .stream_health
            .load()
            .store(true, Ordering::Release);
        (client, rx, cache)
    }

    #[rstest]
    #[case(true, TimeInForce::Gtc, false, ArcusTimeInForce::Alo)]
    #[case(false, TimeInForce::Fok, false, ArcusTimeInForce::Fok)]
    #[case(false, TimeInForce::Ioc, false, ArcusTimeInForce::Ioc)]
    #[case(false, TimeInForce::Gtc, true, ArcusTimeInForce::Gtt)]
    fn limit_execution_instructions_preserve_intent(
        #[case] post_only: bool,
        #[case] time_in_force: TimeInForce,
        #[case] reduce_only: bool,
        #[case] expected_tif: ArcusTimeInForce,
    ) {
        let (client, _) = client("http://127.0.0.1:1".into());
        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        builder
            .trader_id(TraderId::from("TESTER-001"))
            .strategy_id(StrategyId::from("S-001"))
            .instrument_id(InstrumentId::from("BTC-USD-PERP.ARCUS"))
            .client_order_id(ClientOrderId::from("FLAGS-1"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("0.010"))
            .price(Price::from("50000.0"))
            .time_in_force(time_in_force)
            .post_only(post_only)
            .reduce_only(reduce_only);
        let order = builder.build();
        let (request, context, _) = client.request(&order).unwrap();
        assert_eq!(request.time_in_force, expected_tif);
        assert_eq!(request.reduce_only, reduce_only);
        assert_eq!(request.order_type, ArcusOrderType::Limit);
        assert_eq!(request.quantity, dec!(0.010));
        assert_eq!(request.price, dec!(50000.0));
        crate::signing::order_signing_payload(&request, &context.market, request.timestamp)
            .unwrap();
    }

    #[rstest]
    #[case(OrderSide::Buy, dec!(50251.0))]
    #[case(OrderSide::Sell, dec!(49750.0))]
    fn market_ioc_requires_fresh_quote_after_valid_feed_status(
        #[case] side: OrderSide,
        #[case] expected_price: Decimal,
    ) {
        use nautilus_model::{
            data::{InstrumentStatus, QuoteTick},
            enums::MarketStatusAction,
        };

        let (client, _, cache) = client_with_cache("http://127.0.0.1:1".into());
        let id = InstrumentId::from("BTC-USD-PERP.ARCUS");
        let mut builder = OrderTestBuilder::new(OrderType::Market);
        builder
            .trader_id(TraderId::from("TESTER-001"))
            .strategy_id(StrategyId::from("S-001"))
            .instrument_id(id)
            .client_order_id(ClientOrderId::from("MARKET-1"))
            .side(side)
            .quantity(Quantity::from("0.010"))
            .time_in_force(TimeInForce::Ioc);
        let order = builder.build();
        assert!(client.request(&order).is_err());
        let now = Session::now();
        cache
            .borrow_mut()
            .add_quote(QuoteTick::new(
                id,
                Price::from("50000.0"),
                Price::from("50001.0"),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                now,
                now,
            ))
            .unwrap();
        // A quote alone cannot establish that the feed is currently usable.
        assert!(client.request(&order).is_err());
        cache
            .borrow_mut()
            .add_instrument_status(InstrumentStatus::new(
                id,
                MarketStatusAction::Trading,
                now,
                now,
                None,
                None,
                Some(true),
                Some(true),
                None,
            ))
            .unwrap();
        let (request, context, _) = client.request(&order).unwrap();
        assert_eq!(request.order_type, ArcusOrderType::Limit);
        assert_eq!(request.time_in_force, ArcusTimeInForce::Ioc);
        assert_eq!(request.price, expected_price);
        assert_eq!(
            request.order_side,
            if side == OrderSide::Buy {
                ArcusOrderSide::Buy
            } else {
                ArcusOrderSide::Sell
            }
        );
        crate::signing::order_signing_payload(&request, &context.market, request.timestamp)
            .unwrap();
        let later = UnixNanos::from(now.as_u64() + 1);
        cache
            .borrow_mut()
            .add_instrument_status(InstrumentStatus::new(
                id,
                MarketStatusAction::Trading,
                later,
                later,
                None,
                None,
                Some(true),
                Some(false),
                None,
            ))
            .unwrap();
        assert!(client.request(&order).is_err());
        cache
            .borrow_mut()
            .add_instrument_status(InstrumentStatus::new(
                id,
                MarketStatusAction::Trading,
                later,
                later,
                None,
                None,
                Some(true),
                Some(true),
                None,
            ))
            .unwrap();
        // A readiness recovery cannot revive a quote from before the recovery boundary.
        assert!(client.request(&order).is_err());
        cache
            .borrow_mut()
            .add_quote(QuoteTick::new(
                id,
                Price::from("50000.0"),
                Price::from("50001.0"),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                later,
                later,
            ))
            .unwrap();
        assert!(client.request(&order).is_ok());
        cache
            .borrow_mut()
            .add_instrument_status(InstrumentStatus::new(
                id,
                MarketStatusAction::Halt,
                later,
                later,
                None,
                None,
                Some(false),
                Some(true),
                None,
            ))
            .unwrap();
        assert!(client.request(&order).is_err());
    }

    #[derive(Clone)]
    struct MockState {
        requests: Arc<AtomicUsize>,
        status: StatusCode,
    }

    async fn place(
        State(state): State<MockState>,
        headers: HeaderMap,
        Json(value): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        state.requests.fetch_add(1, Ordering::AcqRel);
        let request: ArcusOrderRequest = serde_json::from_value(value).unwrap();
        let timestamp: u64 = headers["X-Timestamp"].to_str().unwrap().parse().unwrap();
        let public_key: [u8; 32] =
            nautilus_core::hex::decode(headers["X-API-Key"].to_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap();
        let signature = Signature::from_slice(
            &nautilus_core::hex::decode(headers["X-Signature"].to_str().unwrap()).unwrap(),
        )
        .unwrap();
        let payload =
            crate::signing::order_signing_payload(&request, &market(), timestamp).unwrap();
        VerifyingKey::from_bytes(&public_key)
            .unwrap()
            .verify(payload.as_bytes(), &signature)
            .unwrap();
        assert_eq!(request.time_in_force, ArcusTimeInForce::Gtt);
        assert_eq!(request.client_id.as_deref(), Some("ORDER-1"));
        assert!(Session::now().as_u64().saturating_sub(timestamp) < 10_000_000_000);

        if state.status == StatusCode::ACCEPTED {
            (
                state.status,
                Json(json!({"status":"ACK", "clientId":"ORDER-1"})),
            )
        } else {
            (state.status, Json(json!({"error":"Rejected by mock"})))
        }
    }

    async fn server(status: StatusCode) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let requests = Arc::new(AtomicUsize::new(0));
        let router = Router::new()
            .route("/v1/placeOrder", post(place))
            .route(
                "/v1/account",
                get(|| async {
                    Json(json!({
                        "address": ADDRESS, "accountIndex": 0,
                        "equity": "1000", "freeCollateral": "1000",
                        "netQuoteBalance": "1000", "netDeposits": "1000",
                        "positions": {}, "sequenceNumber": 1
                    }))
                }),
            )
            .route("/v1/orders", get(|| async { Json(json!({"orders": []})) }))
            .route(
                "/v1/openOrders",
                get(|| async { Json(json!({"orders": []})) }),
            )
            .route("/v1/fills", get(|| async { Json(json!({"fills": []})) }))
            .route(
                "/v1/positions",
                get(|| async { Json(json!({"positions": {}})) }),
            )
            .with_state(MockState {
                requests: Arc::clone(&requests),
                status,
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());

        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (url, requests, task)
    }

    #[tokio::test]
    async fn signed_submit_reaches_http_once_and_ack_is_not_accepted() {
        let (url, requests, server) = server(StatusCode::ACCEPTED).await;
        let (client, mut events) = client(url);
        let order = order(OrderType::Limit);
        let (mut request, market, _) = client.request(&order).unwrap();
        // Dispatch refreshes an old queued timestamp before signing and sending the intent.
        request.timestamp = 1;
        client
            .session
            .state
            .lock()
            .queued_submits
            .insert(order.client_order_id(), order.clone());
        dispatch(
            &client.session,
            Command::Submit(Box::new(order.clone()), request, market, None),
        )
        .await
        .unwrap();
        assert_eq!(requests.load(Ordering::Acquire), 1);
        assert!(
            client
                .session
                .state
                .lock()
                .pending
                .contains(&order.client_order_id())
        );
        assert!(client.session.ready());
        let mut submitted = 0;

        while let Ok(event) = events.try_recv() {
            if let ExecutionEvent::Order(event) = event {
                match event {
                    OrderEventAny::Submitted(_) => submitted += 1,
                    other => panic!("Unexpected terminal or accepted event: {other:?}"),
                }
            }
        }
        assert_eq!(submitted, 1);
        server.abort();
    }

    #[tokio::test]
    async fn unknown_submit_is_not_rejected_or_retried() {
        let (url, requests, server) = server(StatusCode::BAD_GATEWAY).await;
        let (client, mut events) = client(url);
        let order = order(OrderType::Limit);
        let (request, market, _) = client.request(&order).unwrap();
        client
            .session
            .state
            .lock()
            .queued_submits
            .insert(order.client_order_id(), order.clone());
        dispatch(
            &client.session,
            Command::Submit(Box::new(order.clone()), request, market, None),
        )
        .await
        .unwrap();
        assert_eq!(requests.load(Ordering::Acquire), 1);
        assert!(
            client
                .session
                .state
                .lock()
                .pending
                .contains(&order.client_order_id())
        );
        assert!(!client.session.ready());

        while let Ok(event) = events.try_recv() {
            assert!(!matches!(
                event,
                ExecutionEvent::Order(OrderEventAny::Rejected(_))
            ));
        }
        server.abort();
    }

    #[rstest]
    fn disconnected_stream_blocks_new_risk_before_queueing() {
        let (client, _) = client("http://127.0.0.1:1".into());
        client
            .session
            .stream_health
            .load()
            .store(false, Ordering::Release);
        assert!(client.request(&order(OrderType::Limit)).is_err());
    }

    #[tokio::test]
    async fn private_degraded_frame_clears_reconciled_readiness_until_reconciliation() {
        let (client, _) = client("http://127.0.0.1:1".into());
        assert!(client.session.ready());
        let epoch = client.session.current_epoch();
        client
            .session
            .message(
                epoch,
                json!({
                    "type": "degraded",
                    "channel": "orders",
                    "id": ADDRESS,
                    "accountIndex": 0,
                    "reason": "snapshot_stale"
                }),
            )
            .await
            .unwrap();
        assert!(!client.session.ready.load(Ordering::Acquire));
        assert!(!client.session.ready());
        // Even if the stream reports healthy again after channel re-ACK, trading stays closed
        // until reconciliation explicitly restores readiness.
        client
            .session
            .stream_health
            .load()
            .store(true, Ordering::Release);
        assert!(!client.session.ready());
    }

    #[rstest]
    fn pending_and_cancel_acknowledgements_are_not_terminal() {
        for status in ["ACK", "PENDING", "CANCEL_PENDING", "CANCEL_ACKNOWLEDGED"] {
            assert_eq!(order_status(status).unwrap(), OrderStatus::Submitted);
        }
        assert!(order_status("UNRECOGNIZED").is_err());
    }

    #[rstest]
    fn signed_short_position_preserves_negative_exposure() {
        let (client, _) = client("http://127.0.0.1:1".into());
        let position: ArcusPosition = serde_json::from_value(json!({
            "marketId":1,"marketDisplayName":"BTC-USD","side":"SHORT","size":"-0.125",
            "averageEntryPrice":"50000","marginMode":"CROSS","leverage":"2","marginUsed":"3125",
            "unrealizedPnl":"0","markPx":"50000"
        }))
        .unwrap();
        let context = client.session.context_for_market(1).unwrap();
        let report = client.session.position_report(&position, &context).unwrap();
        assert_eq!(report.position_side, PositionSide::Short);
        assert_eq!(report.signed_decimal_qty, dec!(-0.125));
        assert_eq!(report.quantity.as_decimal(), dec!(0.125));
    }

    #[tokio::test]
    async fn reconciliation_cursor_commits_only_complete_batches_and_queries_missing_old_open() {
        #[derive(Clone)]
        struct CursorState {
            queries: Arc<Mutex<Vec<HashMap<String, String>>>>,
            lookups: Arc<AtomicUsize>,
            open: Value,
            closed: Value,
        }
        let now = Session::now().as_u64() / 1_000;
        let open = json!({
            "orderId":"abc123","clientId":"OLD-1","accountIndex":0,
            "marketId":1,"marketDisplayName":"BTC-USD","side":"BUY","type":"LIMIT","status":"OPEN",
            "price":"50000.0","originalSize":"0.010","remainingSize":"0.010","timeInForce":"GTT",
            "createdAt":now-86_400_000_000_u64,"updatedAt":now-86_400_000_000_u64,"sequenceNumber":1
        });
        let mut closed = open.clone();
        closed["status"] = "CANCELED".into();
        closed["sequenceNumber"] = 2.into();
        closed["updatedAt"] = now.into();
        let state = CursorState {
            queries: Arc::new(Mutex::new(Vec::new())),
            lookups: Arc::new(AtomicUsize::new(0)),
            open,
            closed,
        };
        let router = Router::new()
            .route(
                "/v1/account",
                get(|| async {
                    Json(json!({
                        "address":ADDRESS,"accountIndex":0,"equity":"1000",
                        "freeCollateral":"1000","netQuoteBalance":"1000","netDeposits":"1000",
                        "positions":{},"sequenceNumber":1
                    }))
                }),
            )
            .route(
                "/v1/orders",
                get(
                    |State(state): State<CursorState>,
                     axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>| async move {
                        let mut queries = state.queries.lock();
                        let first = queries.is_empty();
                        queries.push(query);
                        Json(json!({"orders": if first { vec![state.open] } else { Vec::<Value>::new() }}))
                    },
                ),
            )
            .route(
                "/v1/openOrders",
                get(|State(state): State<CursorState>| async move {
                    let count = state.queries.lock().len();
                    Json(json!({"orders": if count == 1 { vec![state.open] } else { Vec::<Value>::new() }}))
                }),
            )
            .route(
                "/v1/order/abc123",
                get(|State(state): State<CursorState>| async move {
                    state.lookups.fetch_add(1, Ordering::AcqRel);
                    Json(state.closed)
                }),
            )
            .route("/v1/fills", get(|| async { Json(json!({"fills": []})) }))
            .route(
                "/v1/positions",
                get(|| async { Json(json!({"positions": {}})) }),
            )
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());

        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let (client, mut events) = client(url);
        // Revision 1 (odd) aborts before commit: neither order_cursor nor order_records mutate.
        client.session.state_revision.store(1, Ordering::Release);
        client.session.reconcile().await.unwrap();
        assert_eq!(client.session.order_cursor_us.load(Ordering::Acquire), 0);
        assert!(client.session.state.lock().order_records.is_empty());
        // Seed the prior open order so reconciliation #2 checks its absence from openOrders.
        let open_record: ArcusOrder = serde_json::from_value(state.open.clone()).unwrap();
        client
            .session
            .state
            .lock()
            .order_records
            .insert("abc123".to_owned(), open_record);
        client.session.state_revision.store(2, Ordering::Release);
        client.session.reconcile().await.unwrap();
        let cursor = client.session.order_cursor_us.load(Ordering::Acquire);
        assert!(cursor > 0);
        assert_eq!(state.lookups.load(Ordering::Acquire), 1);
        client.session.reconcile().await.unwrap();
        let queries = state.queries.lock();
        assert_eq!(queries.len(), 3);
        assert!(!queries[0].contains_key("from"));
        assert!(!queries[1].contains_key("from"));
        assert_eq!(
            queries[2]["from"],
            cursor.saturating_sub(FILL_OVERLAP_US).to_string()
        );
        assert!(queries.iter().all(|query| query.contains_key("to")));
        let mut closed_seen = false;

        while let Ok(event) = events.try_recv() {
            if let ExecutionEvent::Report(
                ExecutionReport::Order(order) | ExecutionReport::OrderWithFills(order, _),
            ) = event
                && order.venue_order_id == VenueOrderId::from("abc123")
            {
                assert_eq!(order.order_status, OrderStatus::Canceled);
                closed_seen = true;
            }
        }
        assert!(closed_seen);
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_trait_submit_fill_reconnect_compensation_and_cancel() {
        use futures_util::{SinkExt, StreamExt};
        use nautilus_common::{
            live::runner::replace_data_event_sender, messages::execution::SubmitOrder,
        };
        use nautilus_core::UUID4;
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        #[derive(Clone)]
        struct LiveState {
            orders: Arc<Mutex<Vec<Value>>>,
            fills: Arc<Mutex<Vec<Value>>>,
            frames: tokio::sync::broadcast::Sender<Value>,
            posts: Arc<AtomicUsize>,
            history_queries: Arc<Mutex<Vec<Option<String>>>>,
        }
        let (frames, _) = tokio::sync::broadcast::channel(32);
        let state = LiveState {
            orders: Arc::new(Mutex::new(Vec::new())),
            fills: Arc::new(Mutex::new(Vec::new())),
            frames,
            posts: Arc::new(AtomicUsize::new(0)),
            history_queries: Arc::new(Mutex::new(Vec::new())),
        };
        let router = Router::new()
            .route(
                "/v1/markets",
                get(|| async { Json(json!({"markets": [market()]})) }),
            )
            .route(
                "/v1/account",
                get(|| async {
                    Json(json!({
                        "address":ADDRESS,"accountIndex":0,"equity":"1000",
                        "freeCollateral":"1000","netQuoteBalance":"1000","netDeposits":"1000",
                        "positions":{},"sequenceNumber":1
                    }))
                }),
            )
            .route(
                "/v1/orders",
                get(
                    |State(state): State<LiveState>,
                     axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>| async move {
                        state.history_queries.lock().push(query.get("from").cloned());
                        let from = query.get("from").map(|value| value.parse::<u64>().unwrap());
                        let to = query.get("to").map(|value| value.parse::<u64>().unwrap());
                        let orders: Vec<_> = state
                            .orders
                            .lock()
                            .iter()
                            .filter(|order| {
                                let updated = order["updatedAt"].as_u64().unwrap();
                                from.is_none_or(|start| updated >= start)
                                    && to.is_none_or(|end| updated <= end)
                            })
                            .cloned()
                            .collect();
                        Json(json!({"orders": orders}))
                    },
                ),
            )
            .route(
                "/v1/openOrders",
                get(|State(state): State<LiveState>| async move {
                    let orders: Vec<_> = state
                        .orders
                        .lock()
                        .iter()
                        .filter(|order| {
                            !is_terminal(order_status(order["status"].as_str().unwrap()).unwrap())
                        })
                        .cloned()
                        .collect();
                    Json(json!({"orders": orders}))
                }),
            )
            .route(
                "/v1/fills",
                get(
                    |State(state): State<LiveState>,
                     axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>| async move {
                        assert!(
                            query
                                .get("from")
                                .is_none_or(|value| value.parse::<u64>().unwrap() >= 100_000_000_000_000)
                        );
                        Json(json!({"fills": state.fills.lock().clone()}))
                    },
                ),
            )
            .route(
                "/v1/positions",
                get(|| async { Json(json!({"positions": {}})) }),
            )
            .route(
                "/v1/placeOrder",
                post(|State(state): State<LiveState>, Json(value): Json<Value>| async move {
                    state.posts.fetch_add(1, Ordering::AcqRel);
                    let request: ArcusOrderRequest = serde_json::from_value(value).unwrap();
                    crate::signing::order_signing_payload(&request, &market(), request.timestamp)
                        .unwrap();
                    let record = json!({
                        "orderId":"abc123","clientId":request.client_id,"accountIndex":0,
                        "marketId":1,"marketDisplayName":"BTC-USD","side":"BUY","type":"LIMIT","status":"OPEN",
                        "price":request.price,"originalSize":request.quantity,"remainingSize":request.quantity,
                        "timeInForce":"GTT","createdAt":request.timestamp/1000,"updatedAt":request.timestamp/1000,"sequenceNumber":2
                    });
                    state.orders.lock().push(record.clone());
                    let _ = state.frames.send(json!({
                        "type":"channel_data","channel":"orders","id":ADDRESS,"accountIndex":0,"contents":record
                    }));
                    (
                        StatusCode::ACCEPTED,
                        Json(json!({"status":"ACK","orderId":"abc123","clientId":"ORDER-1"})),
                    )
                }),
            )
            .route(
                "/v1/cancelOrder",
                post(|State(state): State<LiveState>, Json(_): Json<Value>| async move {
                    let record = {
                        let mut orders = state.orders.lock();
                        orders[0]["status"] = "CANCELED".into();
                        orders[0]["sequenceNumber"] = 5.into();
                        orders[0]["updatedAt"] = (Session::now().as_u64() / 1000).into();
                        orders[0].clone()
                    };
                    let _ = state.frames.send(json!({
                        "type":"channel_data","channel":"orders","id":ADDRESS,"accountIndex":0,"contents":record
                    }));
                    (
                        StatusCode::ACCEPTED,
                        Json(json!({"status":"CANCEL_ACKNOWLEDGED","orderId":"abc123"})),
                    )
                }),
            )
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_url = format!("http://{}", listener.local_addr().unwrap());

        let http_task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_url = format!("ws://{}", listener.local_addr().unwrap());
        let ws_frames = state.frames.clone();
        let connections = Arc::new(AtomicUsize::new(0));
        let ws_connections = Arc::clone(&connections);

        let ws_task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = accept_async(socket).await.unwrap();
                ws_connections.fetch_add(1, Ordering::AcqRel);
                let mut inbox = ws_frames.subscribe();

                loop {
                    tokio::select! {
                        frame = inbox.recv() => {
                            let frame = frame.unwrap();
                            if frame["_close"] == true {
                                let _ = socket.close(None).await;
                                break;
                            }
                            if socket.send(Message::Text(frame.to_string().into())).await.is_err() {
                                break;
                            }
                        }
                        message = socket.next() => match message {
                            Some(Ok(Message::Text(text))) => {
                                let mut subscription: Value = serde_json::from_str(&text).unwrap();
                                subscription["type"] = "subscribed".into();
                                subscription["contents"] = json!({"isSnapshot": true});
                                if socket.send(Message::Text(subscription.to_string().into())).await.is_err() {
                                    break;
                                }
                            }
                            Some(Ok(Message::Ping(payload))) => {
                                if socket.send(Message::Pong(payload)).await.is_err() {
                                    break;
                                }
                            }
                            Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                            _ => {}
                        }
                    }
                }
            }
        });
        let cache = Rc::new(RefCell::new(Cache::default()));
        let config = ArcusExecutionClientConfig {
            address: Some(ADDRESS.into()),
            api_secret: Some(SecretString::from("07".repeat(32))),
            base_url_http: Some(http_url),
            base_url_ws: Some(ws_url),
            reconciliation_interval_secs: 60,
            ..Default::default()
        };
        let core = ExecutionClientCore::new(
            TraderId::from("TESTER-001"),
            ClientId::from("ARCUS"),
            Venue::from("ARCUS"),
            OmsType::Netting,
            config.account_id,
            AccountType::Margin,
            None,
            cache.clone(),
        );
        let (exec_tx, mut events) = tokio::sync::mpsc::unbounded_channel();
        replace_exec_event_sender(exec_tx);
        let (data_tx, mut data_rx) = tokio::sync::mpsc::unbounded_channel();
        replace_data_event_sender(data_tx);
        let mut client = ArcusExecutionClient::new(core, config).unwrap();
        client.start().unwrap();
        client.connect().await.unwrap();
        wait_ready(&client).await;

        while let Ok(DataEvent::Data(Data::Instrument(instrument))) = data_rx.try_recv() {
            cache.borrow_mut().add_instrument(*instrument).unwrap();
        }
        let order = order(OrderType::Limit);
        cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        client
            .submit_order(SubmitOrder::from_order(
                &order,
                order.trader_id(),
                None,
                None,
                UUID4::new(),
                Session::now(),
            ))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let ExecutionEvent::Report(
                    ExecutionReport::Order(report) | ExecutionReport::OrderWithFills(report, _),
                ) = events.recv().await.unwrap()
                    && report.order_status == OrderStatus::Accepted
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(state.posts.load(Ordering::Acquire), 1);
        let now = Session::now().as_u64() / 1000;
        let fill1 = json!({
            "tradeId":"FILL-1","orderId":"abc123","clientId":"ORDER-1","marketId":1,
            "marketDisplayName":"BTC-USD","side":"BUY","originalSize":"0.010","size":"0.003","price":"50000.0",
            "fee":"0.01","role":"TAKER","createdAt":now,"sequenceNumber":3
        });
        state.fills.lock().push(fill1.clone());
        state.orders.lock()[0]["remainingSize"] = "0.007".into();
        state.orders.lock()[0]["filledSize"] = "0.003".into();
        state.orders.lock()[0]["status"] = "PARTIALLY_FILLED".into();
        state.orders.lock()[0]["sequenceNumber"] = 3.into();
        state
            .frames
            .send(json!({
                "type":"channel_data","channel":"userFills","id":ADDRESS,"accountIndex":0,
                "contents":{"fills":[fill1.clone(), fill1]}
            }))
            .unwrap();
        let first = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let ExecutionEvent::Report(ExecutionReport::Fill(fill)) =
                    events.recv().await.unwrap()
                {
                    break fill;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(first.trade_id, TradeId::from("FILL-1"));
        assert_eq!(first.last_qty.as_decimal(), dec!(0.003));
        state.frames.send(json!({"_close": true})).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while client.session.stream_healthy() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!client.is_connected());
        assert!(client.request(&order).is_err());
        state.fills.lock().push(json!({
            "tradeId":"FILL-2","orderId":"abc123","clientId":"ORDER-1","marketId":1,
            "marketDisplayName":"BTC-USD","side":"BUY","originalSize":"0.010","size":"0.002","price":"50000.0",
            "fee":"0.02","role":"TAKER","createdAt":now+1,"sequenceNumber":4
        }));
        state.orders.lock()[0]["remainingSize"] = "0.005".into();
        state.orders.lock()[0]["filledSize"] = "0.005".into();
        state.orders.lock()[0]["sequenceNumber"] = 4.into();
        state.orders.lock()[0]["updatedAt"] = (now + 1).into();
        wait_ready(&client).await;
        assert!(connections.load(Ordering::Acquire) >= 2);
        let queries = state.history_queries.lock().clone();
        assert_eq!(queries.first(), Some(&None));
        assert!(queries.iter().skip(1).any(Option::is_some));
        let mut recovered = Vec::new();

        while let Ok(event) = events.try_recv() {
            match event {
                ExecutionEvent::Report(ExecutionReport::Fill(fill)) => {
                    recovered.push(fill.trade_id.to_string());
                }
                ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills)) => {
                    recovered.extend(fills.into_iter().map(|fill| fill.trade_id.to_string()));
                }
                _ => {}
            }
        }
        assert_eq!(recovered, vec!["FILL-2"]);
        client
            .cancel_order(CancelOrder::new(
                order.trader_id(),
                None,
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                Some(VenueOrderId::from("abc123")),
                UUID4::new(),
                Session::now(),
                None,
                None,
            ))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let ExecutionEvent::Report(
                    ExecutionReport::Order(report) | ExecutionReport::OrderWithFills(report, _),
                ) = events.recv().await.unwrap()
                    && report.order_status == OrderStatus::Canceled
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        client.disconnect().await.unwrap();
        client.stop().unwrap();
        client.stop().unwrap();
        http_task.abort();
        ws_task.abort();
    }

    async fn wait_ready(client: &ArcusExecutionClient) {
        tokio::time::timeout(Duration::from_secs(15), async {
            while !client.is_connected() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn cancel_all_invalidates_queued_submit_before_dispatch() {
        let (url, requests, server) = server(StatusCode::ACCEPTED).await;
        let (mut client, mut events, cache) = client_with_cache(url);
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let (cancel_tx, _cancel_rx) = tokio::sync::mpsc::channel(8);
        client.commands = Some(tx);
        client.cancels = Some(cancel_tx);

        let order = order(OrderType::Limit);
        cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        client
            .submit_order(SubmitOrder::from_order(
                &order,
                order.trader_id(),
                None,
                None,
                UUID4::new(),
                Session::now(),
            ))
            .unwrap();
        client
            .cancel_all_orders(CancelAllOrders::new(
                order.trader_id(),
                None,
                order.strategy_id(),
                order.instrument_id(),
                None,
                UUID4::new(),
                Session::now(),
                None,
                None,
            ))
            .unwrap();

        let mut denied = 0_usize;
        while let Ok(event) = events.try_recv() {
            if matches!(event, ExecutionEvent::Order(OrderEventAny::Denied(_))) {
                denied += 1;
            }
        }
        assert_eq!(denied, 1);

        // Even if the dispatcher later pops the superseded Submit, it sends zero HTTP requests.
        let queued = rx.try_recv().unwrap();
        dispatch(&client.session, queued).await.unwrap();
        assert_eq!(requests.load(Ordering::Acquire), 0);
        server.abort();
    }

    #[tokio::test]
    async fn ws_fill_does_not_advance_rest_fill_recovery_cursor() {
        let (client, mut events) = client("http://127.0.0.1:1".into());
        let epoch = client.session.current_epoch();
        let now_us = Session::now().as_u64() / 1_000;
        client
            .session
            .message(
                epoch,
                json!({
                    "type": "channel_data",
                    "channel": "userFills",
                    "id": ADDRESS,
                    "accountIndex": 0,
                    "contents": {
                        "fills": [{
                            "tradeId": "WS-FILL-1",
                            "orderId": "ord-ws-1",
                            "clientId": "CL-1",
                            "marketId": 1,
                            "marketDisplayName": "BTC-USD",
                            "side": "BUY",
                            "originalSize": "0.010",
                            "size": "0.005",
                            "price": "50000.0",
                            "fee": "0.01",
                            "role": "TAKER",
                            "createdAt": now_us,
                            "sequenceNumber": 10
                        }]
                    }
                }),
            )
            .await
            .unwrap();
        assert!(matches!(
            events.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::Fill(_))
        ));
        assert_eq!(client.session.fill_cursor_us.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn reconcile_replays_fills_chronologically_across_orders() {
        use axum::{Json, Router, routing::get};

        let app = Router::new()
            .route(
                "/v1/account",
                get(|| async {
                    Json(json!({
                        "address": ADDRESS, "accountIndex": 0, "equity": "10000",
                        "freeCollateral": "9000", "netQuoteBalance": "10000", "netDeposits": "10000",
                        "positions": {}, "sequenceNumber": 1, "spotPositions": {}
                    }))
                }),
            )
            .route(
                "/v1/orders",
                get(|| async {
                    Json(json!({
                        "orders": [
                            {
                                "orderId": "ord-3", "clientId": "CL-3", "accountIndex": 0,
                                "marketId": 1, "marketDisplayName": "BTC-USD", "side": "BUY",
                                "orderType": "LIMIT", "timeInForce": "GTT", "price": "50120.0",
                                "originalSize": "0.010", "remainingSize": "0", "filledSize": "0.010",
                                "status": "FILLED", "reduceOnly": false, "sequenceNumber": 3,
                                "createdAt": 3_000_000_u64, "updatedAt": 3_000_000_u64
                            },
                            {
                                "orderId": "ord-1", "clientId": "CL-1", "accountIndex": 0,
                                "marketId": 1, "marketDisplayName": "BTC-USD", "side": "BUY",
                                "orderType": "LIMIT", "timeInForce": "GTT", "price": "50100.0",
                                "originalSize": "0.010", "remainingSize": "0", "filledSize": "0.010",
                                "status": "FILLED", "reduceOnly": false, "sequenceNumber": 1,
                                "createdAt": 1_000_000_u64, "updatedAt": 1_000_000_u64
                            },
                            {
                                "orderId": "ord-2", "clientId": "CL-2", "accountIndex": 0,
                                "marketId": 1, "marketDisplayName": "BTC-USD", "side": "SELL",
                                "orderType": "LIMIT", "timeInForce": "GTT", "price": "50110.0",
                                "originalSize": "0.010", "remainingSize": "0", "filledSize": "0.010",
                                "status": "FILLED", "reduceOnly": false, "sequenceNumber": 2,
                                "createdAt": 2_000_000_u64, "updatedAt": 2_000_000_u64
                            }
                        ]
                    }))
                }),
            )
            .route("/v1/openOrders", get(|| async { Json(json!({"orders": []})) }))
            .route(
                "/v1/fills",
                get(|| async {
                    Json(json!({
                        "fills": [
                            {
                                "tradeId": "T-3", "orderId": "ord-3", "clientId": "CL-3",
                                "marketId": 1, "marketDisplayName": "BTC-USD", "side": "BUY",
                                "originalSize": "0.010", "size": "0.010", "price": "50120.0",
                                "fee": "0.01", "role": "TAKER", "createdAt": 3_000_000_u64,
                                "sequenceNumber": 30
                            },
                            {
                                "tradeId": "T-1", "orderId": "ord-1", "clientId": "CL-1",
                                "marketId": 1, "marketDisplayName": "BTC-USD", "side": "BUY",
                                "originalSize": "0.010", "size": "0.010", "price": "50100.0",
                                "fee": "0.01", "role": "TAKER", "createdAt": 1_000_000_u64,
                                "sequenceNumber": 10
                            },
                            {
                                "tradeId": "T-2", "orderId": "ord-2", "clientId": "CL-2",
                                "marketId": 1, "marketDisplayName": "BTC-USD", "side": "SELL",
                                "originalSize": "0.010", "size": "0.010", "price": "50110.0",
                                "fee": "0.01", "role": "TAKER", "createdAt": 2_000_000_u64,
                                "sequenceNumber": 20
                            }
                        ]
                    }))
                }),
            )
            .route("/v1/positions", get(|| async { Json(json!({"positions": {}})) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let (client, mut events) = client(format!("http://{addr}"));
        client.session.reconcile().await.unwrap();
        assert!(client.session.fill_cursor_us.load(Ordering::Acquire) > 0);

        let mut fill_ids = Vec::new();
        while let Ok(event) = events.try_recv() {
            if let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = event {
                fill_ids.push(fill.trade_id.to_string());
            }
        }
        assert_eq!(fill_ids, vec!["T-1", "T-2", "T-3"]);
        server.abort();
    }

    #[tokio::test]
    async fn private_degraded_invalidates_inflight_reconciliation() {
        use axum::{Json, Router, routing::get};

        let arrived = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let arrived_tx = Arc::clone(&arrived);
        let release_rx = Arc::clone(&release);
        let app = Router::new()
            .route(
                "/v1/account",
                get(move || {
                    let arrived = Arc::clone(&arrived_tx);
                    let release = Arc::clone(&release_rx);
                    async move {
                        arrived.notify_one();
                        release.notified().await;
                        Json(json!({
                            "address": ADDRESS, "accountIndex": 0, "equity": "10000",
                            "freeCollateral": "9000", "netQuoteBalance": "10000",
                            "netDeposits": "10000", "positions": {}, "sequenceNumber": 1,
                            "spotPositions": {}
                        }))
                    }
                }),
            )
            .route("/v1/orders", get(|| async { Json(json!({"orders": []})) }))
            .route(
                "/v1/openOrders",
                get(|| async { Json(json!({"orders": []})) }),
            )
            .route("/v1/fills", get(|| async { Json(json!({"fills": []})) }))
            .route(
                "/v1/positions",
                get(|| async { Json(json!({"positions": {}})) }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let (client, _events) = client(format!("http://{addr}"));
        let session = Arc::clone(&client.session);
        let reconcile_task = tokio::spawn(async move { session.reconcile().await });
        arrived.notified().await;

        let epoch = client.session.current_epoch();
        client
            .session
            .message(
                epoch,
                json!({
                    "type": "degraded",
                    "channel": "orders",
                    "id": ADDRESS,
                    "accountIndex": 0,
                    "reason": "stream_lag"
                }),
            )
            .await
            .unwrap();
        release.notify_one();
        reconcile_task.await.unwrap().unwrap();
        assert!(!client.session.ready.load(Ordering::Acquire));
        assert!(!client.session.ready());
        server.abort();
    }

    #[tokio::test]
    async fn pending_ack_orders_are_suppressed_from_engine_publication() {
        let (client, mut events) = client("http://127.0.0.1:1".into());
        let epoch = client.session.current_epoch();
        let now_us = Session::now().as_u64() / 1_000;
        client
            .session
            .message(
                epoch,
                json!({
                    "type": "channel_data",
                    "channel": "orders",
                    "id": ADDRESS,
                    "accountIndex": 0,
                    "contents": {
                        "orderId": "ord-pending-1",
                        "clientId": "ORDER-1",
                        "accountIndex": 0,
                        "marketId": 1,
                        "marketDisplayName": "BTC-USD",
                        "side": "BUY",
                        "orderType": "LIMIT",
                        "timeInForce": "GTT",
                        "price": "50000.0",
                        "originalSize": "0.010",
                        "remainingSize": "0.010",
                        "filledSize": "0",
                        "status": "PENDING",
                        "reduceOnly": false,
                        "sequenceNumber": 1,
                        "createdAt": now_us,
                        "updatedAt": now_us
                    }
                }),
            )
            .await
            .unwrap();
        assert!(events.try_recv().is_err());
        assert!(
            !client
                .session
                .state
                .lock()
                .order_records
                .contains_key("ord-pending-1")
        );
    }

    #[tokio::test]
    async fn stop_rejects_unsent_queued_submits_and_cancels() {
        let (mut client, mut events, cache) = client_with_cache("http://127.0.0.1:1".into());
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let (cancel_tx, _cancel_rx) = tokio::sync::mpsc::channel(8);
        client.commands = Some(tx);
        client.cancels = Some(cancel_tx);

        let order = order(OrderType::Limit);
        cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        client
            .submit_order(SubmitOrder::from_order(
                &order,
                order.trader_id(),
                None,
                None,
                UUID4::new(),
                Session::now(),
            ))
            .unwrap();
        let cancel_cmd = CancelOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            ClientOrderId::from("OTHER-ORDER"),
            Some(VenueOrderId::from("venue-999")),
            UUID4::new(),
            Session::now(),
            None,
            None,
        );
        client.cancel_order(cancel_cmd.clone()).unwrap();
        client.stop().unwrap();

        let mut saw_denied = false;
        let mut saw_cancel_rejected = false;
        while let Ok(event) = events.try_recv() {
            match event {
                ExecutionEvent::Order(OrderEventAny::Denied(e))
                    if e.client_order_id == order.client_order_id() =>
                {
                    saw_denied = true;
                }
                ExecutionEvent::Order(OrderEventAny::CancelRejected(e))
                    if e.client_order_id == cancel_cmd.client_order_id
                        && e.causation_id == Some(cancel_cmd.command_id) =>
                {
                    saw_cancel_rejected = true;
                }
                _ => {}
            }
        }
        assert!(saw_denied);
        assert!(saw_cancel_rejected);
        let state = client.session.state.lock();
        assert!(state.queued_submits.is_empty());
        assert!(state.queued_cancels.is_empty());
        assert!(
            !state
                .submitted
                .contains_key(order.client_order_id().as_str())
        );
    }

    #[tokio::test]
    async fn stale_bounded_market_quote_is_denied_at_dispatch() {
        let (url, requests, server) = server(StatusCode::ACCEPTED).await;
        let (client, mut events) = client(url);
        let order = order(OrderType::Limit);
        let (request, market, _) = client.request(&order).unwrap();
        client
            .session
            .state
            .lock()
            .queued_submits
            .insert(order.client_order_id(), order.clone());
        let stale_ts = UnixNanos::from(Session::now().as_u64().saturating_sub(6_000_000_000));
        dispatch(
            &client.session,
            Command::Submit(Box::new(order.clone()), request, market, Some(stale_ts)),
        )
        .await
        .unwrap();
        assert_eq!(requests.load(Ordering::Acquire), 0);
        assert!(matches!(
            events.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Denied(_))
        ));
        server.abort();
    }

    #[rstest]
    fn over_precision_fill_price_and_quantity_fail_closed() {
        let (client, _) = client("http://127.0.0.1:1".into());
        let bad_price: ArcusFill = serde_json::from_value(json!({
            "tradeId": "T-BAD-PX",
            "orderId": "ord-1",
            "clientId": "CL-1",
            "marketId": 1,
            "marketDisplayName": "BTC-USD",
            "side": "BUY",
            "originalSize": "0.010",
            "size": "0.005",
            "price": "50000.11",
            "fee": "0.01",
            "role": "TAKER",
            "createdAt": 1_790_000_000_000_000_u64
        }))
        .unwrap();
        assert!(client.session.fill_report(&bad_price).is_err());

        let bad_qty: ArcusFill = serde_json::from_value(json!({
            "tradeId": "T-BAD-QTY",
            "orderId": "ord-1",
            "clientId": "CL-1",
            "marketId": 1,
            "marketDisplayName": "BTC-USD",
            "side": "BUY",
            "originalSize": "0.010",
            "size": "0.0001",
            "price": "50000.0",
            "fee": "0.01",
            "role": "TAKER",
            "createdAt": 1_790_000_000_000_000_u64
        }))
        .unwrap();
        assert!(client.session.fill_report(&bad_qty).is_err());
    }

    #[tokio::test]
    async fn external_replacement_defers_instrument_fills_and_replays_chronologically() {
        let (client, mut events) = client("http://127.0.0.1:1".into());
        let epoch = client.session.current_epoch();
        let now_us = Session::now().as_u64() / 1_000;

        // External MODIFY_CANCELED enters state.replacements without a local PendingModify.
        client
            .session
            .message(
                epoch,
                json!({
                    "type": "channel_data",
                    "channel": "orders",
                    "id": ADDRESS,
                    "accountIndex": 0,
                    "contents": {
                        "orderId": "ext-ord-1",
                        "accountIndex": 0,
                        "marketId": 1,
                        "marketDisplayName": "BTC-USD",
                        "side": "BUY",
                        "orderType": "LIMIT",
                        "timeInForce": "GTT",
                        "price": "50000.0",
                        "originalSize": "0.010",
                        "remainingSize": "0.010",
                        "filledSize": "0",
                        "status": "OPEN",
                        "state": "CANCELED",
                        "cancelReason": "MODIFY_CANCELED",
                        "reduceOnly": false,
                        "sequenceNumber": 2,
                        "createdAt": now_us,
                        "updatedAt": now_us
                    }
                }),
            )
            .await
            .unwrap();
        assert!(events.try_recv().is_err());

        // An opening fill on the replacing order AND a later reduce-only closing fill on another
        // order for the same instrument arrive before the replacement is confirmed. Neither may
        // overtake the other.
        client
            .session
            .message(
                epoch,
                json!({
                    "type": "channel_data",
                    "channel": "userFills",
                    "id": ADDRESS,
                    "accountIndex": 0,
                    "contents": {
                        "fills": [
                            {
                                "tradeId": "CLOSE-LATER",
                                "orderId": "other-ord-2",
                                "marketId": 1,
                                "marketDisplayName": "BTC-USD",
                                "side": "SELL",
                                "originalSize": "0.015",
                                "size": "0.015",
                                "price": "50100.0",
                                "fee": "0.01",
                                "role": "TAKER",
                                "createdAt": now_us + 20,
                                "sequenceNumber": 5
                            },
                            {
                                "tradeId": "OPEN-EARLIER",
                                "orderId": "ext-ord-1",
                                "marketId": 1,
                                "marketDisplayName": "BTC-USD",
                                "side": "BUY",
                                "originalSize": "0.020",
                                "size": "0.015",
                                "price": "50000.0",
                                "fee": "0.01",
                                "role": "MAKER",
                                "createdAt": now_us + 10,
                                "sequenceNumber": 3
                            }
                        ]
                    }
                }),
            )
            .await
            .unwrap();
        assert!(events.try_recv().is_err());

        // Replacement confirmation clears state.replacements and replays both fills in strict
        // chronological order: OPEN-EARLIER first, then CLOSE-LATER.
        client
            .session
            .message(
                epoch,
                json!({
                    "type": "channel_data",
                    "channel": "orders",
                    "id": ADDRESS,
                    "accountIndex": 0,
                    "contents": {
                        "orderId": "ext-ord-1",
                        "accountIndex": 0,
                        "marketId": 1,
                        "marketDisplayName": "BTC-USD",
                        "side": "BUY",
                        "orderType": "LIMIT",
                        "timeInForce": "GTT",
                        "price": "50000.0",
                        "originalSize": "0.020",
                        "remainingSize": "0.005",
                        "filledSize": "0.015",
                        "status": "PARTIALLY_FILLED",
                        "reduceOnly": false,
                        "sequenceNumber": 4,
                        "createdAt": now_us,
                        "updatedAt": now_us + 15
                    }
                }),
            )
            .await
            .unwrap();

        let mut seen_fills = Vec::new();
        while let Ok(event) = events.try_recv() {
            if let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = event {
                seen_fills.push(fill.trade_id.to_string());
            }
        }
        assert_eq!(seen_fills, vec!["OPEN-EARLIER", "CLOSE-LATER"]);
    }

    #[tokio::test]
    async fn side_specific_cancel_all_cancels_pending_and_modify_canceled_orders() {
        use axum::{
            Json, Router,
            extract::State,
            routing::{get, post},
        };

        let canceled: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route(
                "/v1/orders",
                get(|| async {
                    Json(json!({
                        "orders": [
                            {
                                "orderId": "buy-pending", "accountIndex": 0, "marketId": 1,
                                "marketDisplayName": "BTC-USD", "side": "BUY", "orderType": "LIMIT",
                                "timeInForce": "GTT", "price": "50000.0", "originalSize": "0.010",
                                "remainingSize": "0.010", "filledSize": "0", "status": "PENDING",
                                "reduceOnly": false, "sequenceNumber": 1,
                                "createdAt": 1_000_000_u64, "updatedAt": 1_000_000_u64
                            },
                            {
                                "orderId": "buy-replacing", "accountIndex": 0, "marketId": 1,
                                "marketDisplayName": "BTC-USD", "side": "BUY", "orderType": "LIMIT",
                                "timeInForce": "GTT", "price": "50000.0", "originalSize": "0.010",
                                "remainingSize": "0.010", "filledSize": "0", "status": "OPEN",
                                "state": "CANCELED", "cancelReason": "MODIFY_CANCELED",
                                "reduceOnly": false, "sequenceNumber": 2,
                                "createdAt": 1_000_000_u64, "updatedAt": 1_000_000_u64
                            },
                            {
                                "orderId": "sell-open", "accountIndex": 0, "marketId": 1,
                                "marketDisplayName": "BTC-USD", "side": "SELL", "orderType": "LIMIT",
                                "timeInForce": "GTT", "price": "51000.0", "originalSize": "0.010",
                                "remainingSize": "0.010", "filledSize": "0", "status": "OPEN",
                                "reduceOnly": false, "sequenceNumber": 3,
                                "createdAt": 1_000_000_u64, "updatedAt": 1_000_000_u64
                            },
                            {
                                "orderId": "buy-filled", "accountIndex": 0, "marketId": 1,
                                "marketDisplayName": "BTC-USD", "side": "BUY", "orderType": "LIMIT",
                                "timeInForce": "GTT", "price": "50000.0", "originalSize": "0.010",
                                "remainingSize": "0", "filledSize": "0.010", "status": "FILLED",
                                "reduceOnly": false, "sequenceNumber": 4,
                                "createdAt": 1_000_000_u64, "updatedAt": 1_000_000_u64
                            }
                        ]
                    }))
                }),
            )
            .route(
                "/v1/cancelOrder",
                post(
                    |State(canceled): State<Arc<Mutex<Vec<String>>>>,
                     Json(body): Json<serde_json::Value>| async move {
                        canceled
                            .lock()
                            .push(body["orderId"].as_str().unwrap().to_owned());
                        Json(json!({"status": "ACK"}))
                    },
                ),
            )
            .with_state(Arc::clone(&canceled));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let (client, _events) = client(format!("http://{addr}"));
        let cmd = CancelAllOrders::new(
            TraderId::from("TESTER-001"),
            None,
            StrategyId::from("S-001"),
            InstrumentId::from("BTC-USD-PERP.ARCUS"),
            Some(OrderSide::Buy),
            UUID4::new(),
            Session::now(),
            None,
            None,
        );
        dispatch(&client.session, Command::CancelAll(cmd))
            .await
            .unwrap();
        let mut ids = canceled.lock().clone();
        ids.sort();
        assert_eq!(ids, vec!["buy-pending", "buy-replacing"]);
        server.abort();
    }
}
