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

//! Separate native authorities for bounded probes and explicitly configured continuous execution.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    io::Write,
    path::PathBuf,
    sync::{Arc, OnceLock},
};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{data::QuoteTick, identifiers::InstrumentId};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    http::{models::MarketInfo, orders::client_order_lookup_target},
    websocket::private::parse::DmsUpdateSummary,
};

#[path = "continuous.rs"]
mod continuous;

pub use continuous::OndoContinuousExecutionConfig;

/// The complete approved entry and cleanup envelope for one production run.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.adapters.ondo", from_py_object, frozen)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.ondo")
)]
pub struct OndoExecutionEnvelopeConfig {
    /// The sole permitted instrument.
    pub instrument_id: InstrumentId,
    /// The approved opening side.
    pub entry_side: String,
    /// The approved opening quantity ceiling.
    #[serde(deserialize_with = "deserialize_exact_decimal")]
    pub entry_max_quantity: Decimal,
    /// The directional opening limit price.
    #[serde(deserialize_with = "deserialize_exact_decimal")]
    pub entry_worst_price: Decimal,
    /// The approved opening notional ceiling.
    #[serde(deserialize_with = "deserialize_exact_decimal")]
    pub entry_max_notional_usd: Decimal,
    /// The side that closes the opening fill.
    pub close_side: String,
    /// The maximum closing quantity.
    #[serde(deserialize_with = "deserialize_exact_decimal")]
    pub close_max_quantity: Decimal,
    /// The directional closing limit price.
    #[serde(deserialize_with = "deserialize_exact_decimal")]
    pub close_worst_price: Decimal,
    /// The maximum number of closing attempts.
    pub max_close_attempts: u32,
    /// The order notional limit, at most USD 50.
    #[serde(deserialize_with = "deserialize_exact_decimal")]
    pub max_notional_per_order_usd: Decimal,
    /// The gross exposure limit, at most USD 100.
    #[serde(deserialize_with = "deserialize_exact_decimal")]
    pub max_gross_exposure_usd: Decimal,
    /// The approved minimum available margin, at least 25 USDC, without conversion.
    #[serde(deserialize_with = "deserialize_exact_decimal")]
    pub min_available_margin_usdc: Decimal,
    /// The total number of creates, at most three.
    pub max_orders: u32,
    /// The number of opening attempts, exactly one.
    pub max_new_risk_requests: u32,
    /// The shared create and own-cancel request count.
    pub max_app_requests: u32,
    /// The immutable opening deadline.
    pub entry_deadline_unix_nanos: u64,
    /// The immutable cleanup deadline.
    pub cleanup_deadline_unix_nanos: u64,
    /// Requires a verified whole-account flat start.
    pub require_flat_start: bool,
}

#[cfg(feature = "python")]
nautilus_core::impl_pyo3_config_getters!(OndoExecutionEnvelopeConfig {
    instrument_id: InstrumentId,
    entry_side: String,
    entry_max_quantity: Decimal,
    entry_worst_price: Decimal,
    entry_max_notional_usd: Decimal,
    close_side: String,
    close_max_quantity: Decimal,
    close_worst_price: Decimal,
    max_close_attempts: u32,
    max_notional_per_order_usd: Decimal,
    max_gross_exposure_usd: Decimal,
    min_available_margin_usdc: Decimal,
    max_orders: u32,
    max_new_risk_requests: u32,
    max_app_requests: u32,
    entry_deadline_unix_nanos: u64,
    cleanup_deadline_unix_nanos: u64,
    require_flat_start: bool,
});

fn deserialize_exact_decimal<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Decimal, D::Error> {
    let value = String::deserialize(deserializer)?;
    Decimal::from_str_exact(&value).map_err(serde::de::Error::custom)
}

impl OndoExecutionEnvelopeConfig {
    /// Validates exact limits and a maximum ten-minute run, without changing any value.
    ///
    /// # Errors
    ///
    /// Returns an error for missing, inconsistent, expired or excessive limits.
    pub fn validate(&self, now: u64) -> Result<(), String> {
        let fail = || Err("invalid or excessive production execution envelope".to_string());
        if !self.require_flat_start
            || !matches!(
                self.instrument_id.to_string().as_str(),
                "NVDA-USD-PERP.ONDO" | "BTC-USD-PERP.ONDO"
            )
            || crate::common::parse::instrument_id_to_market(&self.instrument_id).is_err()
            || !matches!(
                (self.entry_side.as_str(), self.close_side.as_str()),
                ("buy", "sell") | ("sell", "buy")
            )
            || self.min_available_margin_usdc < Decimal::from(25)
            || self.entry_max_quantity <= Decimal::ZERO
            || self.close_max_quantity <= Decimal::ZERO
            || self.close_max_quantity > self.entry_max_quantity
            || self.entry_worst_price <= Decimal::ZERO
            || self.close_worst_price <= Decimal::ZERO
            || self.entry_max_notional_usd < Decimal::from(10)
            || self.entry_max_notional_usd > Decimal::from(20)
            || self.max_notional_per_order_usd <= Decimal::ZERO
            || self.max_notional_per_order_usd > Decimal::from(50)
            || self.max_gross_exposure_usd <= Decimal::ZERO
            || self.max_gross_exposure_usd > Decimal::from(100)
            || self.entry_max_notional_usd > self.max_notional_per_order_usd
            || self.entry_max_notional_usd > self.max_gross_exposure_usd
            || !(1..=2).contains(&self.max_close_attempts)
            || !(2..=3).contains(&self.max_orders)
            || self.max_orders > 1 + self.max_close_attempts
            || self.max_new_risk_requests != 1
            || self.max_app_requests < self.max_orders
            || self.max_app_requests > 6
            || now >= self.entry_deadline_unix_nanos
            || self.entry_deadline_unix_nanos >= self.cleanup_deadline_unix_nanos
            || self.cleanup_deadline_unix_nanos.saturating_sub(now) > 600_000_000_000
        {
            return fail();
        }
        let Some(entry) = self.entry_max_quantity.checked_mul(self.entry_worst_price) else {
            return fail();
        };
        if entry > self.entry_max_notional_usd {
            return fail();
        }
        // An opening quantity the approved closing attempts cannot cover in full leaves a
        // position outside this envelope's cleanup plan, so the approval is refused before
        // any order instead of being discovered during an unwind. One order is reserved for
        // the entry, and every create shares the same request budget.
        let available_closes = self
            .max_close_attempts
            .min(self.max_orders.saturating_sub(1))
            .min(self.max_app_requests.saturating_sub(1));
        let Some(close_capacity) = self
            .close_max_quantity
            .checked_mul(Decimal::from(available_closes))
        else {
            return fail();
        };
        if self.entry_max_quantity > close_capacity {
            return fail();
        }
        // A closing order that cannot be sent at its own directional bound under the same
        // per-order and gross ceilings the send path enforces is not a cleanup plan either.
        let Some(close_notional) = self.close_max_quantity.checked_mul(self.close_worst_price)
        else {
            return fail();
        };
        if close_notional > self.max_notional_per_order_usd
            || close_notional > self.max_gross_exposure_usd
        {
            return fail();
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ProductionEvidence {
    pub ready: bool,
    pub identity_matched: bool,
    pub journal_healthy: bool,
    pub dms_verified: bool,
    pub reports_acked: bool,
    pub reduction_ready: bool,
    pub available_margin_usdc: Option<Decimal>,
    pub funding_accounted_usdc: Option<Decimal>,
    pub quotes: BTreeMap<InstrumentId, QuoteTick>,
    pub disconnected_quotes: BTreeSet<InstrumentId>,
    pub orders: BTreeMap<String, (Decimal, bool, Option<String>)>,
    pub unknown: usize,
}

type EvidenceReader = dyn Fn(bool) -> Result<ProductionEvidence, String> + Send + Sync;

/// Names every fail-closed condition production admission is currently missing.
///
/// The refusal stays one decision; this only says *which* of its conditions failed, so an
/// operator can tell a stale account read from a lapsed switch or an unreadable journal. The
/// labels are a fixed vocabulary and carry no value, so nothing account-shaped can travel in them.
#[must_use]
fn unverified_production_conditions(
    state: &ProductionState,
    evidence: &ProductionEvidence,
    now: u64,
) -> Vec<&'static str> {
    let mut unverified = Vec::new();
    if !state.identity_verified {
        unverified.push("identity");
    }
    if !evidence.ready {
        unverified.push("ready");
    }
    if !evidence.identity_matched {
        unverified.push("identity_matched");
    }
    if !evidence.journal_healthy {
        unverified.push("journal");
    }
    if !evidence.dms_verified {
        unverified.push("dms");
    }
    if !evidence.reports_acked {
        unverified.push("reports");
    }
    if evidence.unknown != 0 {
        unverified.push("unknown");
    }
    if state
        .dms_confirmed_deadline
        .is_none_or(|deadline| now >= deadline)
    {
        unverified.push("deadline");
    }
    unverified
}

/// Records work that invalidates an in-flight completion judgment.
fn note_activity(state: &mut ProductionState) {
    state.activity += 1;
    state.activity_at = get_atomic_clock_realtime().get_time_ns().as_u64();
    if state.started {
        state.snapshot = None;
    }
}

/// A native run authority whose constructor and mutation paths are crate-private.
///
/// Public HTTP constructors can receive this type, but cannot manufacture an authority.
pub struct ProductionAuthority {
    envelope: Option<OndoExecutionEnvelopeConfig>,
    continuous: Option<OndoContinuousExecutionConfig>,
    run_id: String,
    created_at: u64,
    evidence: OnceLock<Arc<EvidenceReader>>,
    state: Mutex<ProductionState>,
    journal_binding: PathBuf,
    continuous_journal_lock: Mutex<Option<std::fs::File>>,
    expected_identity: String,
    dms_timeout_nanos: u64,
}

impl fmt::Debug for ProductionAuthority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProductionAuthority")
            .finish_non_exhaustive()
    }
}

/// The work a cancelled prepared command still has to settle besides the production obligation.
///
/// The guard is the only authority on whether a signed request could exist, so the sink runs
/// only after [`ProductionAuthority::claim_cancelled_prepared`] has confirmed the send point was
/// never reached. A command that may have reached the venue keeps its association and its
/// uncertainty instead.
pub(crate) trait CancelledPreparedSink: Send + Sync {
    /// Reports the order terminal locally and drops the state a send would have needed.
    fn settle_cancelled(&self, client_order_id: &str);
}

/// The obligation one prepared command owes until its send outcome is decided.
///
/// The submission task moves this into its async block, so a task that is cancelled
/// before its first poll - or at any point before the send is authorized - still settles
/// the command instead of leaving a prepared context the completion judgment can never
/// satisfy. Once the guard has recorded the command as a create, the outcome is no longer
/// knowable from here and the obligation leaves it to the unknown/reconciliation path
/// rather than inventing a "not sent".
pub(crate) struct PreparedCommand {
    guard: Option<Arc<ProductionAuthority>>,
    client_order_id: String,
    sink: Option<Arc<dyn CancelledPreparedSink>>,
}

impl PreparedCommand {
    /// Creates the obligation for a command whose context `prepare` has already recorded.
    pub(crate) fn new(
        guard: Option<Arc<ProductionAuthority>>,
        client_order_id: String,
        sink: Option<Arc<dyn CancelledPreparedSink>>,
    ) -> Self {
        Self {
            guard,
            client_order_id,
            sink,
        }
    }
}

impl Drop for PreparedCommand {
    fn drop(&mut self) {
        let Some(guard) = &self.guard else {
            // Without a guard there is no authority that can prove the send point was never
            // reached, so the outcome stays with reconciliation.
            return;
        };
        if !guard.claim_cancelled_prepared(&self.client_order_id) {
            return;
        }
        if let Some(sink) = &self.sink {
            sink.settle_cancelled(&self.client_order_id);
        }
    }
}

/// Two bounded native account readings; no raw payload or account identifier is retained.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct CashflowBaseline {
    read_at: u64,
    wallet: Option<Decimal>,
    margin: Option<Decimal>,
    funding_total: Option<Decimal>,
    funding_accounted: Option<Decimal>,
}

impl CashflowBaseline {
    fn from_reading(
        reading: &crate::reconciliation::AccountReading,
        funding_accounted: Option<Decimal>,
    ) -> Option<Self> {
        let balance = reading.balance.as_ref()?;
        let read_at = reading.read_at.as_u64();
        (read_at != 0).then_some(Self {
            read_at,
            wallet: balance.wallet_balance,
            margin: balance.margin_balance,
            funding_total: balance.total_funding_payments,
            funding_accounted,
        })
    }

    fn project(
        &self,
        reading: &crate::reconciliation::AccountReading,
        funding_accounted: Option<Decimal>,
    ) -> Option<serde_json::Value> {
        let latest = Self::from_reading(reading, funding_accounted)?;
        if latest.read_at <= self.read_at {
            return None;
        }
        let difference = |before: Option<Decimal>, after: Option<Decimal>| {
            after.and_then(|after| before.and_then(|before| after.checked_sub(before)))
        };
        let funding_level = difference(self.funding_total, latest.funding_total);
        let funding_records = difference(self.funding_accounted, latest.funding_accounted);
        let funding_reconciled = funding_level.is_some() && funding_level == funding_records;
        Some(serde_json::json!({
            "source": "native-account-reconciliation",
            "settlement_currency": "USDC",
            "account_wide": true,
            "baseline_read_unix_nanos": self.read_at,
            "latest_read_unix_nanos": latest.read_at,
            "wallet_balance_change_usdc": difference(self.wallet, latest.wallet).map(|v|v.to_string()),
            "margin_balance_change_usdc": difference(self.margin, latest.margin).map(|v|v.to_string()),
            "funding_history_reconciled": funding_reconciled,
            "funding_payments_usdc": funding_records.filter(|_|funding_reconciled).map(|v|v.to_string()),
            "strategy_pnl_claimed": false,
        }))
    }
}

#[derive(Debug, Default)]
struct ProductionState {
    creates: BTreeMap<String, (Decimal, bool)>,
    requests: u32,
    closes: u32,
    entry: Option<String>,
    started: bool,
    frozen: bool,
    activity: u64,
    activity_at: u64,
    generation: u64,
    metadata: Option<(MarketInfo, u64)>,
    contexts: BTreeMap<String, (Vec<u8>, QuoteTick, Option<Decimal>)>,
    underlying_closed: Option<bool>,
    stopped: bool,
    snapshot: Option<serde_json::Value>,
    cashflow_baseline: Option<CashflowBaseline>,
    dms_confirmed_deadline: Option<u64>,
    dms_pending_sent: Option<u64>,
    release_started: bool,
    release_pending: bool,
    release_ack_observed: bool,
    release_acked: bool,
    dms_release: DmsReleaseDiagnostics,
    shutdown_trace: ShutdownTrace,
    known_zero: BTreeSet<String>,
    identity_verified: bool,
    continuous: continuous::ContinuousState,
}

/// Bounded diagnostics with fixed labels, never raw private frame fields.
#[derive(Debug, Default, Serialize)]
struct ShutdownTrace {
    shutdown_started_unix_nanos: Option<u64>,
    shutdown_budget_nanos: Option<u64>,
    shutdown_finished_unix_nanos: Option<u64>,
    checkpoint_finished_unix_nanos: Option<u64>,
    request_drain_finished_unix_nanos: Option<u64>,
    requests_drained: Option<bool>,
    stream_stop_started_unix_nanos: Option<u64>,
    stream_stop_finished_unix_nanos: Option<u64>,
    release_started_unix_nanos: Option<u64>,
    release_sent_unix_nanos: Option<u64>,
    release_ack_observed_unix_nanos: Option<u64>,
    text_frames_before_release: u64,
    text_frames_after_release: u64,
    dms_subscribed_after_release: u64,
    dms_unsubscribed_after_release: u64,
    other_unsubscribed_after_release: u64,
    unclassified_after_release: u64,
    last_frame_kind: Option<&'static str>,
    last_frame_unix_nanos: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
struct DmsReleaseDiagnostics {
    attempted: bool,
    frame_sent: bool,
    acknowledged: bool,
    outcome: &'static str,
    updates_before_release: u64,
    updates_after_release: u64,
    last_update_data_kind: &'static str,
    last_update_op: &'static str,
    last_update_timeout: &'static str,
    last_update_status: &'static str,
    last_update_enabled: &'static str,
}

impl Default for DmsReleaseDiagnostics {
    fn default() -> Self {
        Self {
            attempted: false,
            frame_sent: false,
            acknowledged: false,
            outcome: "not_attempted",
            updates_before_release: 0,
            updates_after_release: 0,
            last_update_data_kind: "missing",
            last_update_op: "missing",
            last_update_timeout: "missing",
            last_update_status: "missing",
            last_update_enabled: "missing",
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WireOrder {
    market: String,
    side: String,
    #[serde(rename = "type")]
    order_type: String,
    size: String,
    price: String,
    time_in_force: String,
    post_only: bool,
    reduce_only: bool,
    client_order_id: String,
}

impl ProductionAuthority {
    pub(crate) fn new(
        envelope: OndoExecutionEnvelopeConfig,
        run_id: String,
        identity: &str,
        journal: &str,
        dms_timeout_secs: u64,
    ) -> Result<Arc<Self>, String> {
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        envelope.validate(now)?;
        let journal_binding = PathBuf::from(format!("{journal}.production-run"));
        if let Some(parent) = journal_binding.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|_| "production journal directory cannot be created")?;
        }
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&journal_binding)
            .map_err(|_| "production journal is already bound or not writable; use readonly recovery and a new run path")?;
        let binding=serde_json::to_vec(&serde_json::json!({"run_id":run_id,"expected_venue_account_id":identity,"envelope":envelope})).map_err(|_| "production binding serialization failed")?;
        file.write_all(&binding)
            .and_then(|()| file.sync_all())
            .map_err(|_| "production journal binding could not be persisted")?;
        Ok(Arc::new(Self {
            envelope: Some(envelope),
            continuous: None,
            run_id,
            created_at: now,
            evidence: OnceLock::new(),
            state: Mutex::new(ProductionState::default()),
            journal_binding,
            continuous_journal_lock: Mutex::new(None),
            expected_identity: identity.to_string(),
            dms_timeout_nanos: dms_timeout_secs * 1_000_000_000,
        }))
    }

    pub(crate) fn bind(&self, reader: Arc<EvidenceReader>) -> Result<(), String> {
        self.evidence
            .set(reader)
            .map_err(|_| "production authority is already bound".to_string())
    }

    fn evidence(&self, checkpoint: bool) -> Result<ProductionEvidence, String> {
        (self
            .evidence
            .get()
            .ok_or("production runtime is not bound")?)(checkpoint)
    }

    pub(crate) fn envelope(&self) -> &OndoExecutionEnvelopeConfig {
        self.envelope
            .as_ref()
            .expect("probe envelope requested for continuous authority")
    }

    pub(crate) fn metadata(&self, info: Option<MarketInfo>, closed: Option<bool>, now: u64) {
        if self.is_continuous() {
            if let Some(info) = info {
                self.metadata_for(info.instrument_id(), Some(info), closed, now);
            } else {
                self.state.lock().continuous.metadata.clear();
            }
            return;
        }
        let mut state = self.state.lock();
        state.metadata = info.map(|i| (i, now));
        state.underlying_closed = closed;
    }

    pub(crate) fn prepare(
        &self,
        id: String,
        body: Vec<u8>,
        quote: Option<QuoteTick>,
        minimum: Option<Decimal>,
    ) -> Result<(), String> {
        if self.is_continuous() {
            return self.prepare_continuous(id, body, quote, minimum);
        }
        if minimum.is_some_and(|v| v <= Decimal::ZERO) {
            return Err("published minimum notional is invalid".into());
        }
        let quote = quote.ok_or("native quote is unavailable")?;
        if quote.instrument_id != self.envelope().instrument_id {
            return Err("quote instrument does not match approval".into());
        }
        let mut state = self.state.lock();
        if state.contexts.contains_key(&id)
            || state.contexts.len() >= self.envelope().max_orders as usize
        {
            return Err("duplicate or excessive production command".into());
        }
        state.contexts.insert(id, (body, quote, minimum));
        // The command is now local work this run owes the account: it invalidates any
        // completion judgment that began before it existed.
        note_activity(&mut state);
        Ok(())
    }

    pub(crate) fn verify_identity(&self, actual: Option<&str>) -> Result<(), String> {
        let matched = actual == Some(self.expected_identity.as_str());
        self.state.lock().identity_verified = matched;
        if matched {
            Ok(())
        } else {
            Err("production authenticated identity missing or mismatched".into())
        }
    }

    pub(crate) fn begin_dms_send(&self, sent_at: u64, renewal: bool) -> bool {
        let mut state = self.state.lock();
        if state.continuous.released
            || state.release_started
            || state.dms_pending_sent.is_some()
            || (renewal
                && state
                    .dms_confirmed_deadline
                    .is_none_or(|deadline| sent_at >= deadline))
        {
            return false;
        }
        state.dms_pending_sent = Some(sent_at);
        true
    }

    pub(crate) fn confirm_dms(&self, now: u64) -> bool {
        let mut state = self.state.lock();
        if state.continuous.released {
            return false;
        }
        let Some(sent) = state.dms_pending_sent.take() else {
            return false;
        };
        let Some(deadline) = sent.checked_add(self.dms_timeout_nanos) else {
            return false;
        };
        if now >= deadline {
            state.dms_confirmed_deadline = None;
            return false;
        }
        state.dms_confirmed_deadline = Some(deadline);
        true
    }

    pub(crate) fn invalidate(&self) {
        let mut state = self.state.lock();
        if !state.stopped {
            state.dms_confirmed_deadline = None;
            state.dms_pending_sent = None;
        }
        if state.release_pending && !state.release_acked {
            state.release_pending = false;
            state.release_ack_observed = false;
            state.dms_release.outcome = "no_connection";
        }
        if !state.frozen {
            state.snapshot = None;
        }
    }

    pub(crate) fn invalidate_snapshot(&self) {
        let mut state = self.state.lock();
        if !state.frozen {
            state.snapshot = None;
        }
    }

    pub(crate) fn activity(&self) {
        let mut state = self.state.lock();
        note_activity(&mut state);
    }

    pub(crate) fn definite_zero(&self, id: &str) {
        let mut state = self.state.lock();
        if state.continuous.released {
            return;
        }
        if self.is_continuous() && self.persist_continuous_zero(id).is_err() {
            state.frozen = true;
            state.snapshot = None;
            return;
        }
        state.known_zero.insert(id.to_string());
        if self.is_continuous() {
            state.contexts.remove(id);
        }
    }

    /// Claims the settlement of a prepared command whose submission task was cancelled or
    /// dropped before it could be sent.
    ///
    /// Returns `true` exactly once per command, and only while the guard has no create and no
    /// prior settlement for it: a command the guard already recorded may have reached the
    /// venue, so it is left to the unknown path rather than declared not sent. A cancellation
    /// during the shared budget wait is covered because `authorize_post` has not run yet; a
    /// cancellation after it is not, because the signed request may already be on its way.
    pub(crate) fn claim_cancelled_prepared(&self, id: &str) -> bool {
        let mut state = self.state.lock();
        if state.continuous.released
            || state.creates.contains_key(id)
            || state.known_zero.contains(id)
        {
            return false;
        }
        if self.is_continuous() && self.persist_continuous_zero(id).is_err() {
            state.frozen = true;
            return false;
        }
        state.known_zero.insert(id.to_string());
        if self.is_continuous() {
            state.contexts.remove(id);
        }
        true
    }
    pub(crate) fn owns(&self, id: &str) -> bool {
        self.state.lock().creates.contains_key(id)
    }

    pub(crate) fn activity_generation(&self) -> u64 {
        self.state.lock().activity
    }

    fn market_ready(
        &self,
        state: &ProductionState,
        now: u64,
    ) -> Result<(Decimal, Decimal), String> {
        let (info, at) = state
            .metadata
            .as_ref()
            .ok_or("missing production instrument metadata")?;
        if *at < self.created_at || now.saturating_sub(*at) > 65_000_000_000 || !info.is_tradable()
        {
            return Err("stale or disabled production instrument metadata".into());
        }
        let (tick, step) = info
            .try_increments()
            .map_err(|_| "invalid production instrument increments")?;
        let tick = tick.as_decimal();
        let step = step.as_decimal();
        for quantity in [
            self.envelope().entry_max_quantity,
            self.envelope().close_max_quantity,
        ] {
            if quantity % step != Decimal::ZERO {
                return Err("approved quantity is not on the venue step".into());
            }
        }
        for price in [
            self.envelope().entry_worst_price,
            self.envelope().close_worst_price,
        ] {
            if price % tick != Decimal::ZERO {
                return Err("approved price is not on the venue tick".into());
            }
        }
        if state.underlying_closed != Some(false) {
            return Err("underlying market hours are closed or unknown".into());
        }
        Ok((tick, step))
    }

    fn cleanup_minimum_feasible(
        &self,
        minimum: Option<Decimal>,
        tick: Decimal,
        step: Decimal,
    ) -> Result<(), String> {
        let Some(minimum) = minimum else {
            return Ok(());
        };
        let e = self.envelope();
        let overflow = || "production cleanup notional overflow".to_string();
        let notional = if e.close_side == "buy" {
            e.close_max_quantity
                .checked_mul(e.close_worst_price)
                .ok_or_else(overflow)?
        } else {
            // A sell approval has a price floor. One lot gives the finest notional grid
            // and can witness a legal close above that floor without increasing approval.
            let grid = step.checked_mul(tick).ok_or_else(overflow)?;
            let ticks = minimum.checked_div(grid).ok_or_else(overflow)?.ceil();
            let price = ticks.checked_mul(tick).ok_or_else(overflow)?;
            step.checked_mul(price.max(e.close_worst_price))
                .ok_or_else(overflow)?
        };
        if notional < minimum
            || notional > e.max_notional_per_order_usd
            || notional > e.max_gross_exposure_usd
        {
            return Err("published minimum notional leaves no approved production close".into());
        }
        Ok(())
    }

    pub(crate) fn authorize_post(&self, target: &str, body: &[u8]) -> Result<(), String> {
        if self.is_continuous() {
            return self.authorize_continuous_post(target, body);
        }
        if target != "/v1/perps/orders" {
            return Err("production supports one limit IOC create only".into());
        }
        let order: WireOrder =
            serde_json::from_slice(body).map_err(|_| "invalid production create body")?;
        let quantity = Decimal::from_str_exact(&order.size)
            .map_err(|_| "invalid exact production quantity")?;
        let price =
            Decimal::from_str_exact(&order.price).map_err(|_| "invalid exact production price")?;
        let instrument = crate::common::parse::market_to_instrument_id(&order.market)
            .map_err(|_| "invalid production market")?;
        let mut state = self.state.lock();
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let (tick, step) = self.market_ready(&state, now)?;
        let (expected, quote, minimum) = state
            .contexts
            .get(&order.client_order_id)
            .ok_or("no native command context for this body")?;
        if expected.as_slice() != body {
            return Err("serialized command differs from native prepared context".into());
        }
        if quote.ts_init.as_u64() < self.created_at {
            return Err("production native quote predates this run".into());
        }
        if quote.ts_init.as_u64() > now {
            return Err("production native quote timestamp is in the future".into());
        }
        if now.saturating_sub(quote.ts_init.as_u64()) > 2_000_000_000 {
            return Err("production native quote exceeds the two-second age limit".into());
        }
        if quote.bid_price.as_decimal() <= Decimal::ZERO || quote.ask_price < quote.bid_price {
            return Err("production native quote prices are invalid".into());
        }
        if quote.bid_size.as_decimal() <= Decimal::ZERO
            || quote.ask_size.as_decimal() <= Decimal::ZERO
        {
            return Err("production native quote sizes are empty".into());
        }
        let minimum = *minimum;
        let e = self.envelope();
        if state.frozen
            || state.stopped
            || !state.started
            || instrument != e.instrument_id
            || order.order_type != "limit"
            || order.time_in_force != "IOC"
            || order.post_only
            || quantity <= Decimal::ZERO
            || price <= Decimal::ZERO
            || quantity % step != Decimal::ZERO
            || price % tick != Decimal::ZERO
            || state.creates.contains_key(&order.client_order_id)
            || state.creates.len() >= e.max_orders as usize
            || state.requests >= e.max_app_requests
            || now >= e.cleanup_deadline_unix_nanos
        {
            return Err("production create outside immutable envelope".into());
        }
        let notional = quantity
            .checked_mul(price)
            .ok_or("production notional overflow")?;
        if (!order.reduce_only && minimum.is_some_and(|v| notional < v))
            || notional > e.max_notional_per_order_usd
            || notional > e.max_gross_exposure_usd
        {
            return Err("production hard notional ceiling exceeded".into());
        }
        if !order.reduce_only {
            self.cleanup_minimum_feasible(minimum, tick, step)?;
        }
        let evidence = self.evidence(false)?;
        let unverified = unverified_production_conditions(&state, &evidence, now);
        if !unverified.is_empty() {
            return Err(format!(
                "production native readiness, identity, journal or protection is unverified: {}",
                unverified.join(",")
            ));
        }
        let (side, worst) = if order.reduce_only {
            (&e.close_side, e.close_worst_price)
        } else {
            (&e.entry_side, e.entry_worst_price)
        };
        if order.side != *side
            || (side == "buy" && price > worst)
            || (side == "sell" && price < worst)
        {
            return Err("production side or directional price exceeds approval".into());
        }
        if order.reduce_only {
            if state.closes >= e.max_close_attempts || quantity > e.close_max_quantity {
                return Err("production close attempt limit".into());
            }
            let entry = state
                .entry
                .as_ref()
                .ok_or("production has no own opening order")?;
            let (filled, settled, _) = evidence
                .orders
                .get(entry)
                .ok_or("opening fill is unknown")?;
            if !settled {
                return Err("opening order has not settled".into());
            }
            let mut consumed = Decimal::ZERO;
            for (id, (reserved, closing)) in &state.creates {
                if !closing {
                    continue;
                }
                if state.known_zero.contains(id) {
                    continue;
                }
                consumed += match evidence.orders.get(id) {
                    Some((filled, true, _)) => *filled,
                    _ => *reserved,
                };
            }
            if consumed + quantity > *filled {
                return Err("production close exceeds confirmed own residual".into());
            }
        } else if state.entry.is_some()
            || now >= e.entry_deadline_unix_nanos
            || quantity > e.entry_max_quantity
            || notional > e.entry_max_notional_usd
            || evidence
                .available_margin_usdc
                .is_none_or(|v| v < e.min_available_margin_usdc)
        {
            return Err("production opening exceeds approval or margin".into());
        }
        // The tracked command must be durable before any signed byte can leave this process
        let persisted = self.evidence(true)?;
        if !persisted.journal_healthy {
            return Err("production pre-send journal checkpoint failed".into());
        }
        let reservation=serde_json::to_vec(&serde_json::json!({"client_order_id":order.client_order_id,"size":order.size,"price":order.price,"reduce_only":order.reduce_only})).map_err(|_| "production reservation serialization failed")?;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.journal_binding)
            .map_err(|_| "production reservation journal unavailable")?;
        file.write_all(b"\n")
            .and_then(|()| file.write_all(&reservation))
            .and_then(|()| file.sync_all())
            .map_err(|_| "production reservation journal write failed")?;
        let send_now = get_atomic_clock_realtime().get_time_ns().as_u64();
        if send_now >= e.cleanup_deadline_unix_nanos
            || (!order.reduce_only && send_now >= e.entry_deadline_unix_nanos)
            || send_now.saturating_sub(quote.ts_init.as_u64()) > 2_000_000_000
            || state
                .dms_confirmed_deadline
                .is_none_or(|deadline| send_now >= deadline)
            || !self.evidence(false)?.ready
        {
            return Err("production admission expired during durable reservation".into());
        }
        state.requests += 1;
        if order.reduce_only {
            state.closes += 1;
        } else {
            state.entry = Some(order.client_order_id.clone());
        }
        state
            .creates
            .insert(order.client_order_id, (quantity, order.reduce_only));
        state.activity += 1;
        state.activity_at = now;
        state.snapshot = None;
        Ok(())
    }

    pub(crate) fn authorize_delete(&self, target: &str) -> Result<(), String> {
        if self.is_continuous() {
            return self.authorize_continuous_delete(target);
        }
        let mut state = self.state.lock();
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        if now >= self.envelope().cleanup_deadline_unix_nanos
            || state.requests >= self.envelope().max_app_requests
        {
            return Err("production cancellation budget or deadline exhausted".into());
        }
        let evidence = self.evidence(false)?;
        let owned = state.creates.keys().any(|id| {
            client_order_lookup_target(id).as_str() == target
                || evidence
                    .orders
                    .get(id)
                    .and_then(|(_, _, venue)| venue.as_ref())
                    .is_some_and(|venue| {
                        crate::http::orders::order_lookup_target(venue).as_str() == target
                    })
        });
        if !owned {
            return Err("production cancel target is not owned by this run".into());
        }
        state.requests += 1;
        state.activity += 1;
        state.activity_at = now;
        state.snapshot = None;
        Ok(())
    }

    pub(crate) fn reconcile(
        &self,
        reading: &crate::reconciliation::AccountReading,
        clean: bool,
        generation: u64,
    ) {
        if self.is_continuous() {
            self.reconcile_continuous(reading, clean, generation);
            return;
        }
        let mut state = self.state.lock();
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let Ok(evidence) = self.evidence(false) else {
            state.snapshot = None;
            return;
        };
        let foreign = reading
            .orders
            .iter()
            .filter(|o| {
                !o.status.is_terminal()
                    && !o
                        .client_order_id
                        .as_ref()
                        .is_some_and(|id| state.creates.contains_key(id))
            })
            .count();
        let own = reading
            .orders
            .iter()
            .filter(|o| {
                !o.status.is_terminal()
                    && o.client_order_id
                        .as_ref()
                        .is_some_and(|id| state.creates.contains_key(id))
            })
            .count();
        let all_flat = reading.positions.iter().all(|p| p.signed == Decimal::ZERO);
        let position = reading
            .positions
            .iter()
            .filter(|p| p.instrument_id == Some(self.envelope().instrument_id))
            .map(|p| p.signed)
            .sum::<Decimal>();
        let metadata_fresh = self.market_ready(&state, now).is_ok();

        if !state.started {
            if state
                .dms_confirmed_deadline
                .is_none_or(|deadline| now >= deadline)
                || !state.identity_verified
                || !clean
                || !all_flat
                || foreign != 0
                || own != 0
                || !evidence.ready
                || !evidence.identity_matched
                || !evidence.journal_healthy
                || evidence
                    .available_margin_usdc
                    .is_none_or(|v| v < self.envelope().min_available_margin_usdc)
                || !evidence.dms_verified
                || !evidence.reports_acked
                || !metadata_fresh
            {
                return;
            }
            state.cashflow_baseline =
                CashflowBaseline::from_reading(reading, evidence.funding_accounted_usdc);
            state.started = true;
            state.generation += 1;
            state.snapshot = Some(
                serde_json::json!({"run_id":self.run_id,"phase":"start","generation":state.generation,"snapshot_unix_nanos":now,"identity_match":"matched","account_flat":true,"coverage_complete":true,"foreign_open_orders":0,"own_open_orders":0,"native_ready":true,"metadata_fresh":true,"trading_enabled":true,"underlying_market_closed":false,"dms_verified":true,"available_margin_usdc":evidence.available_margin_usdc.map(|v|v.to_string()),"minimum_notional_usd":null,"minimum_notional_policy":"enforce_if_published"}),
            );
        } else if (state.stopped || !state.contexts.is_empty())
            && generation == state.activity
            && clean
            && position == Decimal::ZERO
            && all_flat
            && foreign == 0
            && own == 0
            && evidence.unknown == 0
            && state.contexts.keys().all(|id| {
                state.known_zero.contains(id)
                    || (state.creates.contains_key(id)
                        && evidence
                            .orders
                            .get(id)
                            .is_some_and(|(_, settled, _)| *settled))
            })
        {
            state.frozen = true;
            state.generation += 1;
            state.snapshot = Some(
                serde_json::json!({"run_id":self.run_id,"phase":"reconciled","generation":state.generation,"snapshot_unix_nanos":now,"latest_activity_generation":state.activity,"latest_activity_unix_nanos":state.activity_at,"reconciled_activity_generation":state.activity,"reconciliation_unix_nanos":now,"complete":true,"snapshot_fresh":true,"instrument_id":self.envelope().instrument_id.to_string(),"position_qty":position.to_string(),"reconciled_flat":true,"own_open_orders":0,"foreign_open_orders":0,"unknown_submissions":0,"late_fills":0,"execution_cost":null}),
            );
            let cashflows = state
                .cashflow_baseline
                .as_ref()
                .and_then(|baseline| baseline.project(reading, evidence.funding_accounted_usdc));
            if let Some(snapshot) = state.snapshot.as_mut() {
                snapshot["account_cashflows"] = cashflows.unwrap_or(serde_json::Value::Null);
            }
        }
    }

    pub(crate) fn verify_dms_reading(
        &self,
        reading: &crate::reconciliation::AccountReading,
    ) -> Result<(), String> {
        if self.is_continuous() {
            return self.verify_continuous_dms_reading(reading);
        }
        let state = self.state.lock();
        if reading.orders.iter().any(|o| {
            !o.status.is_terminal()
                && !o
                    .client_order_id
                    .as_ref()
                    .is_some_and(|id| state.creates.contains_key(id))
        }) {
            return Err("production DMS found foreign open orders".into());
        }
        if state.entry.is_none() {
            if self.entry_remaining().is_zero() {
                return Err("production opening deadline expired before DMS arm".into());
            }
            if reading.positions.iter().any(|p| p.signed != Decimal::ZERO) {
                return Err("production initial account is occupied".into());
            }
        } else {
            if reading.positions.iter().any(|p| {
                p.signed != Decimal::ZERO && p.instrument_id != Some(self.envelope().instrument_id)
            }) {
                return Err("production DMS found a foreign position".into());
            }
            let evidence = self.evidence(false)?;
            let mut own = Decimal::ZERO;
            for (id, (_, closing)) in &state.creates {
                let (filled, _, _) = evidence
                    .orders
                    .get(id)
                    .ok_or("production own order quantity is unknown")?;
                own += if *closing { -*filled } else { *filled };
            }
            if self.envelope().entry_side == "sell" {
                own = -own;
            }
            let venue = reading.positions.iter().map(|p| p.signed).sum::<Decimal>();
            if venue != own {
                return Err("production DMS position differs from own confirmed fills".into());
            }
        }
        Ok(())
    }

    pub(crate) fn snapshot(&self) -> Option<serde_json::Value> {
        let state = self.state.lock();
        let mut snapshot = state.snapshot.clone()?;
        if let Some(object) = snapshot.as_object_mut() {
            object.insert("dms_release".to_string(), Self::release_diagnostics(&state));
        }
        Some(snapshot)
    }
    /// Safe diagnostics survive a missing account proof and cannot establish readiness.
    pub(crate) fn shutdown_diagnostics(&self) -> serde_json::Value {
        Self::release_diagnostics(&self.state.lock())
    }

    fn release_diagnostics(state: &ProductionState) -> serde_json::Value {
        let release = state.dms_release;
        serde_json::json!({
            "trace": state.shutdown_trace,
            "attempted": release.attempted,
            "frame_sent": release.frame_sent,
            "acknowledged": release.acknowledged,
            "outcome": release.outcome,
            "updates_before_release": release.updates_before_release,
            "updates_after_release": release.updates_after_release,
            "last_update_data_kind": release.last_update_data_kind,
            "last_update_op": release.last_update_op,
            "last_update_timeout": release.last_update_timeout,
            "last_update_status": release.last_update_status,
            "last_update_enabled": release.last_update_enabled,
        })
    }

    /// Returns whether the owned asynchronous shutdown has begun.
    pub(crate) fn shutdown_started(&self) -> bool {
        self.state
            .lock()
            .shutdown_trace
            .shutdown_started_unix_nanos
            .is_some()
    }

    pub(crate) fn stop_creates(&self) {
        let mut state = self.state.lock();
        if !state.stopped && !state.frozen {
            state.activity += 1;
            state.activity_at = get_atomic_clock_realtime().get_time_ns().as_u64();
            state.snapshot = None;
        }
        state.stopped = true;
    }

    pub(crate) fn expire(&self) {
        let mut state = self.state.lock();
        state.stopped = true;
        state.dms_confirmed_deadline = None;
        state.dms_pending_sent = None;
        state.release_pending = false;
        state.release_ack_observed = false;
        if state.dms_release.attempted
            && !state.dms_release.acknowledged
            && matches!(state.dms_release.outcome, "checking" | "awaiting_ack")
        {
            state.dms_release.outcome = "shutdown_timeout";
        }
        if let Some(snapshot) = state.snapshot.as_mut() {
            if snapshot["phase"] == "start" {
                state.snapshot = None;
            } else {
                snapshot["shutdown_status"] = serde_json::json!("uncertain");
            }
        }
    }
    pub(crate) fn entry_remaining(&self) -> std::time::Duration {
        if self.is_continuous() {
            return std::time::Duration::from_nanos(
                self.created_at
                    .saturating_add(60_000_000_000)
                    .saturating_sub(get_atomic_clock_realtime().get_time_ns().as_u64()),
            );
        }
        std::time::Duration::from_nanos(
            self.envelope()
                .entry_deadline_unix_nanos
                .saturating_sub(get_atomic_clock_realtime().get_time_ns().as_u64()),
        )
    }

    /// Observes only fixed protocol classes; observation is never release confirmation.
    pub(crate) fn note_private_text_frame(&self, text: &str) {
        let value = serde_json::from_str::<serde_json::Value>(text).ok();
        let kind = match value.as_ref().and_then(|v| v["type"].as_str()) {
            Some("subscribed") => "subscribed",
            Some("unsubscribed") => "unsubscribed",
            Some("update") => "update",
            Some("loggedIn") => "logged_in",
            Some("pong") => "pong",
            Some("error") => "venue_error",
            _ => "unclassified",
        };
        let dms =
            value.as_ref().and_then(|v| v["channel"].as_str()) == Some("cancelAllOrdersAfterPerps");
        let mut state = self.state.lock();
        let after_release = state.release_started;
        let trace = &mut state.shutdown_trace;
        trace.last_frame_kind = Some(kind);
        trace.last_frame_unix_nanos = Some(get_atomic_clock_realtime().get_time_ns().as_u64());
        if after_release {
            trace.text_frames_after_release = trace.text_frames_after_release.saturating_add(1);
            let counter = match (kind, dms) {
                ("subscribed", true) => &mut trace.dms_subscribed_after_release,
                ("unsubscribed", true) => &mut trace.dms_unsubscribed_after_release,
                ("unsubscribed", false) => &mut trace.other_unsubscribed_after_release,
                ("unclassified", _) => &mut trace.unclassified_after_release,
                _ => return,
            };
            *counter = counter.saturating_add(1);
        } else {
            trace.text_frames_before_release = trace.text_frames_before_release.saturating_add(1);
        }
    }

    pub(crate) fn note_shutdown_started(&self, budget: std::time::Duration) {
        let mut state = self.state.lock();
        // A retry must not replace the timeline of the original shutdown.
        if state.shutdown_trace.shutdown_started_unix_nanos.is_none() {
            state.shutdown_trace.shutdown_started_unix_nanos =
                Some(get_atomic_clock_realtime().get_time_ns().as_u64());
            state.shutdown_trace.shutdown_budget_nanos =
                Some(u64::try_from(budget.as_nanos()).unwrap_or(u64::MAX));
        }
    }

    pub(crate) fn note_request_drain_finished(&self, drained: bool) {
        let mut state = self.state.lock();
        state.shutdown_trace.request_drain_finished_unix_nanos =
            Some(get_atomic_clock_realtime().get_time_ns().as_u64());
        state.shutdown_trace.requests_drained = Some(drained);
    }

    pub(crate) fn note_stream_stop(&self, finished: bool) {
        let mut state = self.state.lock();
        let at = Some(get_atomic_clock_realtime().get_time_ns().as_u64());
        if finished {
            state.shutdown_trace.stream_stop_finished_unix_nanos = at;
        } else {
            state.shutdown_trace.stream_stop_started_unix_nanos = at;
        }
    }

    pub(crate) fn note_checkpoint_finished(&self) {
        self.state
            .lock()
            .shutdown_trace
            .checkpoint_finished_unix_nanos =
            Some(get_atomic_clock_realtime().get_time_ns().as_u64());
    }

    pub(crate) fn remaining(&self) -> std::time::Duration {
        if self.is_continuous() {
            return std::time::Duration::MAX;
        }
        std::time::Duration::from_nanos(
            self.envelope()
                .cleanup_deadline_unix_nanos
                .saturating_sub(get_atomic_clock_realtime().get_time_ns().as_u64()),
        )
    }
    pub(crate) fn begin_release(&self) -> Result<(), String> {
        let mut state = self.state.lock();
        if state.release_started || state.dms_pending_sent.is_some() {
            return Err("production DMS operation is pending or release already started".into());
        }
        state.release_started = true;
        state.shutdown_trace.release_started_unix_nanos =
            Some(get_atomic_clock_realtime().get_time_ns().as_u64());
        state.dms_release.attempted = true;
        state.dms_release.outcome = "checking";
        state.release_ack_observed = false;
        state.release_pending = true;
        Ok(())
    }

    pub(crate) fn note_release_attempted(&self) {
        let mut state = self.state.lock();
        state.dms_release.attempted = true;
        if !state.dms_release.acknowledged {
            state.dms_release.outcome = "checking";
        }
    }

    pub(crate) fn note_release_validation_refused(&self) {
        let mut state = self.state.lock();
        state.dms_release.attempted = true;
        if !state.dms_release.acknowledged {
            state.dms_release.outcome = "validation_refused";
        }
    }

    pub(crate) fn note_release_blocked_unsettled(&self) {
        let mut state = self.state.lock();
        state.dms_release.attempted = true;
        if !state.dms_release.acknowledged {
            state.dms_release.outcome = "blocked_unsettled";
        }
    }

    pub(crate) fn note_release_no_connection(&self) {
        let mut state = self.state.lock();
        state.dms_release.attempted = true;
        if !state.dms_release.acknowledged {
            state.dms_release.outcome = "no_connection";
        }
    }

    pub(crate) fn note_release_inactive_connection(&self) {
        let mut state = self.state.lock();
        state.dms_release.attempted = true;
        if !state.dms_release.acknowledged {
            state.dms_release.outcome = "inactive_connection";
        }
    }

    pub(crate) fn note_release_send_failed(&self) {
        let mut state = self.state.lock();
        state.dms_release.attempted = true;
        if !state.dms_release.acknowledged {
            state.dms_release.outcome = "send_failed";
        }
        state.release_pending = false;
        state.release_ack_observed = false;
    }

    pub(crate) fn note_release_frame_sent(&self) {
        let mut state = self.state.lock();
        state.dms_release.attempted = true;
        state.dms_release.frame_sent = true;
        state.shutdown_trace.release_sent_unix_nanos =
            Some(get_atomic_clock_realtime().get_time_ns().as_u64());
        if !state.release_pending {
            return;
        }
        if !state.dms_release.acknowledged {
            state.dms_release.outcome = "awaiting_ack";
        }
        if state.release_ack_observed && !self.remaining().is_zero() {
            state.release_pending = false;
            state.release_acked = true;
            state.dms_release.acknowledged = true;
            state.dms_release.outcome = "acknowledged";
        }
    }

    pub(crate) fn note_release_ack_timeout(&self) {
        let mut state = self.state.lock();
        if state.dms_release.attempted && !state.dms_release.acknowledged {
            state.dms_release.outcome = "ack_timeout";
            state.release_pending = false;
            state.release_ack_observed = false;
        }
    }

    pub(crate) fn note_release_shutdown_timeout(&self) {
        let mut state = self.state.lock();
        if state.dms_release.attempted
            && !state.dms_release.acknowledged
            && matches!(state.dms_release.outcome, "checking" | "awaiting_ack")
        {
            state.dms_release.outcome = "shutdown_timeout";
            state.release_pending = false;
            state.release_ack_observed = false;
        }
    }

    pub(crate) fn note_dms_update(&self, summary: DmsUpdateSummary) {
        let mut state = self.state.lock();
        if state.release_started {
            state.dms_release.updates_after_release =
                state.dms_release.updates_after_release.saturating_add(1);
        } else {
            state.dms_release.updates_before_release =
                state.dms_release.updates_before_release.saturating_add(1);
        }
        state.dms_release.last_update_data_kind = summary.data_kind;
        state.dms_release.last_update_op = summary.op;
        state.dms_release.last_update_timeout = summary.timeout;
        state.dms_release.last_update_status = summary.status;
        state.dms_release.last_update_enabled = summary.enabled;
    }

    pub(crate) fn confirm_release(&self) {
        let mut state = self.state.lock();
        state.shutdown_trace.release_ack_observed_unix_nanos =
            Some(get_atomic_clock_realtime().get_time_ns().as_u64());
        if state.release_pending && !self.remaining().is_zero() {
            state.release_ack_observed = true;
            if state.dms_release.frame_sent {
                state.release_pending = false;
                state.release_acked = true;
                state.dms_release.acknowledged = true;
                state.dms_release.outcome = "acknowledged";
            }
        }
    }

    pub(crate) fn release_acked(&self) -> bool {
        self.state.lock().release_acked
    }

    pub(crate) fn release_pending(&self) -> bool {
        self.state.lock().release_pending
    }

    pub(crate) fn release_started(&self) -> bool {
        self.state.lock().release_started
    }

    pub(crate) fn validate_direct_switch(
        &self,
        frame: &crate::reconciliation::DeadMansSwitchMessage,
    ) -> Result<(), String> {
        let state = self.state.lock();
        if state.continuous.released {
            return Err("continuous journal ownership has been released".into());
        }
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let evidence = self.evidence(false)?;
        let proof = state
            .snapshot
            .as_ref()
            .ok_or("production release has no authoritative reconciliation proof")?;
        if self.is_continuous()
            && (!evidence.journal_healthy
                || proof["reconciliation_unix_nanos"]
                    .as_u64()
                    .is_none_or(|at| {
                        at > now
                            || now.saturating_sub(at)
                                > crate::reconciliation::ONDO_PRODUCTION_READING_FRESHNESS_NANOS
                    }))
        {
            return Err(
                "continuous DMS release requires fresh account proof and a healthy journal".into(),
            );
        }
        if !state.stopped
            || !state.frozen
            || !state.identity_verified
            || !evidence.identity_matched
            || state.dms_pending_sent.is_some()
            || state
                .dms_confirmed_deadline
                .is_none_or(|deadline| now >= deadline)
            || frame.op != crate::websocket::messages::WsOp::Unsubscribe
            || frame.channel != "cancelAllOrdersAfterPerps"
            || frame.timeout_seconds != self.dms_timeout_nanos / 1_000_000_000
            || self.remaining().is_zero()
            || proof["phase"] != "reconciled"
            || proof["complete"] != true
            || proof["reconciled_flat"] != true
            || proof["latest_activity_generation"].as_u64() != Some(state.activity)
            || evidence.unknown != 0
            || [
                "own_open_orders",
                "foreign_open_orders",
                "unknown_submissions",
                "late_fills",
            ]
            .iter()
            .any(|k| proof[*k] != 0)
            || !state.creates.keys().all(|id| {
                state.known_zero.contains(id)
                    || evidence
                        .orders
                        .get(id)
                        .is_some_and(|(_, settled, _)| *settled)
            })
        {
            return Err("production DMS release requires current, flat, fully reconciled owned shutdown proof".into());
        }
        Ok(())
    }

    pub(crate) fn permits_dms(&self) -> bool {
        !self.state.lock().continuous.released && self.remaining() > std::time::Duration::ZERO
    }
    pub(crate) fn finish(&self, clean: bool) -> bool {
        let journal_healthy = self.evidence(false).is_ok_and(|e| e.journal_healthy);
        let mut state = self.state.lock();
        state.frozen = true;
        if state.shutdown_trace.shutdown_finished_unix_nanos.is_none() {
            state.shutdown_trace.shutdown_finished_unix_nanos =
                Some(get_atomic_clock_realtime().get_time_ns().as_u64());
        }
        let confirmed_release = state.release_acked;
        let mut finalized = false;
        if let Some(snapshot) = state.snapshot.as_mut() {
            if snapshot["phase"] == "reconciled"
                && clean
                && journal_healthy
                && confirmed_release
                && !self.remaining().is_zero()
            {
                finalized = true;
                snapshot["phase"] = serde_json::json!("final");
                snapshot["shutdown_status"] = serde_json::json!("clean");
            } else {
                snapshot["shutdown_status"] = serde_json::json!("uncertain");
            }
        }
        finalized
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn authority(timeout: u64) -> (Arc<ProductionAuthority>, PathBuf) {
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let envelope:OndoExecutionEnvelopeConfig=serde_json::from_value(serde_json::json!({
            "instrument_id":"NVDA-USD-PERP.ONDO","entry_side":"buy","entry_max_quantity":"0.05","entry_worst_price":"230","entry_max_notional_usd":"15",
            "close_side":"sell","close_max_quantity":"0.05","close_worst_price":"225","max_close_attempts":2,"max_notional_per_order_usd":"50","max_gross_exposure_usd":"100","min_available_margin_usdc":"25",
            "max_orders":3,"max_new_risk_requests":1,"max_app_requests":6,"entry_deadline_unix_nanos":now+60_000_000_000_u64,"cleanup_deadline_unix_nanos":now+120_000_000_000_u64,"require_flat_start":true
        })).unwrap();
        let path = std::env::temp_dir().join(format!(
            "ondo-production-authority-{}",
            nautilus_core::UUID4::new()
        ));
        let guard = ProductionAuthority::new(
            envelope,
            "unit-run".into(),
            "unit-account",
            path.to_str().unwrap(),
            timeout,
        )
        .unwrap();
        let binding = guard.journal_binding.clone();
        (guard, binding)
    }

    /// A started guard with ready evidence, a matched identity and fresh metadata.
    fn started_authority(timeout: u64) -> (Arc<ProductionAuthority>, PathBuf) {
        let (guard, path) = authority(timeout);
        guard
            .bind(Arc::new(|_checkpoint| {
                Ok(ProductionEvidence {
                    ready: true,
                    identity_matched: true,
                    journal_healthy: true,
                    dms_verified: true,
                    reports_acked: true,
                    reduction_ready: true,
                    available_margin_usdc: Some(Decimal::from(25)),
                    funding_accounted_usdc: Some(Decimal::ZERO),
                    quotes: BTreeMap::new(),
                    disconnected_quotes: BTreeSet::new(),
                    orders: BTreeMap::new(),
                    unknown: 0,
                })
            }))
            .unwrap();
        guard.verify_identity(Some("unit-account")).unwrap();
        let now = get_atomic_clock_realtime().get_time_ns();
        let info = crate::http::models::parse_markets(include_str!(
            "../test_data/rest/markets_synthetic.json"
        ))
        .unwrap()
        .market_infos(now)
        .unwrap()
        .into_iter()
        .find(|i| i.instrument_id() == guard.envelope().instrument_id)
        .unwrap();
        guard.metadata(Some(info), Some(false), now.as_u64());
        let sent = get_atomic_clock_realtime().get_time_ns().as_u64();
        assert!(guard.begin_dms_send(sent, false));
        assert!(guard.confirm_dms(sent));
        guard.reconcile(&crate::reconciliation::AccountReading::default(), true, 0);
        assert_eq!(guard.snapshot().unwrap()["phase"], "start");
        (guard, path)
    }

    fn prepared_quote(guard: &ProductionAuthority) -> QuoteTick {
        use nautilus_model::types::{Price, Quantity};

        let now = get_atomic_clock_realtime().get_time_ns();
        QuoteTick::new(
            guard.envelope().instrument_id,
            Price::from("229.99"),
            Price::from("230.00"),
            Quantity::from("1.00"),
            Quantity::from("1.00"),
            now,
            now,
        )
    }

    /// A prepared command has not been sent, so a clean flat reading cannot end the run
    /// until that command is either definitively not sent or sent and settled.
    #[rstest]
    fn test_a_prepared_command_never_lets_a_flat_reconcile_complete() {
        let (guard, path) = started_authority(30);
        guard
            .prepare(
                "prepared-not-sent".into(),
                vec![],
                Some(prepared_quote(&guard)),
                None,
            )
            .unwrap();

        for _ in 0..2 {
            guard.reconcile(
                &crate::reconciliation::AccountReading::default(),
                true,
                guard.activity_generation(),
            );
            assert!(
                !guard.state.lock().frozen,
                "a prepared command is still local work",
            );
        }

        guard.definite_zero("prepared-not-sent");
        guard.reconcile(
            &crate::reconciliation::AccountReading::default(),
            true,
            guard.activity_generation(),
        );
        assert_eq!(guard.snapshot().unwrap()["phase"], "reconciled");
        std::fs::remove_file(path).unwrap();
    }

    /// Preparing a command is itself activity: a pass that captured the generation before
    /// the command existed cannot conclude over it.
    #[rstest]
    fn test_preparing_a_command_invalidates_an_in_flight_reconcile() {
        let (guard, path) = started_authority(30);
        let captured = guard.activity_generation();
        guard
            .prepare(
                "prepared-mid-pass".into(),
                vec![],
                Some(prepared_quote(&guard)),
                None,
            )
            .unwrap();
        assert!(guard.activity_generation() > captured);
        guard.reconcile(
            &crate::reconciliation::AccountReading::default(),
            true,
            captured,
        );
        assert!(!guard.state.lock().frozen);
        std::fs::remove_file(path).unwrap();
    }

    /// Stopping with a command still prepared does not settle it: the run stays incomplete
    /// until the command is definitively not sent.
    #[rstest]
    fn test_a_stopped_run_still_waits_for_a_prepared_command() {
        let (guard, path) = started_authority(30);
        guard
            .prepare(
                "prepared-at-stop".into(),
                vec![],
                Some(prepared_quote(&guard)),
                None,
            )
            .unwrap();
        guard.stop_creates();
        guard.reconcile(
            &crate::reconciliation::AccountReading::default(),
            true,
            guard.activity_generation(),
        );
        assert!(!guard.state.lock().frozen);
        guard.definite_zero("prepared-at-stop");
        guard.reconcile(
            &crate::reconciliation::AccountReading::default(),
            true,
            guard.activity_generation(),
        );
        assert_eq!(guard.snapshot().unwrap()["phase"], "reconciled");
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    #[case("0.05", Some("10"), false)]
    #[case("0.1", Some("10"), true)]
    #[case("0.05", None, true)]
    #[case("0.05", Some("7.55"), true)]
    #[case("0.05", Some("7.5501"), false)]
    fn test_entry_requires_an_approved_close_above_published_minimum(
        #[case] close_quantity: &str,
        #[case] minimum: Option<&str>,
        #[case] admitted: bool,
    ) {
        let (mut guard, path) = started_authority(30);
        let e = Arc::get_mut(&mut guard).unwrap().envelope.as_mut().unwrap();
        e.entry_side = "sell".into();
        e.entry_max_quantity = Decimal::from_str_exact("0.1").unwrap();
        e.entry_worst_price = Decimal::from(150);
        e.close_side = "buy".into();
        e.close_max_quantity = Decimal::from_str_exact(close_quantity).unwrap();
        e.close_worst_price = Decimal::from(151);
        e.validate(get_atomic_clock_realtime().get_time_ns().as_u64())
            .unwrap();
        let body = serde_json::to_vec(&serde_json::json!({
            "market": "NVDA-USD.P", "side": "sell", "type": "limit",
            "size": "0.1", "price": "150", "timeInForce": "IOC",
            "postOnly": false, "reduceOnly": false, "clientOrderId": "entry-minimum"
        }))
        .unwrap();
        guard
            .prepare(
                "entry-minimum".into(),
                body.clone(),
                Some(prepared_quote(&guard)),
                minimum.map(|v| Decimal::from_str_exact(v).unwrap()),
            )
            .unwrap();
        let result = guard.authorize_post("/v1/perps/orders", &body);
        assert_eq!(result.is_ok(), admitted, "{result:?}");
        assert_eq!(guard.state.lock().creates.len(), usize::from(admitted));
        if !admitted {
            assert!(result.unwrap_err().contains("no approved production close"));
            assert_eq!(guard.state.lock().requests, 0);
        }
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    #[case(false, "hard notional ceiling")]
    #[case(true, "no own opening order")]
    fn test_subminimum_reduction_still_requires_owned_fill(
        #[case] reduce_only: bool,
        #[case] expected: &str,
    ) {
        let (guard, path) = started_authority(30);
        let body = serde_json::to_vec(&serde_json::json!({
            "market": "NVDA-USD.P", "side": "sell", "type": "limit",
            "size": "0.01", "price": "230.00", "timeInForce": "IOC",
            "postOnly": false, "reduceOnly": reduce_only, "clientOrderId": "small"
        }))
        .unwrap();
        guard
            .prepare(
                "small".into(),
                body.clone(),
                Some(prepared_quote(&guard)),
                Some(Decimal::from(10)),
            )
            .unwrap();
        assert!(
            guard
                .authorize_post("/v1/perps/orders", &body)
                .unwrap_err()
                .contains(expected)
        );
        assert!(guard.state.lock().creates.is_empty());
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    fn test_sell_cleanup_price_floor_allows_a_higher_legal_price() {
        let (guard, path) = started_authority(30);
        assert!(
            guard
                .cleanup_minimum_feasible(
                    Some(Decimal::from(12)),
                    Decimal::from_str_exact("0.01").unwrap(),
                    Decimal::from_str_exact("0.01").unwrap(),
                )
                .is_ok()
        );
        assert!(
            guard
                .cleanup_minimum_feasible(
                    Some(Decimal::from(51)),
                    Decimal::from_str_exact("0.01").unwrap(),
                    Decimal::from_str_exact("0.01").unwrap(),
                )
                .is_err()
        );
        std::fs::remove_file(path).unwrap();
    }

    /// A prepared command whose submission task is cancelled before it could be sent
    /// settles as definitively not sent, so the run can still complete.
    #[rstest]
    fn test_a_cancelled_prepared_command_settles_as_definitively_not_sent() {
        let (guard, path) = started_authority(30);
        guard
            .prepare(
                "cancelled-before-send".into(),
                vec![],
                Some(prepared_quote(&guard)),
                None,
            )
            .unwrap();

        {
            let _obligation = PreparedCommand::new(
                Some(Arc::clone(&guard)),
                "cancelled-before-send".into(),
                None,
            );
            // Dropped without any send, as a cancelled task's future would be.
        }

        guard.reconcile(
            &crate::reconciliation::AccountReading::default(),
            true,
            guard.activity_generation(),
        );
        assert_eq!(guard.snapshot().unwrap()["phase"], "reconciled");
        std::fs::remove_file(path).unwrap();
    }

    /// A command the guard has already recorded as a create may have reached the venue, so
    /// cancelling its task must not declare it not sent: the run stays incomplete instead.
    #[rstest]
    fn test_a_cancelled_command_that_may_have_been_sent_is_not_declared_not_sent() {
        let (guard, path) = started_authority(30);
        let body = serde_json::to_vec(&serde_json::json!({
            "market": "NVDA-USD.P",
            "side": "buy",
            "type": "limit",
            "size": "0.05",
            "price": "230.00",
            "timeInForce": "IOC",
            "postOnly": false,
            "reduceOnly": false,
            "clientOrderId": "cancelled-after-authorize"
        }))
        .unwrap();
        guard
            .prepare(
                "cancelled-after-authorize".into(),
                body.clone(),
                Some(prepared_quote(&guard)),
                None,
            )
            .unwrap();
        guard
            .authorize_post("/v1/perps/orders", &body)
            .expect("the command is authorized and may have been sent");

        {
            let _obligation = PreparedCommand::new(
                Some(Arc::clone(&guard)),
                "cancelled-after-authorize".into(),
                None,
            );
        }

        guard.reconcile(
            &crate::reconciliation::AccountReading::default(),
            true,
            guard.activity_generation(),
        );
        assert!(
            !guard.state.lock().frozen,
            "a command the guard recorded may have reached the venue; cancellation must not \
             declare it not sent",
        );
        std::fs::remove_file(path).unwrap();
    }

    /// The refusal stays one decision but names the condition that failed, and names it without a
    /// value: an operator reading a rejected order can tell a stale read from a lapsed switch or an
    /// unreadable journal.
    #[rstest]
    fn test_unverified_conditions_name_every_failed_condition() {
        let mut state = ProductionState::default();
        let mut evidence = ProductionEvidence::default();
        let now = 1_000_000_000;

        // Nothing is satisfied, and the switch deadline has never been confirmed either.
        assert_eq!(
            unverified_production_conditions(&state, &evidence, now),
            vec![
                "identity",
                "ready",
                "identity_matched",
                "journal",
                "dms",
                "reports",
                "deadline"
            ],
        );

        state.identity_verified = true;
        evidence.ready = true;
        evidence.identity_matched = true;
        evidence.journal_healthy = true;
        evidence.dms_verified = true;
        evidence.reports_acked = true;
        state.dms_confirmed_deadline = Some(now + 1);
        assert!(unverified_production_conditions(&state, &evidence, now).is_empty());

        evidence.unknown = 1;
        state.dms_confirmed_deadline = Some(now);
        assert_eq!(
            unverified_production_conditions(&state, &evidence, now),
            vec!["unknown", "deadline"],
        );
    }

    /// The gate's own refusal carries the failing label, through the same entry point a real
    /// submission uses.
    #[tokio::test]
    async fn test_refused_production_post_names_the_failed_condition() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use nautilus_model::types::{Price, Quantity};

        use crate::http::models::parse_markets;

        let (guard, path) = authority(30);
        let unready = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&unready);
        guard
            .bind(Arc::new(move |_checkpoint| {
                Ok(ProductionEvidence {
                    ready: !flag.load(Ordering::SeqCst),
                    identity_matched: true,
                    journal_healthy: true,
                    dms_verified: true,
                    reports_acked: true,
                    reduction_ready: true,
                    available_margin_usdc: Some(Decimal::from(25)),
                    funding_accounted_usdc: Some(Decimal::ZERO),
                    quotes: BTreeMap::new(),
                    disconnected_quotes: BTreeSet::new(),
                    orders: BTreeMap::new(),
                    unknown: 0,
                })
            }))
            .unwrap();
        guard.verify_identity(Some("unit-account")).unwrap();
        let now = get_atomic_clock_realtime().get_time_ns();
        let info = parse_markets(include_str!("../test_data/rest/markets_synthetic.json"))
            .unwrap()
            .market_infos(now)
            .unwrap()
            .into_iter()
            .find(|i| i.instrument_id() == guard.envelope().instrument_id)
            .unwrap();
        guard.metadata(Some(info), Some(false), now.as_u64());
        let body = serde_json::to_vec(&serde_json::json!({
            "market": "NVDA-USD.P",
            "side": "buy",
            "type": "limit",
            "size": "0.05",
            "price": "230.00",
            "timeInForce": "IOC",
            "postOnly": false,
            "reduceOnly": false,
            "clientOrderId": "unverified-conditions"
        }))
        .unwrap();
        let quote = QuoteTick::new(
            guard.envelope().instrument_id,
            Price::from("229.99"),
            Price::from("230.00"),
            Quantity::from("1.00"),
            Quantity::from("1.00"),
            now,
            now,
        );
        guard
            .prepare(
                "unverified-conditions".into(),
                body.clone(),
                Some(quote),
                None,
            )
            .unwrap();
        let sent = get_atomic_clock_realtime().get_time_ns().as_u64();
        assert!(guard.begin_dms_send(sent, false));
        assert!(guard.confirm_dms(sent));
        guard.reconcile(&crate::reconciliation::AccountReading::default(), true, 0);
        assert!(
            guard.snapshot().is_some(),
            "the start snapshot needs a ready reading",
        );

        unready.store(true, Ordering::SeqCst);

        assert_eq!(
            guard.authorize_post("/v1/perps/orders", &body).unwrap_err(),
            "production native readiness, identity, journal or protection is unverified: ready",
        );
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    fn test_release_requires_successful_send_and_ack_in_either_order(#[case] ack_first: bool) {
        let (guard, path) = authority(30);
        guard.begin_release().unwrap();
        if ack_first {
            guard.confirm_release();
            assert!(!guard.release_acked());
            guard.note_release_frame_sent();
        } else {
            guard.note_release_frame_sent();
            assert!(!guard.release_acked());
            guard.confirm_release();
        }
        assert!(guard.release_acked());
        assert_eq!(guard.state.lock().dms_release.outcome, "acknowledged");
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    fn test_release_send_failure_cannot_commit_an_early_ack_or_restart_dms() {
        let (guard, path) = authority(30);
        guard.begin_release().unwrap();
        guard.confirm_release();
        guard.note_release_send_failed();
        guard.note_release_shutdown_timeout();
        guard.confirm_release();
        assert!(!guard.release_acked());
        assert!(!guard.begin_dms_send(1, false));
        assert!(!guard.begin_dms_send(1, true));
        assert!(guard.begin_release().is_err());
        assert_eq!(guard.state.lock().dms_release.outcome, "send_failed");
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    fn test_release_connection_loss_invalidates_an_early_ack() {
        let (guard, path) = authority(30);
        guard.begin_release().unwrap();
        guard.confirm_release();
        guard.invalidate();
        guard.note_release_frame_sent();
        guard.confirm_release();
        assert!(!guard.release_pending());
        assert!(!guard.release_acked());
        assert!(!guard.begin_dms_send(1, false));
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    fn test_release_waits_for_pending_renewal_ack_and_then_blocks_new_renewals() {
        let (guard, path) = authority(30);
        let sent = get_atomic_clock_realtime().get_time_ns().as_u64();
        assert!(guard.begin_dms_send(sent, false));
        assert!(guard.confirm_dms(sent + 1));
        assert!(guard.begin_dms_send(sent + 2, true));
        assert!(guard.begin_release().is_err());
        assert!(guard.confirm_dms(sent + 3));
        guard.begin_release().unwrap();
        assert!(!guard.begin_dms_send(sent + 4, true));
        guard.note_release_ack_timeout();
        assert!(!guard.begin_dms_send(sent + 5, true));
        guard.confirm_release();
        assert!(!guard.release_acked());
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    fn test_release_checkpoint_preserves_terminal_diagnostic_reason() {
        let (guard, path) = authority(30);
        guard.note_release_attempted();
        guard.note_release_validation_refused();
        guard.note_release_shutdown_timeout();
        assert_eq!(guard.state.lock().dms_release.outcome, "validation_refused");
        guard.begin_release().unwrap();
        guard.note_release_frame_sent();
        guard.note_release_shutdown_timeout();
        assert_eq!(guard.state.lock().dms_release.outcome, "shutdown_timeout");
        guard.confirm_release();
        assert!(!guard.release_acked());
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    fn test_shutdown_diagnostics_survive_missing_proof_without_private_values() {
        let (guard, path) = authority(30);
        guard.note_private_text_frame(r#"{"type":"subscribed","channel":"cancelAllOrdersAfterPerps","private":"SYNTHETIC_PRIVATE"}"#);
        guard.begin_release().unwrap();
        guard.note_private_text_frame(
            r#"{"type":"SYNTHETIC_PRIVATE","channel":"SYNTHETIC_PRIVATE"}"#,
        );
        guard.note_private_text_frame("not JSON SYNTHETIC_PRIVATE");
        let diagnostic = guard.shutdown_diagnostics();
        assert_eq!(diagnostic["trace"]["text_frames_before_release"], 1);
        assert_eq!(diagnostic["trace"]["text_frames_after_release"], 2);
        assert_eq!(diagnostic["trace"]["unclassified_after_release"], 2);
        assert_eq!(diagnostic["trace"]["last_frame_kind"], "unclassified");
        assert!(!diagnostic.to_string().contains("SYNTHETIC_PRIVATE"));
        assert!(guard.snapshot().is_none());
        assert!(
            !guard.finish(true),
            "no account proof cannot become clean shutdown"
        );
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    fn test_release_update_diagnostics_do_not_create_account_proof() {
        let (guard, path) = authority(30);
        let data = serde_json::value::RawValue::from_string(
            r#"{"op":"unsubscribe","status":"disabled","timeout_seconds":0,"enabled":false,"secret":"SYNTHETIC_PRIVATE"}"#.into(),
        ).unwrap();
        let summary = crate::websocket::private::parse::summarize_dms_update(Some(&data));
        guard.note_dms_update(summary);
        assert!(guard.snapshot().is_none());
        guard.state.lock().snapshot = Some(serde_json::json!({"phase":"reconciled"}));
        guard.begin_release().unwrap();
        guard.note_release_frame_sent();
        guard.note_dms_update(summary);
        let snapshot = guard.snapshot().unwrap();
        assert_eq!(snapshot["phase"], "reconciled");
        assert_eq!(snapshot["dms_release"]["updates_before_release"], 1);
        assert_eq!(snapshot["dms_release"]["updates_after_release"], 1);
        assert_eq!(snapshot["dms_release"]["last_update_status"], "disabled");
        assert_eq!(snapshot["dms_release"]["acknowledged"], false);
        assert!(!snapshot.to_string().contains("SYNTHETIC_PRIVATE"));
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    fn test_dms_delayed_ack_cannot_extend_past_original_send_deadline() {
        let (guard, path) = authority(2);
        let sent = get_atomic_clock_realtime().get_time_ns().as_u64();
        assert!(guard.begin_dms_send(sent, false));
        assert!(!guard.begin_dms_send(sent + 1_000_000_000, false));
        assert!(!guard.confirm_dms(sent + 2_000_000_001));
        assert!(guard.state.lock().dms_confirmed_deadline.is_none());
        std::fs::remove_file(path).unwrap();
    }

    #[rstest]
    fn test_dms_socket_send_does_not_extend_confirmed_protection() {
        let (guard, path) = authority(4);
        let sent = get_atomic_clock_realtime().get_time_ns().as_u64();
        assert!(guard.begin_dms_send(sent, false));
        assert!(guard.confirm_dms(sent + 500_000_000));
        assert_eq!(
            guard.state.lock().dms_confirmed_deadline,
            Some(sent + 4_000_000_000)
        );
        assert!(guard.begin_dms_send(sent + 2_000_000_000, true));
        assert!(!guard.begin_dms_send(sent + 3_000_000_000, true));
        assert_eq!(
            guard.state.lock().dms_confirmed_deadline,
            Some(sent + 4_000_000_000)
        );
        assert!(!guard.confirm_dms(sent + 6_000_000_001));
        assert!(guard.state.lock().dms_confirmed_deadline.is_none());
        std::fs::remove_file(path).unwrap();
    }
    #[derive(Debug)]
    struct AccountStillReady;
    impl crate::http::client::OndoNewRiskGuard for AccountStillReady {
        fn revalidate(&self, _permit: crate::http::client::NewRiskPermit) -> Result<(), String> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_slow_checkpoint_crossing_genuine_dms_deadline_sends_no_http_bytes() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

        use nautilus_model::types::{Price, Quantity};

        use crate::{
            common::{
                credential::OndoCredential,
                enums::{OndoAuthenticationScope, OndoEnvironment},
            },
            http::{
                client::{NewRiskPermit, OndoHttpClient, OndoNewRiskSendError},
                query::OndoRequestTarget,
                rate_limit::OndoRequestPriority,
            },
        };
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let (guard, path) = authority(1);
        let entered = Arc::new(AtomicBool::new(false));
        let deadline = Arc::new(AtomicU64::new(0));
        let checkpoint_entered = Arc::clone(&entered);
        let confirmed_deadline = Arc::clone(&deadline);
        guard
            .bind(Arc::new(move |checkpoint| {
                if checkpoint {
                    checkpoint_entered.store(true, Ordering::SeqCst);
                    let remaining = confirmed_deadline
                        .load(Ordering::SeqCst)
                        .saturating_sub(get_atomic_clock_realtime().get_time_ns().as_u64());
                    std::thread::sleep(
                        std::time::Duration::from_nanos(remaining)
                            + std::time::Duration::from_millis(25),
                    );
                }
                Ok(ProductionEvidence {
                    ready: true,
                    identity_matched: true,
                    journal_healthy: true,
                    dms_verified: true,
                    reports_acked: true,
                    reduction_ready: true,
                    available_margin_usdc: Some(Decimal::from(25)),
                    funding_accounted_usdc: Some(Decimal::ZERO),
                    quotes: BTreeMap::new(),
                    disconnected_quotes: BTreeSet::new(),
                    orders: BTreeMap::new(),
                    unknown: 0,
                })
            }))
            .unwrap();
        guard.verify_identity(Some("unit-account")).unwrap();
        let now = get_atomic_clock_realtime().get_time_ns();
        let info = crate::http::models::parse_markets(include_str!(
            "../test_data/rest/markets_synthetic.json"
        ))
        .unwrap()
        .market_infos(now)
        .unwrap()
        .into_iter()
        .find(|i| i.instrument_id() == guard.envelope().instrument_id)
        .unwrap();
        guard.metadata(Some(info), Some(false), now.as_u64());
        let body=serde_json::to_vec(&serde_json::json!({"market":"NVDA-USD.P","side":"buy","type":"limit","size":"0.05","price":"230.00","timeInForce":"IOC","postOnly":false,"reduceOnly":false,"clientOrderId":"slow-checkpoint"})).unwrap();
        let quote = QuoteTick::new(
            guard.envelope().instrument_id,
            Price::from("229.99"),
            Price::from("230.00"),
            Quantity::from("1.00"),
            Quantity::from("1.00"),
            now,
            now,
        );
        guard
            .prepare("slow-checkpoint".into(), body.clone(), Some(quote), None)
            .unwrap();
        let credential = Arc::new(
            OndoCredential::new(
                OndoEnvironment::Production,
                "ondoKeyId_UNIT_TEST_ONLY".into(),
                "ondoApiSecret_UNIT_TEST_ONLY".into(),
            )
            .unwrap(),
        );
        let client = OndoHttpClient::builder()
            .base_url(format!("http://{}", listener.local_addr().unwrap()))
            .credential(credential)
            .authentication_scope(OndoAuthenticationScope::ProductionTrading)
            .production_guard(Arc::clone(&guard))
            .new_risk_guard(
                Arc::new(AccountStillReady) as Arc<dyn crate::http::client::OndoNewRiskGuard>
            )
            .timeout_secs(1)
            .build()
            .unwrap();
        let sent = get_atomic_clock_realtime().get_time_ns().as_u64();
        deadline.store(sent + 1_000_000_000, Ordering::SeqCst);
        assert!(guard.begin_dms_send(sent, false));
        assert!(guard.confirm_dms(sent));
        guard.reconcile(&crate::reconciliation::AccountReading::default(), true, 0);
        assert!(guard.snapshot().is_some());
        let result = client
            .post_signed_raw(
                &OndoRequestTarget::new("/v1/perps/orders"),
                body,
                OndoRequestPriority::Normal,
                NewRiskPermit::new(1),
            )
            .await;
        assert!(
            entered.load(Ordering::SeqCst),
            "the checkpoint must start before protection expires"
        );
        assert!(
            matches!(result,Err(OndoNewRiskSendError::Refused {ref reason}) if reason.contains("expired during durable reservation")),
            "{result:?}"
        );
        assert!(
            listener
                .accept()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::WouldBlock),
            "no TCP connection or POST bytes may leave after the genuine deadline"
        );
        assert!(guard.state.lock().creates.is_empty());
        std::fs::remove_file(path).unwrap();
    }
    #[rstest]
    #[case(Some(Decimal::from(-2)), true, Some("-2"))]
    #[case(Some(Decimal::ZERO), false, None)]
    #[case(None, false, None)]
    fn test_cashflow_projection_requires_funding_records_to_match_account_change(
        #[case] accounted: Option<Decimal>,
        #[case] reconciled: bool,
        #[case] payment: Option<&str>,
    ) {
        let balance = crate::reconciliation::BalanceReading {
            wallet_balance: Some(Decimal::from(100)),
            margin_balance: Some(Decimal::from(100)),
            used_margin: Some(Decimal::ZERO),
            available_margin: Some(Decimal::from(100)),
            withdrawable_margin: Some(Decimal::from(100)),
            maintenance_margin_requirement: None,
            under_liquidation: Some(false),
            total_funding_payments: Some(Decimal::ZERO),
            unmapped: vec![],
            raw: "PRIVATE_NOT_FOR_PROJECTION".into(),
        };
        let mut reading = crate::reconciliation::AccountReading {
            balance: Some(balance),
            read_at: 1.into(),
            ..Default::default()
        };
        let baseline = CashflowBaseline::from_reading(&reading, Some(Decimal::ZERO)).unwrap();
        reading.read_at = 2.into();
        let balance = reading.balance.as_mut().unwrap();
        balance.wallet_balance = Some(Decimal::from(98));
        balance.margin_balance = Some(Decimal::from(98));
        balance.total_funding_payments = Some(Decimal::from(-2));
        let projection = baseline.project(&reading, accounted).unwrap();
        assert_eq!(projection["wallet_balance_change_usdc"], "-2");
        assert_eq!(projection["margin_balance_change_usdc"], "-2");
        assert_eq!(projection["funding_history_reconciled"], reconciled);
        assert_eq!(
            projection["funding_payments_usdc"],
            serde_json::json!(payment)
        );
        assert!(
            !projection
                .to_string()
                .contains("PRIVATE_NOT_FOR_PROJECTION")
        );
        reading.balance.as_mut().unwrap().wallet_balance = None;
        assert!(
            baseline.project(&reading, accounted).unwrap()["wallet_balance_change_usdc"].is_null()
        );
        reading.read_at = 1.into();
        assert!(baseline.project(&reading, accounted).is_none());
        reading.balance = None;
        assert!(CashflowBaseline::from_reading(&reading, accounted).is_none());
    }
}
