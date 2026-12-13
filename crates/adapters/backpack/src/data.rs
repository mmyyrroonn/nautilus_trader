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

//! Live market data client for Backpack Exchange USDC perpetual futures.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use ahash::AHashMap;
use async_trait::async_trait;
use dashmap::{DashMap, DashSet};
use nautilus_common::{
    clients::{DataClient, execute_instrument_subscriptions},
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            BookResponse, DataResponse, FundingRatesResponse, InstrumentResponse,
            InstrumentsResponse, RequestBookSnapshot, RequestFundingRates, RequestInstrument,
            RequestInstruments, RequestTrades, SubscribeBookDeltas, SubscribeBookDepth,
            SubscribeFundingRates, SubscribeIndexPrices, SubscribeInstrument, SubscribeInstruments,
            SubscribeMarkPrices, SubscribeQuotes, SubscribeTrades, TradesResponse,
            UnsubscribeBookDeltas, UnsubscribeBookDepth, UnsubscribeFundingRates,
            UnsubscribeIndexPrices, UnsubscribeMarkPrices, UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
};
use nautilus_core::{
    AtomicMap,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_live::{
    SocketControlFactory,
    task::{TaskGroup, TaskSpawner},
};
use nautilus_model::{
    data::Data,
    enums::BookType,
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
    orderbook::OrderBook,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    book::sync::{BackpackBookSync, DepthApplyOutcome},
    common::{
        consts::{
            BACKPACK_DATA_STREAM_ENDPOINT, BACKPACK_DISCONNECT_TIMEOUT,
            BACKPACK_VALID_DEPTH_LIMITS, BACKPACK_VENUE,
        },
        symbol::instrument_id_to_symbol,
    },
    config::{BackpackDataClientConfig, validate_depth_limit, validate_proxy_url},
    http::{
        client::{BackpackHttpClient, BackpackRawHttpClient, resolve_instrument_filter},
        parse::{parse_depth_snapshot_deltas, parse_rest_funding_rate, parse_rest_trade},
        query::BackpackDepthQuery,
    },
    signing::BackpackReceiveWindow,
    websocket::{client::BackpackWebSocketClient, messages::BackpackWsMessage},
};

#[derive(Debug)]
struct BookSubscriptions {
    token: u64,
    sync: BackpackBookSync,
    deltas_active: bool,
    depth_limit: Option<usize>,
}

/// Live data client for Backpack Exchange.
#[derive(Debug)]
pub struct BackpackDataClient {
    clock: &'static AtomicTime,
    client_id: ClientId,
    config: BackpackDataClientConfig,
    http_client: BackpackHttpClient,
    ws_client: BackpackWebSocketClient,
    is_connected: AtomicBool,
    tasks: TaskGroup,
    cancellation_token: CancellationToken,
    data_sender: EventSender<DataEvent>,
    instruments: Arc<AtomicMap<InstrumentId, InstrumentAny>>,
    books: Arc<Mutex<AHashMap<InstrumentId, BookSubscriptions>>>,
    next_book_token: AtomicU64,
    mark_price_subs: Arc<DashSet<InstrumentId>>,
    index_price_subs: Arc<DashSet<InstrumentId>>,
    funding_rate_subs: Arc<DashSet<InstrumentId>>,
    funding_intervals_ms: Arc<DashMap<InstrumentId, u64>>,
}

impl BackpackDataClient {
    /// Creates a new [`BackpackDataClient`].
    ///
    /// # Errors
    ///
    /// Returns an error if config validation fails or the underlying HTTP client fails to build.
    pub fn new(client_id: ClientId, config: BackpackDataClientConfig) -> anyhow::Result<Self> {
        validate_proxy_url(config.proxy_url.as_ref())?;
        validate_depth_limit(config.depth_snapshot_limit)?;
        resolve_instrument_filter(&config.instrument_provider, *BACKPACK_VENUE)?;

        let clock = get_atomic_clock_realtime();
        let data_sender = get_data_event_sender();
        let socket_factory = SocketControlFactory::new(client_id, Some(*BACKPACK_VENUE));

        let proxy = config
            .proxy_url
            .as_ref()
            .map(|v| v.expose_secret().to_owned());
        let raw_http = BackpackRawHttpClient::new(
            config.environment,
            Some(config.http_url()),
            config.http_timeout_secs,
            proxy,
            None,
            BackpackReceiveWindow::default(),
        )?;
        let http_client = BackpackHttpClient::from_raw(raw_http);

        let ws_client = BackpackWebSocketClient::new(
            config.ws_url(),
            None,
            BackpackReceiveWindow::default(),
            config.transport_backend,
            config.ws_timeout_secs,
            config.proxy_url.clone(),
        )
        .with_socket_control(socket_factory.control(BACKPACK_DATA_STREAM_ENDPOINT));

        let tasks = TaskGroup::new();
        let cancellation_token = tasks.cancellation_token();

        Ok(Self {
            clock,
            client_id,
            config,
            http_client,
            ws_client,
            is_connected: AtomicBool::new(false),
            tasks,
            cancellation_token,
            data_sender,
            instruments: Arc::new(AtomicMap::new()),
            books: Arc::new(Mutex::new(AHashMap::new())),
            next_book_token: AtomicU64::new(1),
            mark_price_subs: Arc::new(DashSet::new()),
            index_price_subs: Arc::new(DashSet::new()),
            funding_rate_subs: Arc::new(DashSet::new()),
            funding_intervals_ms: Arc::new(DashMap::new()),
        })
    }

    fn spawn_task<F>(&self, future: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        if let Err(e) = self.tasks.spawn(future) {
            log::warn!("Backpack data client failed to spawn task: {e}");
        }
    }

    async fn load_and_publish_instruments(&self) -> anyhow::Result<Vec<InstrumentAny>> {
        let instruments = self
            .http_client
            .request_instruments(&self.config.instrument_provider)
            .await?;

        let mut map = AHashMap::with_capacity(instruments.len());
        for inst in &instruments {
            let id = inst.id();
            if let Some(interval) = self.http_client.funding_interval_ms(&id) {
                self.funding_intervals_ms.insert(id, interval);
            }
            map.insert(id, inst.clone());
        }
        self.instruments.store(map);
        self.ws_client
            .cache_instruments(&instruments, &self.funding_intervals_ms);

        for inst in &instruments {
            let _ = self
                .data_sender
                .send(DataEvent::Data(Data::Instrument(Box::new(inst.clone()))));
        }
        Ok(instruments)
    }

    fn snapshot_timeout(&self) -> Option<Duration> {
        (self.config.book_snapshot_timeout_secs > 0)
            .then(|| Duration::from_secs(self.config.book_snapshot_timeout_secs))
    }

    fn trigger_book_snapshot(&self, instrument_id: InstrumentId, token: u64, generation: u64) {
        let Ok(spawner) = self.tasks.spawner() else {
            log::warn!(
                "Backpack data client cannot schedule book snapshot for {instrument_id}: task group closed"
            );
            return;
        };
        spawn_book_snapshot_recovery(
            &spawner,
            instrument_id,
            token,
            generation,
            self.config.depth_snapshot_limit,
            self.snapshot_timeout(),
            self.http_client.clone(),
            Arc::clone(&self.books),
            Arc::clone(&self.instruments),
            self.data_sender.clone(),
            self.clock,
            self.cancellation_token.clone(),
        );
    }

    fn spawn_ws_consumer(&self, mut rx: mpsc::UnboundedReceiver<BackpackWsMessage>) {
        let Ok(spawner) = self.tasks.spawner() else {
            log::error!("Backpack data client cannot spawn WS consumer: task group closed");
            return;
        };
        let sender = self.data_sender.clone();
        let books = Arc::clone(&self.books);
        let instruments = Arc::clone(&self.instruments);
        let mark_subs = Arc::clone(&self.mark_price_subs);
        let index_subs = Arc::clone(&self.index_price_subs);
        let funding_subs = Arc::clone(&self.funding_rate_subs);
        let http = self.http_client.clone();
        let depth_limit = self.config.depth_snapshot_limit;
        let snapshot_timeout = self.snapshot_timeout();
        let clock = self.clock;
        let cancel = self.cancellation_token.clone();

        self.spawn_task(async move {
            loop {
                let msg = tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    item = rx.recv() => match item {
                        Some(m) => m,
                        None => break,
                    }
                };

                match msg {
                    BackpackWsMessage::Reconnected { epoch } => {
                        log::info!(
                            "Backpack data client observed WS reconnect (epoch={epoch}); resyncing active books"
                        );
                        let resync_targets: Vec<(InstrumentId, u64, u64)> = {
                            let mut guard = books.lock();
                            guard
                                .iter_mut()
                                .map(|(id, entry)| (*id, entry.token, entry.sync.reset()))
                                .collect()
                        };
                        for (id, token, next_gen) in resync_targets {
                            spawn_book_snapshot_recovery(
                                &spawner,
                                id,
                                token,
                                next_gen,
                                depth_limit,
                                snapshot_timeout,
                                http.clone(),
                                Arc::clone(&books),
                                Arc::clone(&instruments),
                                sender.clone(),
                                clock,
                                cancel.clone(),
                            );
                        }
                    }
                    BackpackWsMessage::Quote(quote) => {
                        let _ = sender.send(DataEvent::Data(Data::Quote(quote)));
                    }
                    BackpackWsMessage::Trade(trade) => {
                        let _ = sender.send(DataEvent::Data(Data::Trade(trade)));
                    }
                    BackpackWsMessage::MarkBundle {
                        instrument_id,
                        mark_price,
                        index_price,
                        funding_rate,
                    } => {
                        if mark_subs.contains(&instrument_id) {
                            let _ = sender.send(DataEvent::Data(Data::MarkPrice(mark_price)));
                        }
                        if index_subs.contains(&instrument_id) {
                            let _ = sender.send(DataEvent::Data(Data::IndexPrice(index_price)));
                        }
                        if funding_subs.contains(&instrument_id) {
                            let _ = sender.send(DataEvent::Data(Data::FundingRate(funding_rate)));
                        }
                    }
                    BackpackWsMessage::Depth(update) => {
                        let id = update.instrument_id;
                        let ts_event = update.ts_event;
                        let ts_init = update.ts_init;
                        // Emit under the book mutex (unbounded non-blocking send) so live deltas
                        // can never overtake snapshot publication after switching to `Synced`.
                        let resync_target = {
                            let mut guard = books.lock();
                            let Some(entry) = guard.get_mut(&id) else {
                                continue;
                            };
                            match entry.sync.apply_delta(update) {
                                DepthApplyOutcome::Buffered | DepthApplyOutcome::IgnoredStale => {
                                    None
                                }
                                DepthApplyOutcome::Applied(maybe_deltas) => {
                                    if entry.deltas_active
                                        && let Some(deltas) = maybe_deltas
                                    {
                                        let _ = sender.send(DataEvent::Data(Data::BookDeltas(
                                            Box::new(deltas),
                                        )));
                                    }
                                    if let Some(d) = entry.depth_limit
                                        && let Some(depth) =
                                            entry.sync.to_book_depth(d, ts_event, ts_init)
                                    {
                                        let _ = sender.send(DataEvent::Data(Data::BookDepth(
                                            Box::new(depth),
                                        )));
                                    }
                                    None
                                }
                                DepthApplyOutcome::NeedsResync {
                                    new_generation,
                                    reason,
                                } => {
                                    log::warn!(
                                        "Backpack depth resync triggered for {id} (gen={new_generation}): {reason}"
                                    );
                                    Some((entry.token, new_generation))
                                }
                            }
                        };

                        if let Some((token, next_gen)) = resync_target {
                            spawn_book_snapshot_recovery(
                                &spawner,
                                id,
                                token,
                                next_gen,
                                depth_limit,
                                snapshot_timeout,
                                http.clone(),
                                Arc::clone(&books),
                                Arc::clone(&instruments),
                                sender.clone(),
                                clock,
                                cancel.clone(),
                            );
                        }
                    }
                    BackpackWsMessage::OrderUpdate(_)
                    | BackpackWsMessage::PositionUpdate { .. }
                    | BackpackWsMessage::BalanceUpdate { .. } => {}
                }
            }
        });
    }

    fn ensure_mark_topic_subscribed(&self, instrument_id: InstrumentId) -> anyhow::Result<()> {
        let symbol = instrument_id_to_symbol(instrument_id)?;
        let topic = format!("markPrice.{symbol}");
        let ws = self.ws_client.clone();
        self.spawn_task(async move {
            if let Err(e) = ws.subscribe(vec![topic]).await {
                log::error!("Failed to subscribe Backpack markPrice for {instrument_id}: {e}");
            }
        });
        Ok(())
    }

    fn maybe_unsubscribe_mark_topic(&self, instrument_id: InstrumentId) -> anyhow::Result<()> {
        if self.mark_price_subs.contains(&instrument_id)
            || self.index_price_subs.contains(&instrument_id)
            || self.funding_rate_subs.contains(&instrument_id)
        {
            return Ok(());
        }
        let symbol = instrument_id_to_symbol(instrument_id)?;
        let topic = format!("markPrice.{symbol}");
        let ws = self.ws_client.clone();
        self.spawn_task(async move {
            if let Err(e) = ws.unsubscribe(vec![topic]).await {
                log::debug!("Failed to unsubscribe Backpack markPrice for {instrument_id}: {e}");
            }
        });
        Ok(())
    }
}

/// Single cancellation-aware, token- and generation-checked depth snapshot recovery loop owned by
/// the client's [`TaskGroup`]. Retries transient fetch failures, timeouts, and bridge failures
/// with bounded exponential backoff while honoring `book_snapshot_timeout_secs` (`None` disables).
#[expect(clippy::too_many_arguments)]
fn spawn_book_snapshot_recovery(
    spawner: &TaskSpawner,
    instrument_id: InstrumentId,
    token: u64,
    initial_generation: u64,
    depth_limit: u32,
    snapshot_timeout: Option<Duration>,
    http: BackpackHttpClient,
    books: Arc<Mutex<AHashMap<InstrumentId, BookSubscriptions>>>,
    instruments: Arc<AtomicMap<InstrumentId, InstrumentAny>>,
    sender: EventSender<DataEvent>,
    clock: &'static AtomicTime,
    cancel: CancellationToken,
) {
    if let Err(e) = spawner.spawn(run_book_snapshot_recovery(
        instrument_id,
        token,
        initial_generation,
        depth_limit,
        snapshot_timeout,
        http,
        books,
        instruments,
        sender,
        clock,
        cancel,
    )) {
        log::warn!(
            "Backpack data client failed to spawn snapshot recovery task for {instrument_id}: {e}"
        );
    }
}

#[expect(clippy::too_many_arguments)]
async fn run_book_snapshot_recovery(
    instrument_id: InstrumentId,
    token: u64,
    initial_generation: u64,
    depth_limit: u32,
    snapshot_timeout: Option<Duration>,
    http: BackpackHttpClient,
    books: Arc<Mutex<AHashMap<InstrumentId, BookSubscriptions>>>,
    instruments: Arc<AtomicMap<InstrumentId, InstrumentAny>>,
    sender: EventSender<DataEvent>,
    clock: &'static AtomicTime,
    cancel: CancellationToken,
) {
    const INITIAL_BACKOFF_MS: u64 = 250;
    const MAX_BACKOFF_MS: u64 = 5_000;

    let Ok(symbol) = instrument_id_to_symbol(instrument_id) else {
        log::error!("Invalid Backpack symbol for book snapshot: {instrument_id}");
        return;
    };
    let query = BackpackDepthQuery {
        symbol,
        limit: Some(depth_limit),
    };

    let mut target_gen = initial_generation;
    let mut backoff_ms = INITIAL_BACKOFF_MS;

    loop {
        if cancel.is_cancelled() {
            return;
        }
        {
            let guard = books.lock();
            let Some(entry) = guard.get(&instrument_id) else {
                return;
            };
            if entry.token != token
                || entry.sync.generation() != target_gen
                || entry.sync.is_synced()
            {
                return;
            }
        }

        let fetch_result = if let Some(timeout) = snapshot_timeout {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                res = tokio::time::timeout(timeout, http.raw().get_depth(&query)) => match res {
                    Ok(inner) => inner.map_err(|e| e.to_string()),
                    Err(_) => Err(format!("timed out after {}s", timeout.as_secs())),
                }
            }
        } else {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                res = http.raw().get_depth(&query) => res.map_err(|e| e.to_string()),
            }
        };

        let snapshot = match fetch_result {
            Ok(snap) => snap,
            Err(err_msg) => {
                log::warn!(
                    "Backpack depth snapshot fetch failed for {instrument_id} (gen={target_gen}): {err_msg}; retrying in {backoff_ms}ms"
                );
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    () = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = backoff_ms.saturating_mul(2).min(MAX_BACKOFF_MS);
                continue;
            }
        };

        let Some(instrument) = instruments.load().get(&instrument_id).cloned() else {
            log::warn!("Backpack instrument {instrument_id} not cached for depth snapshot");
            return;
        };

        let ts_init = clock.get_time_ns();
        // Apply snapshot and publish under the book mutex (unbounded non-blocking send) so
        // live WS deltas cannot overtake snapshot publication.
        let next_retry_gen = {
            let mut guard = books.lock();
            let Some(entry) = guard.get_mut(&instrument_id) else {
                return;
            };
            if entry.token != token
                || entry.sync.generation() != target_gen
                || entry.sync.is_synced()
            {
                return;
            }
            match entry
                .sync
                .apply_snapshot(target_gen, &snapshot, &instrument, ts_init)
            {
                Ok(Some(deltas)) => {
                    let ts_event = deltas.ts_event;
                    if entry.deltas_active {
                        let _ = sender.send(DataEvent::Data(Data::BookDeltas(Box::new(deltas))));
                    }
                    if let Some(d) = entry.depth_limit
                        && let Some(depth) = entry.sync.to_book_depth(d, ts_event, ts_init)
                    {
                        let _ = sender.send(DataEvent::Data(Data::BookDepth(Box::new(depth))));
                    }
                    return;
                }
                Ok(None) => return,
                Err(e) => {
                    let next_gen = entry.sync.generation();
                    log::warn!(
                        "Backpack depth snapshot bridge failed for {instrument_id} ({e}); retrying gen={next_gen} in {backoff_ms}ms"
                    );
                    Some(next_gen)
                }
            }
        };

        if let Some(next_gen) = next_retry_gen {
            target_gen = next_gen;
            tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
            }
            backoff_ms = backoff_ms.saturating_mul(2).min(MAX_BACKOFF_MS);
        } else {
            return;
        }
    }
}

fn nearest_depth_limit(requested: Option<usize>, default_limit: u32) -> u32 {
    let Some(req) = requested else {
        return default_limit;
    };
    let req_u32 = u32::try_from(req).unwrap_or(1_000);
    BACKPACK_VALID_DEPTH_LIMITS
        .iter()
        .copied()
        .find(|&limit| limit >= req_u32)
        .unwrap_or(1_000)
}

#[async_trait(?Send)]
impl DataClient for BackpackDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(*BACKPACK_VENUE)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        log::info!("Starting Backpack data client: {}", self.client_id);
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        log::info!("Stopping Backpack data client: {}", self.client_id);
        self.tasks.begin_shutdown();
        self.ws_client.request_shutdown();
        self.is_connected.store(false, Ordering::Release);
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.books.lock().clear();
        self.mark_price_subs.clear();
        self.index_price_subs.clear();
        self.funding_rate_subs.clear();
        self.is_connected.store(false, Ordering::Release);
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.tasks.abort();
        self.ws_client.request_shutdown();
        self.is_connected.store(false, Ordering::Release);
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.is_connected.load(Ordering::Acquire)
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.is_connected() {
            return Ok(());
        }

        if !self.tasks.is_open() {
            self.ws_client.disconnect().await;
            if let Err(e) = self
                .tasks
                .finish_shutdown(BACKPACK_DISCONNECT_TIMEOUT, BACKPACK_DISCONNECT_TIMEOUT)
                .await
            {
                log::warn!("Backpack data client prior shutdown drain ended with error: {e}");
            }
            self.tasks
                .start_generation()
                .map_err(|e| anyhow::anyhow!("failed to reopen Backpack data task group: {e}"))?;
        }
        self.cancellation_token = self.tasks.cancellation_token();

        let instruments = self.load_and_publish_instruments().await?;
        log::info!(
            "Backpack data client loaded {} USDC perpetual instruments",
            instruments.len()
        );

        self.ws_client
            .connect(self.cancellation_token.clone())
            .await?;

        if let Some(rx) = self.ws_client.take_receiver() {
            self.spawn_ws_consumer(rx);
        }

        if self.config.update_instruments_interval_mins > 0 {
            let interval = Duration::from_secs(self.config.update_instruments_interval_mins * 60);
            let http = self.http_client.clone();
            let ws = self.ws_client.clone();
            let provider_cfg = self.config.instrument_provider.clone();
            let instruments_map = Arc::clone(&self.instruments);
            let funding_map = Arc::clone(&self.funding_intervals_ms);
            let sender = self.data_sender.clone();
            let cancel = self.cancellation_token.clone();

            self.spawn_task(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => break,
                        _ = ticker.tick() => {
                            match http.request_instruments(&provider_cfg).await {
                                Ok(loaded) => {
                                    let mut map = AHashMap::with_capacity(loaded.len());
                                    for inst in &loaded {
                                        if let Some(ms) = http.funding_interval_ms(&inst.id()) {
                                            funding_map.insert(inst.id(), ms);
                                        }
                                        map.insert(inst.id(), inst.clone());
                                        let _ = sender.send(DataEvent::Data(Data::Instrument(Box::new(inst.clone()))));
                                    }
                                    instruments_map.store(map);
                                    ws.cache_instruments(&loaded, &funding_map);
                                }
                                Err(e) => log::warn!("Backpack periodic instrument refresh failed: {e}"),
                            }
                        }
                    }
                }
            });
        }

        self.is_connected.store(true, Ordering::Release);
        log::info!("Backpack data client connected: {}", self.client_id);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        if !self.is_connected() && !self.ws_client.is_active() && self.tasks.is_empty() {
            return Ok(());
        }
        self.tasks.begin_shutdown();
        self.ws_client.disconnect().await;
        if let Err(e) = self
            .tasks
            .finish_shutdown(BACKPACK_DISCONNECT_TIMEOUT, BACKPACK_DISCONNECT_TIMEOUT)
            .await
        {
            log::warn!("Backpack data client task shutdown finished with error: {e}");
        }
        self.books.lock().clear();
        self.is_connected.store(false, Ordering::Release);
        log::info!("Backpack data client disconnected: {}", self.client_id);
        Ok(())
    }

    fn subscribe_instruments(&mut self, _cmd: SubscribeInstruments) -> anyhow::Result<()> {
        let instruments = self.instruments.load();
        for inst in instruments.values() {
            let _ = self
                .data_sender
                .send(DataEvent::Data(Data::Instrument(Box::new(inst.clone()))));
        }
        Ok(())
    }

    fn subscribe_instrument(&mut self, cmd: SubscribeInstrument) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            if let Some(inst) = self.instruments.load().get(&instrument_id) {
                let _ = self
                    .data_sender
                    .send(DataEvent::Data(Data::Instrument(Box::new(inst.clone()))));
            }
            Ok(())
        })
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let symbol = instrument_id_to_symbol(instrument_id)?;
            let topic = format!("bookTicker.{symbol}");
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.subscribe(vec![topic]).await {
                    log::error!("Failed to subscribe Backpack quotes for {instrument_id}: {e}");
                }
            });
            Ok(())
        })
    }

    fn subscribe_trades(&mut self, cmd: SubscribeTrades) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let symbol = instrument_id_to_symbol(instrument_id)?;
            let topic = format!("trade.{symbol}");
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.subscribe(vec![topic]).await {
                    log::error!("Failed to subscribe Backpack trades for {instrument_id}: {e}");
                }
            });
            Ok(())
        })
    }

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        anyhow::ensure!(
            matches!(cmd.book_type, BookType::L2_MBP),
            "Backpack only supports BookType::L2_MBP for order book deltas, was {:?}",
            cmd.book_type
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let symbol = instrument_id_to_symbol(instrument_id)?;
            let (should_subscribe, token, snap_gen) = {
                let mut guard = self.books.lock();
                if let Some(entry) = guard.get_mut(&instrument_id) {
                    entry.deltas_active = true;
                    let g = entry.sync.reset();
                    (false, entry.token, g)
                } else {
                    let token = self.next_book_token.fetch_add(1, Ordering::Relaxed);
                    let sync = BackpackBookSync::new(instrument_id);
                    let g = sync.generation();
                    guard.insert(
                        instrument_id,
                        BookSubscriptions {
                            token,
                            sync,
                            deltas_active: true,
                            depth_limit: None,
                        },
                    );
                    (true, token, g)
                }
            };

            if should_subscribe {
                let topic = format!("depth.{symbol}");
                let ws = self.ws_client.clone();
                let http = self.http_client.clone();
                let books = Arc::clone(&self.books);
                let instruments = Arc::clone(&self.instruments);
                let sender = self.data_sender.clone();
                let depth_limit = self.config.depth_snapshot_limit;
                let snapshot_timeout = self.snapshot_timeout();
                let clock = self.clock;
                let cancel = self.cancellation_token.clone();

                // Gate snapshot publication on confirmed WS subscription; clean up entry on error.
                self.spawn_task(async move {
                    if let Err(e) = ws.subscribe(vec![topic]).await {
                        log::error!("Failed to subscribe Backpack depth for {instrument_id}: {e}");
                        let mut guard = books.lock();
                        if guard.get(&instrument_id).is_some_and(|b| b.token == token) {
                            guard.remove(&instrument_id);
                        }
                        return;
                    }
                    run_book_snapshot_recovery(
                        instrument_id,
                        token,
                        snap_gen,
                        depth_limit,
                        snapshot_timeout,
                        http,
                        books,
                        instruments,
                        sender,
                        clock,
                        cancel,
                    )
                    .await;
                });
            } else {
                self.trigger_book_snapshot(instrument_id, token, snap_gen);
            }
            Ok(())
        })
    }

    fn subscribe_book_depth(&mut self, cmd: SubscribeBookDepth) -> anyhow::Result<()> {
        anyhow::ensure!(
            matches!(cmd.book_type, BookType::L2_MBP),
            "Backpack only supports BookType::L2_MBP for order book depth, was {:?}",
            cmd.book_type
        );
        let depth = cmd.depth.map_or(10, std::num::NonZeroUsize::get);
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let symbol = instrument_id_to_symbol(instrument_id)?;
            let (should_subscribe, token, snap_gen) = {
                let mut guard = self.books.lock();
                if let Some(entry) = guard.get_mut(&instrument_id) {
                    entry.depth_limit = Some(depth);
                    let g = entry.sync.reset();
                    (false, entry.token, g)
                } else {
                    let token = self.next_book_token.fetch_add(1, Ordering::Relaxed);
                    let sync = BackpackBookSync::new(instrument_id);
                    let g = sync.generation();
                    guard.insert(
                        instrument_id,
                        BookSubscriptions {
                            token,
                            sync,
                            deltas_active: false,
                            depth_limit: Some(depth),
                        },
                    );
                    (true, token, g)
                }
            };

            if should_subscribe {
                let topic = format!("depth.{symbol}");
                let ws = self.ws_client.clone();
                let http = self.http_client.clone();
                let books = Arc::clone(&self.books);
                let instruments = Arc::clone(&self.instruments);
                let sender = self.data_sender.clone();
                let depth_limit = self.config.depth_snapshot_limit;
                let snapshot_timeout = self.snapshot_timeout();
                let clock = self.clock;
                let cancel = self.cancellation_token.clone();

                self.spawn_task(async move {
                    if let Err(e) = ws.subscribe(vec![topic]).await {
                        log::error!("Failed to subscribe Backpack depth for {instrument_id}: {e}");
                        let mut guard = books.lock();
                        if guard.get(&instrument_id).is_some_and(|b| b.token == token) {
                            guard.remove(&instrument_id);
                        }
                        return;
                    }
                    run_book_snapshot_recovery(
                        instrument_id,
                        token,
                        snap_gen,
                        depth_limit,
                        snapshot_timeout,
                        http,
                        books,
                        instruments,
                        sender,
                        clock,
                        cancel,
                    )
                    .await;
                });
            } else {
                self.trigger_book_snapshot(instrument_id, token, snap_gen);
            }
            Ok(())
        })
    }

    fn subscribe_mark_prices(&mut self, cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.mark_price_subs.insert(instrument_id);
            self.ensure_mark_topic_subscribed(instrument_id)
        })
    }

    fn subscribe_index_prices(&mut self, cmd: SubscribeIndexPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.index_price_subs.insert(instrument_id);
            self.ensure_mark_topic_subscribed(instrument_id)
        })
    }

    fn subscribe_funding_rates(&mut self, cmd: SubscribeFundingRates) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.funding_rate_subs.insert(instrument_id);
            self.ensure_mark_topic_subscribed(instrument_id)
        })
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let symbol = instrument_id_to_symbol(instrument_id)?;
            let topic = format!("bookTicker.{symbol}");
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                let _ = ws.unsubscribe(vec![topic]).await;
            });
            Ok(())
        })
    }

    fn unsubscribe_trades(&mut self, cmd: &UnsubscribeTrades) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let symbol = instrument_id_to_symbol(instrument_id)?;
            let topic = format!("trade.{symbol}");
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                let _ = ws.unsubscribe(vec![topic]).await;
            });
            Ok(())
        })
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let symbol = instrument_id_to_symbol(instrument_id)?;
            let should_unsub = {
                let mut guard = self.books.lock();
                if let Some(entry) = guard.get_mut(&instrument_id) {
                    entry.deltas_active = false;
                    if entry.depth_limit.is_none() {
                        guard.remove(&instrument_id);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            };
            if should_unsub {
                let topic = format!("depth.{symbol}");
                let ws = self.ws_client.clone();
                self.spawn_task(async move {
                    let _ = ws.unsubscribe(vec![topic]).await;
                });
            }
            Ok(())
        })
    }

    fn unsubscribe_book_depth(&mut self, cmd: &UnsubscribeBookDepth) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let symbol = instrument_id_to_symbol(instrument_id)?;
            let should_unsub = {
                let mut guard = self.books.lock();
                if let Some(entry) = guard.get_mut(&instrument_id) {
                    entry.depth_limit = None;
                    if entry.deltas_active {
                        false
                    } else {
                        guard.remove(&instrument_id);
                        true
                    }
                } else {
                    false
                }
            };
            if should_unsub {
                let topic = format!("depth.{symbol}");
                let ws = self.ws_client.clone();
                self.spawn_task(async move {
                    let _ = ws.unsubscribe(vec![topic]).await;
                });
            }
            Ok(())
        })
    }

    fn unsubscribe_mark_prices(&mut self, cmd: &UnsubscribeMarkPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.mark_price_subs.remove(&instrument_id);
            self.maybe_unsubscribe_mark_topic(instrument_id)
        })
    }

    fn unsubscribe_index_prices(&mut self, cmd: &UnsubscribeIndexPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.index_price_subs.remove(&instrument_id);
            self.maybe_unsubscribe_mark_topic(instrument_id)
        })
    }

    fn unsubscribe_funding_rates(&mut self, cmd: &UnsubscribeFundingRates) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.funding_rate_subs.remove(&instrument_id);
            self.maybe_unsubscribe_mark_topic(instrument_id)
        })
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        let http = self.http_client.clone();
        let provider_cfg = self.config.instrument_provider.clone();
        let sender = self.data_sender.clone();
        let client_id = self.client_id;
        let clock = self.clock;

        self.spawn_task(async move {
            match http.request_instruments(&provider_cfg).await {
                Ok(data) => {
                    let resp = DataResponse::Instruments(InstrumentsResponse::new(
                        request.request_id,
                        client_id,
                        *BACKPACK_VENUE,
                        data,
                        None,
                        None,
                        clock.get_time_ns(),
                        request.params,
                    ));
                    let _ = sender.send(DataEvent::Response(resp));
                }
                Err(e) => log::error!("Backpack request_instruments failed: {e}"),
            }
        });
        Ok(())
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let instrument_id = *request
            .instrument_ids
            .first()
            .ok_or_else(|| anyhow::anyhow!("RequestInstrument missing instrument_id"))?;
        let http = self.http_client.clone();
        let provider_cfg = self.config.instrument_provider.clone();
        let sender = self.data_sender.clone();
        let client_id = self.client_id;
        let clock = self.clock;

        self.spawn_task(async move {
            let inst = if let Some(cached) = http.get_instrument(&instrument_id) {
                Some(cached)
            } else {
                http.request_instruments(&provider_cfg)
                    .await
                    .ok()
                    .and_then(|list| list.into_iter().find(|i| i.id() == instrument_id))
            };
            if let Some(inst) = inst {
                let resp = DataResponse::Instrument(Box::new(InstrumentResponse::new(
                    request.request_id,
                    client_id,
                    instrument_id,
                    inst,
                    None,
                    None,
                    clock.get_time_ns(),
                    request.params,
                )));
                let _ = sender.send(DataEvent::Response(resp));
            } else {
                log::warn!("Backpack instrument not found for request: {instrument_id}");
            }
        });
        Ok(())
    }

    fn request_book_snapshot(&self, request: RequestBookSnapshot) -> anyhow::Result<()> {
        let instrument_id = *request
            .instrument_ids
            .first()
            .ok_or_else(|| anyhow::anyhow!("RequestBookSnapshot missing instrument_id"))?;
        let symbol = instrument_id_to_symbol(instrument_id)?;
        let limit = nearest_depth_limit(
            request.depth.map(std::num::NonZeroUsize::get),
            self.config.depth_snapshot_limit,
        );
        let http = self.http_client.clone();
        let instruments = Arc::clone(&self.instruments);
        let sender = self.data_sender.clone();
        let client_id = self.client_id;
        let clock = self.clock;

        self.spawn_task(async move {
            let Some(inst) = instruments.load().get(&instrument_id).cloned() else {
                log::error!("Backpack instrument {instrument_id} not cached for book snapshot");
                return;
            };
            let query = BackpackDepthQuery {
                symbol,
                limit: Some(limit),
            };
            match http.raw().get_depth(&query).await {
                Ok(snapshot) => {
                    let ts_init = clock.get_time_ns();
                    match parse_depth_snapshot_deltas(&snapshot, &inst, ts_init) {
                        Ok(deltas) => {
                            let mut book = OrderBook::new(instrument_id, BookType::L2_MBP);
                            if let Err(e) = book.apply_deltas(&deltas) {
                                log::error!("Failed to apply Backpack snapshot to OrderBook: {e}");
                                return;
                            }
                            let resp = DataResponse::Book(BookResponse::new(
                                request.request_id,
                                client_id,
                                instrument_id,
                                book,
                                None,
                                None,
                                ts_init,
                                request.params,
                            ));
                            let _ = sender.send(DataEvent::Response(resp));
                        }
                        Err(e) => log::error!("Failed to parse Backpack depth snapshot: {e}"),
                    }
                }
                Err(e) => log::error!("Backpack request_book_snapshot failed: {e}"),
            }
        });
        Ok(())
    }

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        let instrument_id = *request
            .instrument_ids
            .first()
            .ok_or_else(|| anyhow::anyhow!("RequestTrades missing instrument_id"))?;
        let symbol = instrument_id_to_symbol(instrument_id)?;
        let limit = request
            .limit
            .map(|n| u32::try_from(n.get()).unwrap_or(1_000));
        let http = self.http_client.clone();
        let instruments = Arc::clone(&self.instruments);
        let sender = self.data_sender.clone();
        let client_id = self.client_id;
        let clock = self.clock;

        self.spawn_task(async move {
            let Some(inst) = instruments.load().get(&instrument_id).cloned() else {
                return;
            };
            match http.raw().get_trades(&symbol, limit).await {
                Ok(raw_trades) => {
                    let ts_init = clock.get_time_ns();
                    let trades: Vec<_> = raw_trades
                        .iter()
                        .filter_map(|t| parse_rest_trade(t, &inst, ts_init).ok())
                        .collect();
                    let resp = DataResponse::Trades(TradesResponse::new(
                        request.request_id,
                        client_id,
                        instrument_id,
                        trades,
                        None,
                        None,
                        ts_init,
                        request.params,
                    ));
                    let _ = sender.send(DataEvent::Response(resp));
                }
                Err(e) => log::error!("Backpack request_trades failed: {e}"),
            }
        });
        Ok(())
    }

    fn request_funding_rates(&self, request: RequestFundingRates) -> anyhow::Result<()> {
        let instrument_id = *request
            .instrument_ids
            .first()
            .ok_or_else(|| anyhow::anyhow!("RequestFundingRates missing instrument_id"))?;
        let symbol = instrument_id_to_symbol(instrument_id)?;
        let limit = request
            .limit
            .map(|n| u32::try_from(n.get()).unwrap_or(1_000));
        let http = self.http_client.clone();
        let funding_intervals = Arc::clone(&self.funding_intervals_ms);
        let sender = self.data_sender.clone();
        let client_id = self.client_id;
        let clock = self.clock;

        self.spawn_task(async move {
            match http.raw().get_funding_rates(&symbol, limit).await {
                Ok(raw_rates) => {
                    let ts_init = clock.get_time_ns();
                    let interval = funding_intervals.get(&instrument_id).map(|e| *e);
                    let rates: Vec<_> = raw_rates
                        .iter()
                        .filter_map(|r| {
                            parse_rest_funding_rate(r, instrument_id, interval, ts_init).ok()
                        })
                        .collect();
                    let resp = DataResponse::FundingRates(FundingRatesResponse::new(
                        request.request_id,
                        client_id,
                        instrument_id,
                        rates,
                        None,
                        None,
                        ts_init,
                        request.params,
                    ));
                    let _ = sender.send(DataEvent::Response(resp));
                }
                Err(e) => log::error!("Backpack request_funding_rates failed: {e}"),
            }
        });
        Ok(())
    }
}
