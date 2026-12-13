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

//! Live market-data client for Aster DEX.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use ahash::AHashMap;
use anyhow::Context;
use async_trait::async_trait;
use nautilus_common::{
    cache::InstrumentLookupError,
    clients::{DataClient, execute_bar_subscriptions, execute_instrument_subscriptions},
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            BarsResponse, BookResponse, DataResponse, FundingRatesResponse, InstrumentResponse,
            InstrumentsResponse, RequestBars, RequestBookDepth, RequestBookSnapshot,
            RequestFundingRates, RequestInstrument, RequestInstruments, RequestTrades,
            SubscribeBars, SubscribeBookDeltas, SubscribeBookDepth, SubscribeFundingRates,
            SubscribeIndexPrices, SubscribeInstrument, SubscribeInstruments, SubscribeMarkPrices,
            SubscribeQuotes, SubscribeTrades, TradesResponse, UnsubscribeBars,
            UnsubscribeBookDeltas, UnsubscribeBookDepth, UnsubscribeFundingRates,
            UnsubscribeIndexPrices, UnsubscribeMarkPrices, UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
};
use nautilus_core::{
    UnixNanos,
    datetime::datetime_to_unix_nanos,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_model::{
    data::{Data, OrderBookDeltas},
    enums::{AggregationSource, BookType},
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
    orderbook::OrderBook,
};
use parking_lot::{Mutex, RwLock};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use ustr::Ustr;

use crate::{
    book::sync::{AsterBookSync, AsterDepthDiff},
    common::{
        enums::AsterKlineInterval,
        parse::{AsterInstrumentSelector, millis_to_nanos, parse_aster_instrument},
        symbol::{format_aster_stream_symbol, format_aster_symbol, format_instrument_id},
    },
    config::AsterDataClientConfig,
    http::AsterHttpClient,
    websocket::{
        AsterMarketWsClient,
        messages::AsterMarketWsMessage,
        parse::{
            parse_book_ticker, parse_depth_diff, parse_depth_snapshot, parse_mark_price,
            parse_rest_agg_trade, parse_rest_funding_rate, parse_rest_kline, parse_ws_agg_trade,
            parse_ws_kline,
        },
    },
};

const DEFAULT_DEPTH_SNAPSHOT_LIMIT: u32 = 1_000;

#[derive(Clone, Copy, Debug, Default)]
struct MarkStreamInterests {
    mark_price: bool,
    index_price: bool,
    funding_rate: bool,
}

impl MarkStreamInterests {
    const fn any(self) -> bool {
        self.mark_price || self.index_price || self.funding_rate
    }
}

#[derive(Debug, Default)]
struct InstrumentStore {
    by_id: AHashMap<InstrumentId, InstrumentAny>,
    by_symbol: AHashMap<Ustr, InstrumentAny>,
}

impl InstrumentStore {
    fn insert(&mut self, instrument: InstrumentAny) {
        self.by_symbol
            .insert(instrument.raw_symbol().inner(), instrument.clone());
        self.by_id.insert(instrument.id(), instrument);
    }

    fn get_by_id(&self, id: &InstrumentId) -> Option<InstrumentAny> {
        self.by_id.get(id).cloned()
    }

    fn get_by_symbol(&self, symbol: &Ustr) -> Option<InstrumentAny> {
        self.by_symbol.get(symbol).cloned()
    }

    fn all(&self) -> Vec<InstrumentAny> {
        self.by_id.values().cloned().collect()
    }
}

#[derive(Debug)]
struct CompletedBookSnapshot {
    instrument: InstrumentAny,
    generation: u64,
    last_update_id: u64,
    deltas: OrderBookDeltas,
}

/// Live market-data client for Aster USD-M perpetuals.
#[derive(Debug)]
pub struct AsterDataClient {
    clock: &'static AtomicTime,
    client_id: ClientId,
    venue: Venue,
    config: AsterDataClientConfig,
    selector: AsterInstrumentSelector,
    http_client: AsterHttpClient,
    ws_client: AsterMarketWsClient,
    data_sender: EventSender<DataEvent>,
    instruments: Arc<RwLock<InstrumentStore>>,
    book_sync: Arc<AsterBookSync>,
    snapshot_tx: Arc<Mutex<Option<mpsc::UnboundedSender<CompletedBookSnapshot>>>>,
    mark_interests: Arc<Mutex<AHashMap<InstrumentId, MarkStreamInterests>>>,
    is_connected: AtomicBool,
    cancellation_token: CancellationToken,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl AsterDataClient {
    /// Creates a new [`AsterDataClient`].
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid or the HTTP client cannot be built.
    pub fn new(client_id: ClientId, config: AsterDataClientConfig) -> anyhow::Result<Self> {
        let venue = config.resolved_venue();
        let selector = AsterInstrumentSelector::new(&config.instrument_provider, venue)?;
        let proxy_url = config
            .proxy_url
            .as_ref()
            .map(|s| s.expose_secret().to_owned());

        let http_client = AsterHttpClient::new(
            &config.resolved_http_url(),
            None,
            Some(config.http_timeout_secs),
            proxy_url.clone(),
        )
        .context("failed to build Aster data HTTP client")?;

        let ws_client = AsterMarketWsClient::new(
            &config.resolved_ws_url(),
            proxy_url,
            config.ws_heartbeat_secs,
            config.ws_connect_timeout_secs,
            config.transport_backend,
        );

        Ok(Self {
            clock: get_atomic_clock_realtime(),
            client_id,
            venue,
            config,
            selector,
            http_client,
            ws_client,
            data_sender: get_data_event_sender(),
            instruments: Arc::new(RwLock::new(InstrumentStore::default())),
            book_sync: Arc::new(AsterBookSync::new()),
            snapshot_tx: Arc::new(Mutex::new(None)),
            mark_interests: Arc::new(Mutex::new(AHashMap::new())),
            is_connected: AtomicBool::new(false),
            cancellation_token: CancellationToken::new(),
            tasks: Mutex::new(Vec::new()),
        })
    }

    fn spawn_task<F>(&self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let handle = tokio::spawn(fut);
        let mut guard = self.tasks.lock();
        guard.retain(|h| !h.is_finished());
        guard.push(handle);
    }

    async fn load_and_publish_instruments(&self) -> anyhow::Result<Vec<InstrumentAny>> {
        if !self.selector.should_fetch_exchange_info() {
            log::warn!(
                "AsterDataClient has load_all=false and no load_ids; skipping exchangeInfo fetch \
                 to avoid unnecessary rate-limited calls"
            );
            return Ok(Vec::new());
        }

        if self.selector.load_all() {
            log::warn!(
                "AsterDataClient is loading all symbols from exchangeInfo; prefer explicit \
                 `load_ids` because Aster aggressively rate-limits exchangeInfo"
            );
        }

        let loaded = fetch_filtered_instruments(
            &self.http_client,
            &self.selector,
            self.venue,
            self.config.instrument_provider.log_warnings,
            self.clock.get_time_ns(),
        )
        .await?;

        {
            let mut store = self.instruments.write();
            for instrument in &loaded {
                store.insert(instrument.clone());
            }
        }

        for instrument in &loaded {
            send_data(
                &self.data_sender,
                Data::Instrument(Box::new(instrument.clone())),
            );
        }

        Ok(loaded)
    }

    fn spawn_ws_dispatch(
        &self,
        mut rx: mpsc::UnboundedReceiver<AsterMarketWsMessage>,
    ) -> mpsc::UnboundedSender<CompletedBookSnapshot> {
        let (snap_tx, mut snap_rx) = mpsc::unbounded_channel::<CompletedBookSnapshot>();
        *self.snapshot_tx.lock() = Some(snap_tx.clone());

        let instruments = Arc::clone(&self.instruments);
        let book_sync = Arc::clone(&self.book_sync);
        let mark_interests = Arc::clone(&self.mark_interests);
        let http = self.http_client.clone();
        let sender = self.data_sender.clone();
        let clock = self.clock;
        let cancel = self.cancellation_token.clone();
        let snap_tx_loop = snap_tx.clone();

        self.spawn_task(async move {
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    maybe_snap = snap_rx.recv() => {
                        let Some(completed) = maybe_snap else {
                            break;
                        };
                        let instrument_id = completed.instrument.id();
                        let outcome = book_sync.apply_snapshot(
                            instrument_id,
                            completed.generation,
                            completed.last_update_id,
                            completed.deltas,
                        );
                        for batch in outcome.emit {
                            send_data(&sender, Data::BookDeltas(Box::new(batch)));
                        }
                        if let Some(next_gen) = outcome.fetch_snapshot_gen {
                            spawn_book_snapshot_fetch(
                                http.clone(),
                                Arc::clone(&book_sync),
                                snap_tx_loop.clone(),
                                completed.instrument,
                                next_gen,
                                clock,
                                cancel.clone(),
                            );
                        }
                    }
                    maybe = rx.recv() => {
                        let Some(message) = maybe else {
                            break;
                        };

                        let ts_init = clock.get_time_ns();
                        match message {
                            AsterMarketWsMessage::BookTicker(msg) => {
                                let Some(instrument) = instruments.read().get_by_symbol(&msg.symbol) else {
                                    continue;
                                };
                                match parse_book_ticker(&msg, &instrument, ts_init) {
                                    Ok(quote) => send_data(&sender, Data::Quote(quote)),
                                    Err(e) => log::warn!("Failed to parse Aster bookTicker: {e}"),
                                }
                            }
                            AsterMarketWsMessage::AggTrade(msg) => {
                                let Some(instrument) = instruments.read().get_by_symbol(&msg.symbol) else {
                                    continue;
                                };
                                match parse_ws_agg_trade(&msg, &instrument, ts_init) {
                                    Ok(trade) => send_data(&sender, Data::Trade(trade)),
                                    Err(e) => log::warn!("Failed to parse Aster aggTrade: {e}"),
                                }
                            }
                            AsterMarketWsMessage::DepthUpdate(msg) => {
                                let Some(instrument) = instruments.read().get_by_symbol(&msg.symbol) else {
                                    continue;
                                };
                                let instrument_id = instrument.id();
                                let deltas = match parse_depth_diff(&msg, &instrument, ts_init) {
                                    Ok(d) => d,
                                    Err(e) => {
                                        log::warn!("Failed to parse Aster depth diff: {e}");
                                        continue;
                                    }
                                };
                                let diff = AsterDepthDiff {
                                    first_update_id: msg.first_update_id,
                                    final_update_id: msg.final_update_id,
                                    prev_final_update_id: msg.prev_final_update_id,
                                    deltas,
                                };
                                let outcome = book_sync.handle_diff(instrument_id, diff);
                                for batch in outcome.emit {
                                    send_data(&sender, Data::BookDeltas(Box::new(batch)));
                                }
                                if let Some(generation) = outcome.fetch_snapshot_gen {
                                    spawn_book_snapshot_fetch(
                                        http.clone(),
                                        Arc::clone(&book_sync),
                                        snap_tx_loop.clone(),
                                        instrument,
                                        generation,
                                        clock,
                                        cancel.clone(),
                                    );
                                }
                            }
                            AsterMarketWsMessage::MarkPrice(msg) => {
                                let Some(instrument) = instruments.read().get_by_symbol(&msg.symbol) else {
                                    continue;
                                };
                                let interests = mark_interests
                                    .lock()
                                    .get(&instrument.id())
                                    .copied()
                                    .unwrap_or_default();
                                if !interests.any() {
                                    continue;
                                }
                                match parse_mark_price(&msg, &instrument, ts_init) {
                                    Ok((mark, index, funding)) => {
                                        if interests.mark_price {
                                            send_data(&sender, Data::MarkPrice(mark));
                                        }
                                        if interests.index_price {
                                            send_data(&sender, Data::IndexPrice(index));
                                        }
                                        if interests.funding_rate {
                                            send_data(&sender, Data::FundingRate(funding));
                                        }
                                    }
                                    Err(e) => log::warn!("Failed to parse Aster markPriceUpdate: {e}"),
                                }
                            }
                            AsterMarketWsMessage::Kline(msg) => {
                                let Some(instrument) = instruments.read().get_by_symbol(&msg.symbol) else {
                                    continue;
                                };
                                match parse_ws_kline(&msg, &instrument, ts_init) {
                                    Ok(Some(bar)) => send_data(&sender, Data::Bar(bar)),
                                    Ok(None) => {}
                                    Err(e) => log::warn!("Failed to parse Aster kline: {e}"),
                                }
                            }
                            AsterMarketWsMessage::Reconnected => {
                                let to_recover = book_sync.reset_all_on_reconnect();
                                for (instrument_id, generation) in to_recover {
                                    if let Some(instrument) = instruments.read().get_by_id(&instrument_id) {
                                        spawn_book_snapshot_fetch(
                                            http.clone(),
                                            Arc::clone(&book_sync),
                                            snap_tx_loop.clone(),
                                            instrument,
                                            generation,
                                            clock,
                                            cancel.clone(),
                                        );
                                    }
                                }
                            }
                            AsterMarketWsMessage::Error { code, msg } => {
                                log::error!("Aster market WebSocket error {code}: {msg}");
                            }
                        }
                    }
                }
            }
        });

        snap_tx
    }

    fn update_mark_interest<F>(&self, instrument_id: InstrumentId, update: F)
    where
        F: FnOnce(&mut MarkStreamInterests),
    {
        let (was_active, now_active) = {
            let mut guard = self.mark_interests.lock();
            let entry = guard.entry(instrument_id).or_default();
            let before = entry.any();
            update(entry);
            let after = entry.any();
            if !after {
                guard.remove(&instrument_id);
            }
            (before, after)
        };

        if !was_active && now_active {
            let stream = format!(
                "{}@markPrice@1s",
                format_aster_stream_symbol(&instrument_id)
            );
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.subscribe_streams(vec![stream]).await {
                    log::error!("Failed to subscribe to Aster markPrice stream: {e}");
                }
            });
        } else if was_active && !now_active {
            let stream = format!(
                "{}@markPrice@1s",
                format_aster_stream_symbol(&instrument_id)
            );
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.unsubscribe_streams(vec![stream]).await {
                    log::error!("Failed to unsubscribe from Aster markPrice stream: {e}");
                }
            });
        }
    }
}

#[async_trait(?Send)]
impl DataClient for AsterDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(self.venue)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        log::info!(
            "Starting Aster data client: client_id={}, venue={}, environment={}",
            self.client_id,
            self.venue,
            self.config.environment,
        );
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        log::info!("Stopping Aster data client {}", self.client_id);
        self.cancellation_token.cancel();
        self.snapshot_tx.lock().take();
        self.ws_client.stop_nonblocking();
        for handle in self.tasks.lock().drain(..) {
            handle.abort();
        }
        self.is_connected.store(false, Ordering::Release);
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.book_sync.clear();
        self.mark_interests.lock().clear();
        self.ws_client.clear_subscriptions();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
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

        self.cancellation_token = CancellationToken::new();
        self.load_and_publish_instruments().await?;

        let rx = self
            .ws_client
            .connect()
            .await
            .context("failed to connect Aster market WebSocket")?;
        let snap_tx = self.spawn_ws_dispatch(rx);

        // Re-seed fresh snapshots for any depth subscriptions retained across disconnect/connect.
        let retained_books = self.book_sync.reset_all_on_reconnect();
        for (instrument_id, generation) in retained_books {
            if let Some(instrument) = self.instruments.read().get_by_id(&instrument_id) {
                spawn_book_snapshot_fetch(
                    self.http_client.clone(),
                    Arc::clone(&self.book_sync),
                    snap_tx.clone(),
                    instrument,
                    generation,
                    self.clock,
                    self.cancellation_token.clone(),
                );
            }
        }

        // Periodic refresh is disabled by default (0) to respect Aster exchangeInfo rate limits.
        if self.config.update_instruments_interval_mins > 0
            && self.selector.should_fetch_exchange_info()
        {
            let interval = Duration::from_secs(self.config.update_instruments_interval_mins * 60);
            let http = self.http_client.clone();
            let selector = self.selector.clone();
            let venue = self.venue;
            let log_warnings = self.config.instrument_provider.log_warnings;
            let instruments = Arc::clone(&self.instruments);
            let sender = self.data_sender.clone();
            let clock = self.clock;
            let cancel = self.cancellation_token.clone();

            self.spawn_task(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        () = cancel.cancelled() => break,
                        _ = ticker.tick() => {
                            match fetch_filtered_instruments(
                                &http,
                                &selector,
                                venue,
                                log_warnings,
                                clock.get_time_ns(),
                            )
                            .await
                            {
                                Ok(loaded) => {
                                    {
                                        let mut store = instruments.write();
                                        for inst in &loaded {
                                            store.insert(inst.clone());
                                        }
                                    }
                                    for inst in loaded {
                                        send_data(&sender, Data::Instrument(Box::new(inst)));
                                    }
                                }
                                Err(e) => {
                                    log::warn!("Aster periodic instrument refresh failed: {e}");
                                }
                            }
                        }
                    }
                }
            });
        }

        self.is_connected.store(true, Ordering::Release);
        log::info!("Aster data client connected: {}", self.client_id);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        let was_connected = self.is_connected.swap(false, Ordering::AcqRel);
        if was_connected {
            log::info!("Disconnecting Aster data client {}", self.client_id);
        }
        self.cancellation_token.cancel();
        self.snapshot_tx.lock().take();
        self.ws_client.disconnect().await;
        let handles: Vec<_> = self.tasks.lock().drain(..).collect();
        for handle in handles {
            handle.abort();
            let _ = handle.await;
        }
        if was_connected {
            log::info!("Aster data client disconnected: {}", self.client_id);
        }
        Ok(())
    }

    fn subscribe_instruments(&mut self, _cmd: SubscribeInstruments) -> anyhow::Result<()> {
        Ok(())
    }

    fn subscribe_instrument(&mut self, _cmd: SubscribeInstrument) -> anyhow::Result<()> {
        Ok(())
    }

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.book_type == BookType::L2_MBP,
            "Aster only supports L2_MBP order book deltas, received {:?}",
            cmd.book_type,
        );

        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let instrument = self
                .instruments
                .read()
                .get_by_id(&instrument_id)
                .ok_or_else(|| InstrumentLookupError::not_found(instrument_id))?;

            let generation = self.book_sync.subscribe(instrument_id);
            let stream = format!("{}@depth@100ms", format_aster_stream_symbol(&instrument_id));
            let ws = self.ws_client.clone();
            let http = self.http_client.clone();
            let book_sync = Arc::clone(&self.book_sync);
            let snapshot_tx = Arc::clone(&self.snapshot_tx);
            let clock = self.clock;
            let cancel = self.cancellation_token.clone();

            self.spawn_task(async move {
                if let Err(e) = ws.subscribe_streams(vec![stream]).await {
                    log::error!(
                        "Failed to subscribe to Aster depth stream for {instrument_id}: {e}"
                    );
                    book_sync.fail_snapshot(instrument_id, generation);
                    return;
                }
                if let Some(snap_tx) = snapshot_tx.lock().clone() {
                    spawn_book_snapshot_fetch(
                        http, book_sync, snap_tx, instrument, generation, clock, cancel,
                    );
                } else {
                    book_sync.fail_snapshot(instrument_id, generation);
                }
            });
            Ok(())
        })
    }

    fn subscribe_book_depth(&mut self, cmd: SubscribeBookDepth) -> anyhow::Result<()> {
        // Aster domain rule (1): Aster does not offer a depth10 partial book depth subscription.
        anyhow::bail!(
            "Aster does not support depth10 / partial book depth subscriptions ({:?}); \
             subscribe to order book deltas instead",
            cmd.instrument_ids
        )
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.book_sync.remove(&instrument_id);
            let stream = format!("{}@depth@100ms", format_aster_stream_symbol(&instrument_id));
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.unsubscribe_streams(vec![stream]).await {
                    log::error!("Failed to unsubscribe Aster depth stream: {e}");
                }
            });
            Ok(())
        })
    }

    fn unsubscribe_book_depth(&mut self, _cmd: &UnsubscribeBookDepth) -> anyhow::Result<()> {
        Ok(())
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            if self.instruments.read().get_by_id(&instrument_id).is_none() {
                return Err(InstrumentLookupError::not_found(instrument_id).into());
            }
            let stream = format!("{}@bookTicker", format_aster_stream_symbol(&instrument_id));
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.subscribe_streams(vec![stream]).await {
                    log::error!("Failed to subscribe to Aster bookTicker: {e}");
                }
            });
            Ok(())
        })
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let stream = format!("{}@bookTicker", format_aster_stream_symbol(&instrument_id));
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.unsubscribe_streams(vec![stream]).await {
                    log::error!("Failed to unsubscribe Aster bookTicker: {e}");
                }
            });
            Ok(())
        })
    }

    fn subscribe_trades(&mut self, cmd: SubscribeTrades) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            if self.instruments.read().get_by_id(&instrument_id).is_none() {
                return Err(InstrumentLookupError::not_found(instrument_id).into());
            }
            let stream = format!("{}@aggTrade", format_aster_stream_symbol(&instrument_id));
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.subscribe_streams(vec![stream]).await {
                    log::error!("Failed to subscribe to Aster aggTrade: {e}");
                }
            });
            Ok(())
        })
    }

    fn unsubscribe_trades(&mut self, cmd: &UnsubscribeTrades) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let stream = format!("{}@aggTrade", format_aster_stream_symbol(&instrument_id));
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.unsubscribe_streams(vec![stream]).await {
                    log::error!("Failed to unsubscribe Aster aggTrade: {e}");
                }
            });
            Ok(())
        })
    }

    fn subscribe_mark_prices(&mut self, cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            if self.instruments.read().get_by_id(&instrument_id).is_none() {
                return Err(InstrumentLookupError::not_found(instrument_id).into());
            }
            self.update_mark_interest(instrument_id, |i| i.mark_price = true);
            Ok(())
        })
    }

    fn unsubscribe_mark_prices(&mut self, cmd: &UnsubscribeMarkPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.update_mark_interest(instrument_id, |i| i.mark_price = false);
            Ok(())
        })
    }

    fn subscribe_index_prices(&mut self, cmd: SubscribeIndexPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            if self.instruments.read().get_by_id(&instrument_id).is_none() {
                return Err(InstrumentLookupError::not_found(instrument_id).into());
            }
            self.update_mark_interest(instrument_id, |i| i.index_price = true);
            Ok(())
        })
    }

    fn unsubscribe_index_prices(&mut self, cmd: &UnsubscribeIndexPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.update_mark_interest(instrument_id, |i| i.index_price = false);
            Ok(())
        })
    }

    fn subscribe_funding_rates(&mut self, cmd: SubscribeFundingRates) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            if self.instruments.read().get_by_id(&instrument_id).is_none() {
                return Err(InstrumentLookupError::not_found(instrument_id).into());
            }
            self.update_mark_interest(instrument_id, |i| i.funding_rate = true);
            Ok(())
        })
    }

    fn unsubscribe_funding_rates(&mut self, cmd: &UnsubscribeFundingRates) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            self.update_mark_interest(instrument_id, |i| i.funding_rate = false);
            Ok(())
        })
    }

    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        execute_bar_subscriptions(&cmd.bar_types, |bar_type| {
            anyhow::ensure!(
                bar_type.aggregation_source() == AggregationSource::External,
                "Aster klines only support EXTERNAL aggregation source, received {bar_type}"
            );
            let interval = AsterKlineInterval::try_from_bar_spec(bar_type.spec())?;
            let instrument_id = bar_type.instrument_id();
            if self.instruments.read().get_by_id(&instrument_id).is_none() {
                return Err(InstrumentLookupError::not_found(instrument_id).into());
            }
            let stream = format!(
                "{}@kline_{interval}",
                format_aster_stream_symbol(&instrument_id)
            );
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.subscribe_streams(vec![stream]).await {
                    log::error!("Failed to subscribe to Aster kline stream: {e}");
                }
            });
            Ok(())
        })
    }

    fn unsubscribe_bars(&mut self, cmd: &UnsubscribeBars) -> anyhow::Result<()> {
        execute_bar_subscriptions(&cmd.bar_types, |bar_type| {
            let interval = AsterKlineInterval::try_from_bar_spec(bar_type.spec())?;
            let instrument_id = bar_type.instrument_id();
            let stream = format!(
                "{}@kline_{interval}",
                format_aster_stream_symbol(&instrument_id)
            );
            let ws = self.ws_client.clone();
            self.spawn_task(async move {
                if let Err(e) = ws.unsubscribe_streams(vec![stream]).await {
                    log::error!("Failed to unsubscribe Aster kline stream: {e}");
                }
            });
            Ok(())
        })
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        let http = self.http_client.clone();
        let selector = self.selector.clone();
        let venue = self.venue;
        let log_warnings = self.config.instrument_provider.log_warnings;
        let instruments_store = Arc::clone(&self.instruments);
        let sender = self.data_sender.clone();
        let request_id = request.request_id;
        let client_id = request.client_id.unwrap_or(self.client_id);
        let start_nanos = datetime_to_unix_nanos(request.start);
        let end_nanos = datetime_to_unix_nanos(request.end);
        let params = request.params;
        let clock = self.clock;

        self.spawn_task(async move {
            let loaded = if selector.should_fetch_exchange_info() {
                match fetch_filtered_instruments(
                    &http,
                    &selector,
                    venue,
                    log_warnings,
                    clock.get_time_ns(),
                )
                .await
                {
                    Ok(v) => v,
                    Err(e) => {
                        log::error!("Aster request_instruments failed: {e}");
                        return;
                    }
                }
            } else {
                instruments_store.read().all()
            };

            {
                let mut store = instruments_store.write();
                for inst in &loaded {
                    store.insert(inst.clone());
                }
            }
            for inst in &loaded {
                send_data(&sender, Data::Instrument(Box::new(inst.clone())));
            }

            let response = DataResponse::Instruments(InstrumentsResponse::new(
                request_id,
                client_id,
                venue,
                loaded,
                start_nanos,
                end_nanos,
                clock.get_time_ns(),
                params,
            ));
            let _ = sender.send(DataEvent::Response(response));
        });

        Ok(())
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let instrument_id = request.single_instrument_id()?;
        let http = self.http_client.clone();
        let venue = self.venue;
        let instruments_store = Arc::clone(&self.instruments);
        let sender = self.data_sender.clone();
        let request_id = request.request_id;
        let client_id = request.client_id.unwrap_or(self.client_id);
        let start_nanos = datetime_to_unix_nanos(request.start);
        let end_nanos = datetime_to_unix_nanos(request.end);
        let params = request.params;
        let clock = self.clock;

        self.spawn_task(async move {
            let cached = instruments_store.read().get_by_id(&instrument_id);
            let instrument = match cached {
                Some(inst) => inst,
                None => {
                    let info = match http.fetch_exchange_info().await {
                        Ok(info) => info,
                        Err(e) => {
                            log::error!("Aster request_instrument {instrument_id} failed: {e}");
                            return;
                        }
                    };
                    let ts_event = millis_to_nanos(info.server_time);
                    let ts_init = clock.get_time_ns();
                    let target_raw = format_aster_symbol(&instrument_id);
                    let Some(sym) = info
                        .symbols
                        .iter()
                        .find(|s| s.symbol.as_str() == target_raw)
                    else {
                        log::warn!("Aster symbol '{target_raw}' not found in exchangeInfo");
                        return;
                    };
                    match parse_aster_instrument(sym, venue, ts_event, ts_init) {
                        Ok(inst) => {
                            instruments_store.write().insert(inst.clone());
                            send_data(&sender, Data::Instrument(Box::new(inst.clone())));
                            inst
                        }
                        Err(e) => {
                            log::error!("Failed to parse Aster instrument {instrument_id}: {e}");
                            return;
                        }
                    }
                }
            };

            let response = DataResponse::Instrument(Box::new(InstrumentResponse::new(
                request_id,
                client_id,
                instrument.id(),
                instrument,
                start_nanos,
                end_nanos,
                clock.get_time_ns(),
                params,
            )));
            let _ = sender.send(DataEvent::Response(response));
        });

        Ok(())
    }

    fn request_book_snapshot(&self, request: RequestBookSnapshot) -> anyhow::Result<()> {
        let instrument_id = request.single_instrument_id()?;
        let instrument = self
            .instruments
            .read()
            .get_by_id(&instrument_id)
            .ok_or_else(|| InstrumentLookupError::not_found(instrument_id))?;

        let http = self.http_client.clone();
        let sender = self.data_sender.clone();
        let request_id = request.request_id;
        let client_id = request.client_id.unwrap_or(self.client_id);
        let limit = request
            .depth
            .map(|d| (d.get() as u32).min(DEFAULT_DEPTH_SNAPSHOT_LIMIT));
        let params = request.params;
        let clock = self.clock;
        let symbol = format_aster_symbol(&instrument_id);

        self.spawn_task(async move {
            match http.fetch_depth(&symbol, limit).await {
                Ok(snapshot) => {
                    let ts_init = clock.get_time_ns();
                    match parse_depth_snapshot(&snapshot, &instrument, ts_init) {
                        Ok(deltas) => {
                            let mut book = OrderBook::new(instrument_id, BookType::L2_MBP);
                            if let Err(e) = book.apply_deltas(&deltas) {
                                log::error!("Failed to apply Aster book snapshot: {e}");
                                return;
                            }
                            let response = DataResponse::Book(BookResponse::new(
                                request_id,
                                client_id,
                                instrument_id,
                                book,
                                None,
                                None,
                                ts_init,
                                params,
                            ));
                            let _ = sender.send(DataEvent::Response(response));
                        }
                        Err(e) => log::error!("Failed to parse Aster depth snapshot: {e}"),
                    }
                }
                Err(e) => log::error!("Aster depth snapshot request failed for {symbol}: {e}"),
            }
        });

        Ok(())
    }

    fn request_book_depth(&self, request: RequestBookDepth) -> anyhow::Result<()> {
        anyhow::bail!(
            "Aster does not support depth10 book depth requests ({:?}); use request_book_snapshot",
            request.instrument_ids
        )
    }

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        let instrument_id = request.single_instrument_id()?;
        let instrument = self
            .instruments
            .read()
            .get_by_id(&instrument_id)
            .ok_or_else(|| InstrumentLookupError::not_found(instrument_id))?;

        let http = self.http_client.clone();
        let sender = self.data_sender.clone();
        let request_id = request.request_id;
        let client_id = request.client_id.unwrap_or(self.client_id);
        let start_nanos = datetime_to_unix_nanos(request.start);
        let end_nanos = datetime_to_unix_nanos(request.end);
        let start_ms = start_nanos.map(|ts| (ts.as_u64() / 1_000_000) as i64);
        let end_ms = end_nanos.map(|ts| (ts.as_u64() / 1_000_000) as i64);
        let limit = request.limit.map(|n| (n.get() as u32).min(1_000));
        let params = request.params;
        let clock = self.clock;
        let symbol = format_aster_symbol(&instrument_id);

        self.spawn_task(async move {
            match http
                .fetch_agg_trades(&symbol, start_ms, end_ms, limit)
                .await
            {
                Ok(raw_trades) => {
                    let ts_init = clock.get_time_ns();
                    let trades: Vec<_> = raw_trades
                        .iter()
                        .filter_map(|t| match parse_rest_agg_trade(t, &instrument, ts_init) {
                            Ok(tick) => Some(tick),
                            Err(e) => {
                                log::warn!("Skipping malformed Aster aggTrade: {e}");
                                None
                            }
                        })
                        .collect();
                    let response = DataResponse::Trades(TradesResponse::new(
                        request_id,
                        client_id,
                        instrument_id,
                        trades,
                        start_nanos,
                        end_nanos,
                        ts_init,
                        params,
                    ));
                    let _ = sender.send(DataEvent::Response(response));
                }
                Err(e) => log::error!("Aster aggTrades request failed for {symbol}: {e}"),
            }
        });

        Ok(())
    }

    fn request_funding_rates(&self, request: RequestFundingRates) -> anyhow::Result<()> {
        let instrument_id = request.single_instrument_id()?;
        if self.instruments.read().get_by_id(&instrument_id).is_none() {
            return Err(InstrumentLookupError::not_found(instrument_id).into());
        }

        let http = self.http_client.clone();
        let sender = self.data_sender.clone();
        let request_id = request.request_id;
        let client_id = request.client_id.unwrap_or(self.client_id);
        let start_nanos = datetime_to_unix_nanos(request.start);
        let end_nanos = datetime_to_unix_nanos(request.end);
        let start_ms = start_nanos.map(|ts| (ts.as_u64() / 1_000_000) as i64);
        let end_ms = end_nanos.map(|ts| (ts.as_u64() / 1_000_000) as i64);
        let limit = request.limit.map(|n| (n.get() as u32).min(1_000));
        let params = request.params;
        let clock = self.clock;
        let symbol = format_aster_symbol(&instrument_id);

        self.spawn_task(async move {
            match http
                .fetch_funding_rates(&symbol, start_ms, end_ms, limit)
                .await
            {
                Ok(records) => {
                    let ts_init = clock.get_time_ns();
                    let rates: Vec<_> = records
                        .iter()
                        .filter_map(
                            |r| match parse_rest_funding_rate(r, instrument_id, ts_init) {
                                Ok(rate) => Some(rate),
                                Err(e) => {
                                    log::warn!("Skipping malformed Aster fundingRate: {e}");
                                    None
                                }
                            },
                        )
                        .collect();
                    let response = DataResponse::FundingRates(FundingRatesResponse::new(
                        request_id,
                        client_id,
                        instrument_id,
                        rates,
                        start_nanos,
                        end_nanos,
                        ts_init,
                        params,
                    ));
                    let _ = sender.send(DataEvent::Response(response));
                }
                Err(e) => log::error!("Aster fundingRate request failed for {symbol}: {e}"),
            }
        });

        Ok(())
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        let bar_type = request.single_bar_type()?;
        anyhow::ensure!(
            bar_type.aggregation_source() == AggregationSource::External,
            "Aster klines only support EXTERNAL aggregation source, received {bar_type}"
        );
        let interval = AsterKlineInterval::try_from_bar_spec(bar_type.spec())?;
        let instrument_id = bar_type.instrument_id();
        let instrument = self
            .instruments
            .read()
            .get_by_id(&instrument_id)
            .ok_or_else(|| InstrumentLookupError::not_found(instrument_id))?;

        let http = self.http_client.clone();
        let sender = self.data_sender.clone();
        let request_id = request.request_id;
        let client_id = request.client_id.unwrap_or(self.client_id);
        let start_nanos = datetime_to_unix_nanos(request.start);
        let end_nanos = datetime_to_unix_nanos(request.end);
        let start_ms = start_nanos.map(|ts| (ts.as_u64() / 1_000_000) as i64);
        let end_ms = end_nanos.map(|ts| (ts.as_u64() / 1_000_000) as i64);
        let limit = request.limit.map(|n| (n.get() as u32).min(1_500));
        let params = request.params;
        let clock = self.clock;
        let symbol = format_aster_symbol(&instrument_id);

        self.spawn_task(async move {
            match http
                .fetch_klines(&symbol, interval.as_ref(), start_ms, end_ms, limit)
                .await
            {
                Ok(klines) => {
                    let ts_init = clock.get_time_ns();
                    let bars: Vec<_> = klines
                        .iter()
                        .filter_map(
                            |k| match parse_rest_kline(k, bar_type, &instrument, ts_init) {
                                Ok(bar) => Some(bar),
                                Err(e) => {
                                    log::warn!("Skipping malformed Aster kline: {e}");
                                    None
                                }
                            },
                        )
                        .collect();
                    let response = DataResponse::Bars(BarsResponse::new(
                        request_id,
                        client_id,
                        bar_type,
                        bars,
                        start_nanos,
                        end_nanos,
                        ts_init,
                        params,
                    ));
                    let _ = sender.send(DataEvent::Response(response));
                }
                Err(e) => log::error!("Aster klines request failed for {symbol}: {e}"),
            }
        });

        Ok(())
    }
}

/// Fetches `/fapi/v1/exchangeInfo` once and parses only the symbols matching `selector`.
pub(crate) async fn fetch_filtered_instruments(
    http: &AsterHttpClient,
    selector: &AsterInstrumentSelector,
    venue: Venue,
    log_warnings: bool,
    ts_init: UnixNanos,
) -> anyhow::Result<Vec<InstrumentAny>> {
    let info = http
        .fetch_exchange_info()
        .await
        .map_err(|e| anyhow::anyhow!("Aster exchangeInfo request failed: {e}"))?;
    let ts_event = if info.server_time > 0 {
        millis_to_nanos(info.server_time)
    } else {
        ts_init
    };

    let mut instruments = Vec::new();
    let mut loaded_ids = ahash::AHashSet::new();

    for sym in &info.symbols {
        let instrument_id = format_instrument_id(&sym.symbol, venue);
        if !selector.includes(
            instrument_id,
            sym.symbol.as_str(),
            sym.base_asset.as_str(),
            sym.quote_asset.as_str(),
            sym.contract_type.as_str(),
        ) {
            continue;
        }

        match parse_aster_instrument(sym, venue, ts_event, ts_init) {
            Ok(instrument) => {
                loaded_ids.insert(instrument.id());
                instruments.push(instrument);
            }
            Err(e) => {
                if log_warnings {
                    log::warn!("Skipping Aster symbol '{}': {e}", sym.symbol);
                } else {
                    log::debug!("Skipping Aster symbol '{}': {e}", sym.symbol);
                }
            }
        }
    }

    for requested in selector.load_ids() {
        if !loaded_ids.contains(requested) {
            log::warn!("Requested Aster instrument {requested} was not found in exchangeInfo");
        }
    }

    Ok(instruments)
}

fn spawn_book_snapshot_fetch(
    http: AsterHttpClient,
    book_sync: Arc<AsterBookSync>,
    snapshot_tx: mpsc::UnboundedSender<CompletedBookSnapshot>,
    instrument: InstrumentAny,
    generation: u64,
    clock: &'static AtomicTime,
    cancel: CancellationToken,
) {
    tokio::spawn(async move {
        let instrument_id = instrument.id();
        let symbol = format_aster_symbol(&instrument_id);

        for attempt in 0_u64..3 {
            if cancel.is_cancelled() {
                return;
            }
            if attempt > 0 {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    () = tokio::time::sleep(Duration::from_millis(250 * attempt)) => {}
                }
            }

            let snapshot = match http
                .fetch_depth(&symbol, Some(DEFAULT_DEPTH_SNAPSHOT_LIMIT))
                .await
            {
                Ok(snap) => snap,
                Err(e) => {
                    log::warn!(
                        "Aster depth snapshot fetch failed for {instrument_id} (attempt {}): {e}",
                        attempt + 1
                    );
                    continue;
                }
            };

            let ts_init = clock.get_time_ns();
            let deltas = match parse_depth_snapshot(&snapshot, &instrument, ts_init) {
                Ok(d) => d,
                Err(e) => {
                    log::error!("Failed to parse Aster depth snapshot for {instrument_id}: {e}");
                    book_sync.fail_snapshot(instrument_id, generation);
                    return;
                }
            };

            // Route completed snapshot back to the WS dispatch task so apply_snapshot + snapshot
            // emission are strictly serialized with live diff handling on the same task.
            let _ = snapshot_tx.send(CompletedBookSnapshot {
                instrument,
                generation,
                last_update_id: snapshot.last_update_id,
                deltas,
            });
            return;
        }

        book_sync.fail_snapshot(instrument_id, generation);
    });
}

fn send_data(sender: &EventSender<DataEvent>, data: Data) {
    if let Err(e) = sender.send(DataEvent::Data(data)) {
        log::error!("Failed to send Aster DataEvent: {e}");
    }
}
