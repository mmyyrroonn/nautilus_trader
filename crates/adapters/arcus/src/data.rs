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

//! Arcus public market data client with snapshot-gated incremental books.

use std::{
    collections::HashMap,
    mem,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use async_trait::async_trait;
use nautilus_common::{
    clients::{DataClient, execute_instrument_subscriptions},
    live::{
        dst::task::{self, JoinHandle},
        get_runtime,
        runner::get_data_event_sender,
        sender::EventSender,
    },
    messages::{
        DataEvent,
        data::{
            DataRequestFailed, DataResponse, FundingRatesResponse, InstrumentResponse,
            InstrumentsResponse, RequestFundingRates, RequestInstrument, RequestInstruments,
            SubscribeBars, SubscribeBookDeltas, SubscribeBookDepth, SubscribeCustomData,
            SubscribeFundingRates, SubscribeIndexPrices, SubscribeInstrument, SubscribeInstruments,
            SubscribeMarkPrices, SubscribeQuotes, SubscribeTrades, UnsubscribeBookDeltas,
            UnsubscribeFundingRates, UnsubscribeIndexPrices, UnsubscribeMarkPrices,
            UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
};
use nautilus_core::{
    UnixNanos, datetime::try_datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{Data, InstrumentStatus, OrderBookDelta, OrderBookDeltas},
    enums::{BookType, MarketStatusAction, RecordFlag},
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use ustr::Ustr;

use crate::{
    common::{consts::ARCUS_VENUE, parse::parse_instrument},
    config::ArcusDataClientConfig,
    http::client::ArcusHttpClient,
    websocket::{
        ArcusBookState, ArcusWebSocketClient, ArcusWsEvent,
        book::{parse_quote, parse_trades},
        reference::{
            ReferenceDecoder, ReferenceKind, ReferenceSubscriptions, funding_history_update,
        },
    },
};

/// Live Arcus public market data client.
#[derive(Debug)]
pub struct ArcusDataClient {
    client_id: ClientId,
    config: ArcusDataClientConfig,
    http: ArcusHttpClient,
    instruments: HashMap<InstrumentId, InstrumentAny>,
    socket: Option<Arc<ArcusWebSocketClient>>,
    publisher: Option<JoinHandle<()>>,
    connected: Arc<AtomicBool>,
    sender: EventSender<DataEvent>,
    reference_subscriptions: Arc<Mutex<ReferenceSubscriptions>>,
    request_cancel: CancellationToken,
    pending_requests: Mutex<Vec<JoinHandle<()>>>,
}

impl ArcusDataClient {
    /// Creates a public, unauthenticated Arcus data client.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid configuration or HTTP client construction.
    pub fn new(client_id: ClientId, config: ArcusDataClientConfig) -> anyhow::Result<Self> {
        config.validate()?;
        let http =
            ArcusHttpClient::new(config.resolved_http_url(), config.http_timeout_secs, None)?;
        Ok(Self {
            client_id,
            config,
            http,
            instruments: HashMap::new(),
            socket: None,
            publisher: None,
            connected: Arc::new(AtomicBool::new(false)),
            sender: get_data_event_sender(),
            reference_subscriptions: Arc::new(Mutex::new(ReferenceSubscriptions::default())),
            request_cancel: CancellationToken::new(),
            pending_requests: Mutex::new(Vec::new()),
        })
    }

    fn shutdown(&mut self) {
        self.connected.store(false, Ordering::Release);
        self.reference_subscriptions.lock().clear();
        let cancel = mem::replace(&mut self.request_cancel, CancellationToken::new());
        cancel.cancel();
        self.pending_requests.get_mut().clear();

        if let Some(socket) = self.socket.take() {
            socket.abort();
        }

        if let Some(publisher) = self.publisher.take() {
            publisher.abort();
        }
        invalidate(&self.sender, self.instruments.keys().copied());
    }

    fn reference_subscription(
        &self,
        instrument_id: InstrumentId,
        kind: ReferenceKind,
        active: bool,
    ) -> anyhow::Result<()> {
        let instrument = self
            .instruments
            .get(&instrument_id)
            .context("Arcus instrument has not been loaded")?;
        let socket = self
            .socket
            .as_ref()
            .context("Arcus data client is disconnected")?;
        self.reference_subscriptions.lock().set(
            instrument_id,
            instrument.raw_symbol().as_str(),
            kind,
            active,
            socket,
        )
    }

    fn subscription(
        &self,
        instrument_id: InstrumentId,
        channel: &str,
        subscribe: bool,
        depth: Option<usize>,
    ) -> anyhow::Result<()> {
        let instrument = self
            .instruments
            .get(&instrument_id)
            .context("Arcus instrument has not been loaded")?;
        let socket = self
            .socket
            .as_ref()
            .context("Arcus data client is disconnected")?;
        let mut subscription = json!({"channel": channel, "id": instrument.raw_symbol().as_str()});

        if let Some(depth) = depth {
            subscription["nLevels"] = depth.into();
        }

        if subscribe {
            socket.try_subscribe(subscription)
        } else {
            socket.try_unsubscribe(subscription)
        }
    }
}

impl Drop for ArcusDataClient {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[async_trait(?Send)]
impl DataClient for ArcusDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(*ARCUS_VENUE)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.shutdown();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.shutdown();
        self.instruments.clear();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.reset()
    }

    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
            && self
                .socket
                .as_ref()
                .is_some_and(|socket| socket.connected().load(Ordering::Acquire))
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if let Some(socket) = &self.socket {
            let publisher_alive = self
                .publisher
                .as_ref()
                .is_some_and(|handle| !handle.is_finished());
            if !socket.is_closed() && publisher_alive {
                return Ok(());
            }
            self.disconnect().await?;
        }
        self.request_cancel = CancellationToken::new();
        let now = get_atomic_clock_realtime().get_time_ns();
        let mut instruments = HashMap::new();

        for market in self.http.markets().await? {
            if market.market_type != "PERPETUAL" {
                continue;
            }
            let instrument = parse_instrument(&market, now)?;

            if self.config.load_ids.is_empty() || self.config.load_ids.contains(&instrument.id()) {
                instruments.insert(instrument.id(), instrument);
            }
        }

        for id in &self.config.load_ids {
            anyhow::ensure!(
                instruments.contains_key(id),
                "Arcus catalogue does not contain {id}"
            );
        }
        let (socket, mut events) = ArcusWebSocketClient::connect(
            self.config.resolved_ws_url(),
            self.config.queue_capacity,
            Duration::from_secs(self.config.ws_idle_timeout_secs),
        )
        .await?;

        for instrument in instruments.values() {
            self.sender
                .send(DataEvent::Data(Data::Instrument(Box::new(
                    instrument.clone(),
                ))))
                .context("Data engine receiver closed")?;
        }
        let socket = Arc::new(socket);
        let worker_socket = Arc::clone(&socket);
        let stream_epoch = socket.epoch();
        let sender = self.sender.clone();
        let reference_subscriptions = Arc::clone(&self.reference_subscriptions);
        let connected = Arc::clone(&self.connected);
        let by_symbol: HashMap<String, InstrumentAny> = instruments
            .values()
            .map(|instrument| (instrument.raw_symbol().to_string(), instrument.clone()))
            .collect();
        self.instruments = instruments;
        self.connected.store(true, Ordering::Release);

        self.publisher = Some(task::spawn(async move {
            let mut streams = MarketStreams::default();
            let mut references = ReferenceDecoder::default();

            while let Some(event) = events.recv().await {
                match event {
                    ArcusWsEvent::Connected => {
                        connected.store(true, Ordering::Release);
                        streams.clear();
                        references.clear();
                    }
                    ArcusWsEvent::Disconnected => {
                        connected.store(false, Ordering::Release);
                        streams.clear();
                        references.clear();
                        invalidate(&sender, by_symbol.values().map(InstrumentAny::id));
                    }
                    ArcusWsEvent::Error(e) => log::warn!("Arcus data transport: {e}"),
                    ArcusWsEvent::Ready => {}
                    ArcusWsEvent::Message { epoch, value } => {
                        let result = if epoch == stream_epoch.load(Ordering::Acquire)
                            && matches!(
                                value["channel"].as_str(),
                                Some("oraclePrices" | "predictedFunding")
                            ) {
                            references
                                .decode(
                                    &by_symbol,
                                    &value,
                                    &reference_subscriptions.lock(),
                                    get_atomic_clock_realtime().get_time_ns(),
                                )
                                .and_then(|decoded| {
                                    for event in decoded {
                                        sender
                                            .send(event)
                                            .context("Data engine receiver closed")?;
                                    }
                                    Ok(true)
                                })
                        } else {
                            process_market_message(
                                &sender,
                                &by_symbol,
                                &value,
                                &mut streams,
                                epoch,
                                &stream_epoch,
                            )
                        };

                        if matches!(result, Ok(false)) {
                            connected.store(false, Ordering::Release);
                            references.clear();
                            continue;
                        }

                        if let Err(e) = result {
                            log::warn!("Arcus market data invalidated: {e}");
                            connected.store(false, Ordering::Release);
                            streams.clear();
                            references.clear();
                            invalidate(&sender, by_symbol.values().map(InstrumentAny::id));

                            if worker_socket.reconnect().is_err() {
                                worker_socket.abort();
                                break;
                            }
                        }
                    }
                }
            }
            connected.store(false, Ordering::Release);
        }));
        self.socket = Some(socket);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected.store(false, Ordering::Release);
        self.reference_subscriptions.lock().clear();
        let cancel = mem::replace(&mut self.request_cancel, CancellationToken::new());
        cancel.cancel();
        let requests = mem::take(self.pending_requests.get_mut());

        for request in requests {
            let _ = request.await;
        }

        if let Some(publisher) = self.publisher.take() {
            publisher.abort();
            let _ = publisher.await;
        }

        if let Some(socket) = self.socket.take() {
            socket.abort();

            if let Ok(mut socket) = Arc::try_unwrap(socket) {
                socket.close().await;
            }
        }
        invalidate(&self.sender, self.instruments.keys().copied());
        Ok(())
    }

    fn subscribe_instruments(&mut self, _: SubscribeInstruments) -> anyhow::Result<()> {
        for instrument in self.instruments.values() {
            self.sender
                .send(DataEvent::Data(Data::Instrument(Box::new(
                    instrument.clone(),
                ))))
                .context("Data engine receiver closed")?;
        }
        Ok(())
    }

    fn subscribe_instrument(&mut self, cmd: SubscribeInstrument) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |instrument_id| {
            let instrument = self
                .instruments
                .get(&instrument_id)
                .context("Arcus instrument has not been loaded")?;
            self.sender
                .send(DataEvent::Data(Data::Instrument(Box::new(
                    instrument.clone(),
                ))))
                .context("Data engine receiver closed")
        })
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.subscription(id, "bbo", true, None)
        })
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.subscription(id, "bbo", false, None)
        })
    }

    fn subscribe_trades(&mut self, cmd: SubscribeTrades) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.subscription(id, "trades", true, None)
        })
    }

    fn unsubscribe_trades(&mut self, cmd: &UnsubscribeTrades) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.subscription(id, "trades", false, None)
        })
    }

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.book_type == BookType::L2_MBP,
            "Arcus supports L2_MBP books only"
        );
        let depth = cmd.depth.map_or(100, |depth| depth.get());
        anyhow::ensure!(
            (1..=100).contains(&depth),
            "Arcus book depth must be between 1 and 100"
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.subscription(id, "l2OrderbookUpdates", true, Some(depth))
        })
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.subscription(id, "l2OrderbookUpdates", false, None)
        })
    }

    fn subscribe_book_depth(&mut self, _: SubscribeBookDepth) -> anyhow::Result<()> {
        anyhow::bail!("Arcus depth subscription is unsupported; subscribe to L2 book deltas")
    }

    fn subscribe_bars(&mut self, _: SubscribeBars) -> anyhow::Result<()> {
        anyhow::bail!("Arcus bar subscription is unsupported")
    }

    fn subscribe_mark_prices(&mut self, cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.reference_subscription(id, ReferenceKind::Mark, true)
        })
    }

    fn unsubscribe_mark_prices(&mut self, cmd: &UnsubscribeMarkPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.reference_subscription(id, ReferenceKind::Mark, false)
        })
    }

    fn subscribe_index_prices(&mut self, cmd: SubscribeIndexPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.reference_subscription(id, ReferenceKind::Index, true)
        })
    }

    fn unsubscribe_index_prices(&mut self, cmd: &UnsubscribeIndexPrices) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.reference_subscription(id, ReferenceKind::Index, false)
        })
    }

    fn subscribe_funding_rates(&mut self, cmd: SubscribeFundingRates) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.reference_subscription(id, ReferenceKind::Funding, true)
        })
    }

    fn unsubscribe_funding_rates(&mut self, cmd: &UnsubscribeFundingRates) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.reference_subscription(id, ReferenceKind::Funding, false)
        })
    }

    fn subscribe(&mut self, _: SubscribeCustomData) -> anyhow::Result<()> {
        anyhow::bail!("Arcus custom data subscription is unsupported")
    }

    fn request_instrument(&self, cmd: RequestInstrument) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.start.is_none() && cmd.end.is_none(),
            "Arcus historical instrument metadata is unavailable"
        );
        let instrument_id = cmd.single_instrument_id()?;
        let instrument = self
            .instruments
            .get(&instrument_id)
            .context("Arcus instrument has not been loaded")?;
        self.sender
            .send(DataEvent::Response(DataResponse::Instrument(Box::new(
                InstrumentResponse::new(
                    cmd.request_id,
                    self.client_id,
                    instrument_id,
                    instrument.clone(),
                    None,
                    None,
                    get_atomic_clock_realtime().get_time_ns(),
                    cmd.params,
                ),
            ))))
            .context("Data engine receiver closed")
    }

    fn request_instruments(&self, cmd: RequestInstruments) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.start.is_none() && cmd.end.is_none(),
            "Arcus historical instrument metadata is unavailable"
        );
        self.sender
            .send(DataEvent::Response(DataResponse::Instruments(
                InstrumentsResponse::new(
                    cmd.request_id,
                    self.client_id,
                    *ARCUS_VENUE,
                    self.instruments.values().cloned().collect(),
                    None,
                    None,
                    get_atomic_clock_realtime().get_time_ns(),
                    cmd.params,
                ),
            )))
            .context("Data engine receiver closed")
    }

    fn request_funding_rates(&self, cmd: RequestFundingRates) -> anyhow::Result<()> {
        anyhow::ensure!(self.socket.is_some(), "Arcus data client is disconnected");
        let instrument_id = cmd.single_instrument_id()?;
        let instrument = self
            .instruments
            .get(&instrument_id)
            .context("Arcus instrument has not been loaded")?
            .clone();
        let start = cmd.start.map(try_datetime_to_unix_nanos).transpose()?;
        let end = cmd.end.map(try_datetime_to_unix_nanos).transpose()?;
        anyhow::ensure!(
            start.zip(end).is_none_or(|(start, end)| start <= end),
            "Arcus funding history start exceeds end"
        );
        let from_us =
            start.map(|value| value.as_u64() / 1000 + u64::from(value.as_u64() % 1000 != 0));
        let to_us = end.map(|value| value.as_u64() / 1000);
        let empty_window = from_us.zip(to_us).is_some_and(|(from, to)| from > to);
        let upper = if empty_window {
            None
        } else {
            Some(ArcusHttpClient::validate_funding_rates_query(
                instrument.raw_symbol().as_str(),
                from_us,
                to_us,
                cmd.limit.map(|limit| limit.get()),
            )?)
        };
        let request_id = cmd.request_id;
        let mut pending = self.pending_requests.lock();
        pending.retain(|task| !task.is_finished());
        anyhow::ensure!(
            pending.len() < self.config.queue_capacity,
            "Arcus historical request queue is full"
        );
        let http = self.http.clone();
        let sender = self.sender.clone();
        let client_id = self.client_id;
        let cancel = self.request_cancel.clone();

        pending.push(get_runtime().spawn(async move {
            let outcome: anyhow::Result<DataResponse> = tokio::select! {
                biased;
                () = cancel.cancelled() => Err(anyhow::anyhow!("Arcus funding history request cancelled")),
                result = async {
                    let rows = if empty_window {
                        Vec::new()
                    } else {
                        http.funding_rates(
                            instrument.raw_symbol().as_str(),
                            from_us,
                            upper,
                            cmd.limit.map(|limit| limit.get()),
                        )
                        .await?
                    };
                    let now = get_atomic_clock_realtime().get_time_ns();
                    let mut data = rows
                        .iter()
                        .map(|row| funding_history_update(&instrument, row))
                        .collect::<anyhow::Result<Vec<_>>>()?;
                    data.retain(|update| {
                        start.is_none_or(|start| update.ts_event >= start)
                            && end.is_none_or(|end| update.ts_event <= end)
                    });
                    Ok(DataResponse::FundingRates(FundingRatesResponse::new(
                        cmd.request_id,
                        client_id,
                        instrument_id,
                        data,
                        start,
                        end,
                        now,
                        cmd.params,
                    )))
                } => result,
            };

            let event = match outcome {
                Ok(response) => DataEvent::Response(response),
                Err(e) => {
                    log::error!("Arcus funding history request {request_id} failed: {e}");
                    DataEvent::RequestFailed(DataRequestFailed {
                        request_id,
                        reason: format!("{e:#}"),
                        response: None,
                    })
                }
            };

            if let Err(e) = sender.send(event) {
                log::error!("Failed to complete Arcus funding history request {request_id}: {e}");
            }
        }));
        Ok(())
    }
}

#[derive(Default)]
struct MarketStreams {
    books: HashMap<InstrumentId, ArcusBookState>,
    quote_ready: HashMap<InstrumentId, bool>,
}

impl MarketStreams {
    fn clear(&mut self) {
        self.books.clear();
        self.quote_ready.clear();
    }
}

fn process_market_message(
    sender: &EventSender<DataEvent>,
    instruments: &HashMap<String, InstrumentAny>,
    message: &Value,
    streams: &mut MarketStreams,
    event_epoch: u64,
    current_epoch: &AtomicU64,
) -> anyhow::Result<bool> {
    if event_epoch != current_epoch.load(Ordering::Acquire) {
        streams.clear();
        invalidate(sender, instruments.values().map(InstrumentAny::id));
        return Ok(false);
    }

    if let Some(instrument) = message["id"].as_str().and_then(|id| instruments.get(id)) {
        publish_message(sender, instrument, message, streams)?;
    }
    Ok(true)
}

fn publish_message(
    sender: &EventSender<DataEvent>,
    instrument: &InstrumentAny,
    message: &Value,
    streams: &mut MarketStreams,
) -> anyhow::Result<()> {
    let now = get_atomic_clock_realtime().get_time_ns();

    if message["type"] == "degraded" {
        streams.quote_ready.insert(instrument.id(), false);

        if message["channel"] == "bbo" {
            sender.send(quote_status(instrument.id(), false, now))?;
            return Ok(());
        }
        streams.books.remove(&instrument.id());
        invalidate(sender, std::iter::once(instrument.id()));
        return Ok(());
    }

    if message["type"] == "unsubscribed" {
        if message["channel"] == "bbo" {
            streams.quote_ready.insert(instrument.id(), false);
            sender.send(quote_status(instrument.id(), false, now))?;
            return Ok(());
        }
        if matches!(
            message["channel"].as_str(),
            Some("l2OrderbookUpdates" | "l2Orderbook")
        ) {
            streams.books.remove(&instrument.id());
            streams.quote_ready.insert(instrument.id(), false);
            invalidate(sender, std::iter::once(instrument.id()));
            return Ok(());
        }
        return Ok(());
    }

    if !matches!(
        message["type"].as_str(),
        Some("subscribed" | "channel_data")
    ) {
        return Ok(());
    }

    match message["channel"].as_str() {
        Some("bbo") => {
            if message["contents"]
                .get("bestBid")
                .is_some_and(Value::is_null)
                || message["contents"]
                    .get("bestAsk")
                    .is_some_and(Value::is_null)
            {
                if streams.quote_ready.insert(instrument.id(), false) != Some(false) {
                    sender.send(quote_status(instrument.id(), false, now))?;
                }
                return Ok(());
            }
            sender.send(DataEvent::Data(Data::Quote(parse_quote(
                instrument,
                &message["contents"],
                now,
            )?)))?;

            if streams.quote_ready.insert(instrument.id(), true) != Some(true) {
                sender.send(quote_status(instrument.id(), true, now))?;
            }
        }
        Some("trades") => {
            if message["type"] == "subscribed" && !message["contents"].is_array() {
                return Ok(());
            }

            for trade in parse_trades(instrument, &message["contents"], now)? {
                sender.send(DataEvent::Data(Data::Trade(trade)))?;
            }
        }
        Some("l2OrderbookUpdates" | "l2Orderbook") => {
            if let Some(deltas) = streams
                .books
                .entry(instrument.id())
                .or_default()
                .parse(instrument, message, now)?
            {
                sender.send(DataEvent::Data(Data::BookDeltas(Box::new(deltas))))?;

                if message["type"] == "subscribed"
                    && streams.quote_ready.get(&instrument.id()) != Some(&false)
                {
                    sender.send(feed_status(instrument.id(), true, now))?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn quote_status(id: InstrumentId, ready: bool, now: UnixNanos) -> DataEvent {
    stream_status(
        id,
        ready,
        now,
        if ready {
            "adapter:quote_ready"
        } else {
            "adapter:quote_unavailable"
        },
    )
}

fn feed_status(id: InstrumentId, ready: bool, now: UnixNanos) -> DataEvent {
    stream_status(
        id,
        ready,
        now,
        if ready {
            "adapter:snapshot_ready"
        } else {
            "adapter:disconnected"
        },
    )
}

fn stream_status(id: InstrumentId, ready: bool, now: UnixNanos, reason: &str) -> DataEvent {
    DataEvent::Data(Data::InstrumentStatus(InstrumentStatus::new(
        id,
        MarketStatusAction::None,
        now,
        now,
        Some(Ustr::from(reason)),
        None,
        None,
        Some(ready),
        None,
    )))
}

fn invalidate(sender: &EventSender<DataEvent>, ids: impl Iterator<Item = InstrumentId>) {
    let now = get_atomic_clock_realtime().get_time_ns();

    for id in ids {
        let mut clear = OrderBookDelta::clear(id, 0, now, now);
        clear.flags |= RecordFlag::F_LAST as u8;
        let _ = sender.send(DataEvent::Data(Data::BookDeltas(Box::new(
            OrderBookDeltas::new(id, vec![clear]),
        ))));
        let _ = sender.send(feed_status(id, false, now));
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::http::models::ArcusMarket;

    #[rstest]
    fn queued_old_epoch_quotes_are_not_published_after_overflow_or_recovery() {
        let market: ArcusMarket =
            serde_json::from_str(include_str!("../test_data/market.json")).unwrap();
        let instrument = parse_instrument(&market, UnixNanos::from(1)).unwrap();
        let instruments = HashMap::from([("BTC-USD".to_owned(), instrument)]);
        let (tx, mut published) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<DataEvent> = tx.into();
        let (queued, mut receiver) = tokio::sync::mpsc::channel(2);
        let quote = json!({"type":"channel_data","channel":"bbo","id":"BTC-USD","contents":{"bestBid":{"price":"50000.1","size":"1"},"bestAsk":{"price":"50000.2","size":"2"}}});
        queued.try_send((1, quote.clone())).unwrap();
        queued.try_send((1, quote.clone())).unwrap();
        let current_epoch = AtomicU64::new(2);
        let mut streams = MarketStreams::default();

        while let Ok((epoch, value)) = receiver.try_recv() {
            assert!(
                !process_market_message(
                    &sender,
                    &instruments,
                    &value,
                    &mut streams,
                    epoch,
                    &current_epoch
                )
                .unwrap()
            );
        }

        while let Ok(event) = published.try_recv() {
            assert!(!matches!(event, DataEvent::Data(Data::Quote(_))));
        }
        assert!(
            process_market_message(
                &sender,
                &instruments,
                &quote,
                &mut streams,
                2,
                &current_epoch
            )
            .unwrap()
        );
        assert!(matches!(
            published.try_recv().unwrap(),
            DataEvent::Data(Data::Quote(_))
        ));
    }

    #[rstest]
    #[case(true, false)]
    #[case(false, true)]
    #[case(true, true)]
    fn empty_bbo_invalidates_only_quotes_and_recovers_without_zero_prices(
        #[case] null_bid: bool,
        #[case] null_ask: bool,
    ) {
        let market: ArcusMarket =
            serde_json::from_str(include_str!("../test_data/market.json")).unwrap();
        let instrument = parse_instrument(&market, UnixNanos::from(1)).unwrap();
        let id = instrument.id();
        let (tx, mut published) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<DataEvent> = tx.into();
        let mut streams = MarketStreams::default();
        let quote = json!({"type":"channel_data","channel":"bbo","id":"BTC-USD","contents":{"bestBid":{"price":"50000.1","size":"1"},"bestAsk":{"price":"50000.2","size":"2"}}});
        publish_message(&sender, &instrument, &quote, &mut streams).unwrap();
        assert!(matches!(
            published.try_recv().unwrap(),
            DataEvent::Data(Data::Quote(_))
        ));
        let DataEvent::Data(Data::InstrumentStatus(ready)) = published.try_recv().unwrap() else {
            panic!("Expected quote readiness")
        };
        assert_eq!(ready.is_quoting, Some(true));
        let mut empty = quote.clone();

        if null_bid {
            empty["contents"]["bestBid"] = Value::Null;
        }

        if null_ask {
            empty["contents"]["bestAsk"] = Value::Null;
        }
        publish_message(&sender, &instrument, &empty, &mut streams).unwrap();
        let DataEvent::Data(Data::InstrumentStatus(unavailable)) = published.try_recv().unwrap()
        else {
            panic!("Empty BBO must publish only unavailability")
        };
        assert_eq!(unavailable.is_quoting, Some(false));
        assert_eq!(
            unavailable.reason.unwrap().as_str(),
            "adapter:quote_unavailable"
        );
        assert!(published.try_recv().is_err());
        let snapshot = json!({"type":"subscribed","channel":"l2OrderbookUpdates","id":"BTC-USD","contents":{"bids":[],"asks":[],"lastSequenceId":1}});
        publish_message(&sender, &instrument, &snapshot, &mut streams).unwrap();
        assert!(matches!(
            published.try_recv().unwrap(),
            DataEvent::Data(Data::BookDeltas(_))
        ));
        assert!(
            published.try_recv().is_err(),
            "A book snapshot must not override empty quote readiness"
        );
        assert!(!streams.quote_ready[&id]);
        publish_message(&sender, &instrument, &quote, &mut streams).unwrap();
        let DataEvent::Data(Data::Quote(recovered)) = published.try_recv().unwrap() else {
            panic!("Expected recovered quote")
        };
        let DataEvent::Data(Data::InstrumentStatus(ready)) = published.try_recv().unwrap() else {
            panic!("Expected recovered readiness")
        };
        assert_eq!(ready.is_quoting, Some(true));
        assert_eq!(ready.ts_init, recovered.ts_init);
        assert!(streams.quote_ready[&id]);
    }

    #[rstest]
    fn bbo_unsubscribe_clears_quote_readiness_immediately() {
        let market: ArcusMarket =
            serde_json::from_str(include_str!("../test_data/market.json")).unwrap();
        let instrument = parse_instrument(&market, UnixNanos::from(1)).unwrap();
        let id = instrument.id();
        let (tx, mut published) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<DataEvent> = tx.into();
        let mut streams = MarketStreams::default();
        let quote = json!({
            "type": "channel_data",
            "channel": "bbo",
            "id": "BTC-USD",
            "contents": {
                "bestBid": {"price": "50000.0", "size": "1"},
                "bestAsk": {"price": "50000.5", "size": "2"},
                "timestamp": 1_790_000_000_000_000_u64
            }
        });
        publish_message(&sender, &instrument, &quote, &mut streams).unwrap();
        assert!(matches!(
            published.try_recv().unwrap(),
            DataEvent::Data(Data::Quote(_))
        ));
        let DataEvent::Data(Data::InstrumentStatus(ready)) = published.try_recv().unwrap() else {
            panic!("Expected quote readiness")
        };
        assert_eq!(ready.is_quoting, Some(true));
        assert!(streams.quote_ready[&id]);

        let unsubscribed = json!({
            "type": "unsubscribed",
            "channel": "bbo",
            "id": "BTC-USD"
        });
        publish_message(&sender, &instrument, &unsubscribed, &mut streams).unwrap();
        let DataEvent::Data(Data::InstrumentStatus(unavailable)) = published.try_recv().unwrap()
        else {
            panic!("Expected quote unavailable status on BBO unsubscribe")
        };
        assert_eq!(unavailable.is_quoting, Some(false));
        assert!(!streams.quote_ready[&id]);
    }
}
