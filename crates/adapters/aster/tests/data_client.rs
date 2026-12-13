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

//! Integration tests for [`AsterDataClient`].

use std::{
    net::SocketAddr,
    num::NonZeroUsize,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{
        Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::IntoResponse,
    routing::get,
};
use futures_util::{SinkExt, StreamExt};
use nautilus_aster::{
    common::enums::AsterEnvironment, config::AsterDataClientConfig, data::AsterDataClient,
};
use nautilus_common::{
    clients::DataClient,
    live::runner::replace_data_event_sender,
    messages::{
        DataEvent,
        data::{
            DataResponse, RequestBars, RequestBookDepth, RequestBookSnapshot, RequestFundingRates,
            RequestTrades, SubscribeBars, SubscribeBookDeltas, SubscribeBookDepth,
            SubscribeFundingRates, SubscribeIndexPrices, SubscribeMarkPrices, SubscribeQuotes,
            SubscribeTrades, UnsubscribeFundingRates, UnsubscribeIndexPrices,
            UnsubscribeMarkPrices,
        },
    },
    testing::wait_until_async,
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_live::config::InstrumentProviderConfig;
use nautilus_model::{
    data::{BarSpecification, BarType, Data},
    enums::{AggregationSource, BarAggregation, BookAction, BookType, PriceType},
    identifiers::{ClientId, InstrumentId},
    instruments::Instrument,
};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::broadcast;

fn test_data_path(file: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test_data")
        .join(file)
}

fn load_fixture_json(file: &str) -> Value {
    let raw = std::fs::read_to_string(test_data_path(file))
        .unwrap_or_else(|e| panic!("failed to read fixture {file}: {e}"));
    let val: Value = serde_json::from_str(&raw).expect("valid fixture json");
    val.get("response").cloned().unwrap_or(val)
}

#[derive(Clone)]
struct MockMarketState {
    exchange_info_calls: Arc<AtomicUsize>,
    depth_calls: Arc<AtomicUsize>,
    depth_last_update_id: Arc<AtomicUsize>,
    subscribes: Arc<tokio::sync::Mutex<Vec<Vec<String>>>>,
    unsubscribes: Arc<tokio::sync::Mutex<Vec<Vec<String>>>>,
    ws_tx: broadcast::Sender<String>,
}

impl MockMarketState {
    fn new() -> Self {
        let (ws_tx, _) = broadcast::channel(128);
        Self {
            exchange_info_calls: Arc::new(AtomicUsize::new(0)),
            depth_calls: Arc::new(AtomicUsize::new(0)),
            depth_last_update_id: Arc::new(AtomicUsize::new(100)),
            subscribes: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            unsubscribes: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            ws_tx,
        }
    }

    fn push_ws(&self, payload: &Value) {
        let _ = self.ws_tx.send(payload.to_string());
    }
}

async fn start_mock_server(state: MockMarketState) -> SocketAddr {
    let app = Router::new()
        .route("/fapi/v1/exchangeInfo", get(handle_exchange_info))
        .route("/fapi/v1/depth", get(handle_depth))
        .route("/fapi/v1/aggTrades", get(handle_agg_trades))
        .route("/fapi/v1/fundingRate", get(handle_funding_rate))
        .route("/fapi/v1/klines", get(handle_klines))
        .route("/ws", get(handle_ws_upgrade))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

async fn handle_exchange_info(State(state): State<MockMarketState>) -> impl IntoResponse {
    state.exchange_info_calls.fetch_add(1, Ordering::SeqCst);
    Json(load_fixture_json("http_exchange_info.json"))
}

async fn handle_depth(
    State(state): State<MockMarketState>,
    Query(_params): Query<std::collections::HashMap<String, String>>,
) -> impl IntoResponse {
    state.depth_calls.fetch_add(1, Ordering::SeqCst);
    let last_update_id = state.depth_last_update_id.load(Ordering::SeqCst) as u64;
    Json(json!({
        "lastUpdateId": last_update_id,
        "E": 1_736_000_000_000_i64,
        "T": 1_736_000_000_000_i64,
        "bids": [["95000.0", "1.500"], ["94999.5", "2.000"]],
        "asks": [["95001.0", "1.200"], ["95002.0", "3.000"]]
    }))
}

async fn handle_agg_trades() -> impl IntoResponse {
    Json(json!([
        {
            "a": 5001,
            "p": "95000.5",
            "q": "0.250",
            "f": 10,
            "l": 10,
            "T": 1_736_000_000_100_i64,
            "m": false
        }
    ]))
}

async fn handle_funding_rate() -> impl IntoResponse {
    Json(json!([
        {
            "symbol": "BTCUSDT",
            "fundingRate": "0.00010000",
            "fundingTime": 1_736_006_400_000_i64
        }
    ]))
}

async fn handle_klines() -> impl IntoResponse {
    Json(json!([[
        1_736_000_000_000_i64,
        "94900.0",
        "95100.0",
        "94850.0",
        "95050.0",
        "12.345",
        1_736_000_059_999_i64,
        "1172775.0",
        42,
        "6.000",
        "570000.0",
        "0"
    ]]))
}

async fn handle_ws_upgrade(
    ws: WebSocketUpgrade,
    State(state): State<MockMarketState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_socket(socket, state))
}

async fn handle_ws_socket(socket: WebSocket, state: MockMarketState) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.ws_tx.subscribe();

    let send_task = tokio::spawn(async move {
        while let Ok(text) = rx.recv().await {
            if sender.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(msg)) = receiver.next().await {
        if let Message::Text(text) = msg
            && let Ok(val) = serde_json::from_str::<Value>(&text)
        {
            let method = val
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let params: Vec<String> =
                val.get("params")
                    .and_then(Value::as_array)
                    .map_or_default(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(ToString::to_string)
                            .collect()
                    });
            match method {
                "SUBSCRIBE" => state.subscribes.lock().await.push(params),
                "UNSUBSCRIBE" => state.unsubscribes.lock().await.push(params),
                _ => {}
            }
        }
    }

    send_task.abort();
}

fn btc_perp() -> InstrumentId {
    InstrumentId::from("BTCUSDT-PERP.ASTER")
}

fn build_client(addr: SocketAddr, load_ids: Vec<String>) -> AsterDataClient {
    let config = AsterDataClientConfig {
        environment: AsterEnvironment::Mainnet,
        base_url_http: Some(format!("http://{addr}")),
        base_url_ws: Some(format!("ws://{addr}/ws")),
        instrument_provider: InstrumentProviderConfig {
            load_all: false,
            load_ids: Some(load_ids),
            ..Default::default()
        },
        ..Default::default()
    };
    AsterDataClient::new(ClientId::from("ASTER"), config).expect("client builds")
}

#[rstest]
#[tokio::test]
async fn test_data_client_load_ids_filter_and_book_depth_rejection() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);

    let state = MockMarketState::new();
    let addr = start_mock_server(state.clone()).await;
    let mut client = build_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);

    client.connect().await.expect("connect succeeds");
    assert!(client.is_connected());
    assert_eq!(state.exchange_info_calls.load(Ordering::SeqCst), 1);

    let mut loaded_ids = Vec::new();
    while let Ok(event) = rx.try_recv() {
        if let DataEvent::Data(Data::Instrument(inst)) = event {
            loaded_ids.push(inst.id());
        }
    }
    assert_eq!(loaded_ids, vec![btc_perp()]);

    // Aster has no depth10/L2-depth stream; subscribe_book_depth must reject cleanly.
    let depth_err = client
        .subscribe_book_depth(SubscribeBookDepth::new(
            btc_perp(),
            BookType::L2_MBP,
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            false,
            None,
            None,
        ))
        .expect_err("Aster does not support subscribe_book_depth");
    assert!(depth_err.to_string().contains("depth"), "{depth_err}");

    let req_depth_err = client
        .request_book_depth(RequestBookDepth::new(
            btc_perp(),
            None,
            None,
            None,
            None,
            Some(ClientId::from("ASTER")),
            UUID4::new(),
            UnixNanos::default(),
            None,
        ))
        .expect_err("Aster does not support request_book_depth");
    assert!(
        req_depth_err.to_string().contains("depth"),
        "{req_depth_err}"
    );

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_data_client_live_quotes_trades_and_mark_stream_refcount() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);

    let state = MockMarketState::new();
    let addr = start_mock_server(state.clone()).await;
    let mut client = build_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    client.connect().await.expect("connect succeeds");

    client
        .subscribe_quotes(SubscribeQuotes::new(
            btc_perp(),
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    client
        .subscribe_trades(SubscribeTrades::new(
            btc_perp(),
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    client
        .subscribe_mark_prices(SubscribeMarkPrices::new(
            btc_perp(),
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    client
        .subscribe_index_prices(SubscribeIndexPrices::new(
            btc_perp(),
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    client
        .subscribe_funding_rates(SubscribeFundingRates::new(
            btc_perp(),
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();

    wait_until_async(
        || {
            let state = state.clone();
            async move {
                let subs = state.subscribes.lock().await;
                let flat: Vec<String> = subs.iter().flatten().cloned().collect();
                flat.contains(&"btcusdt@bookTicker".to_string())
                    && flat.contains(&"btcusdt@aggTrade".to_string())
                    && flat.contains(&"btcusdt@markPrice@1s".to_string())
            }
        },
        Duration::from_secs(5),
    )
    .await;

    // markPrice@1s is shared across mark/index/funding: must only subscribe once.
    {
        let subs = state.subscribes.lock().await;
        let mark_count = subs
            .iter()
            .flatten()
            .filter(|s| s.as_str() == "btcusdt@markPrice@1s")
            .count();
        assert_eq!(mark_count, 1);
    }

    state.push_ws(&json!({
        "e": "bookTicker",
        "u": 1234,
        "s": "BTCUSDT",
        "b": "95000.0",
        "B": "1.250",
        "a": "95001.0",
        "A": "0.750",
        "T": 1_736_000_000_500_i64,
        "E": 1_736_000_000_501_i64
    }));
    state.push_ws(&json!({
        "e": "aggTrade",
        "E": 1_736_000_000_601_i64,
        "s": "BTCUSDT",
        "a": 9901,
        "p": "95000.5",
        "q": "0.100",
        "f": 1,
        "l": 1,
        "T": 1_736_000_000_600_i64,
        "m": true
    }));
    state.push_ws(&json!({
        "e": "markPriceUpdate",
        "E": 1_736_000_000_700_i64,
        "s": "BTCUSDT",
        "p": "95000.2",
        "i": "94999.8",
        "P": "95000.0",
        "r": "0.00010000",
        "T": 1_736_006_400_000_i64
    }));

    let mut saw_quote = false;
    let mut saw_trade = false;
    let mut saw_mark = false;
    let mut saw_index = false;
    let mut saw_funding = false;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !(saw_quote && saw_trade && saw_mark && saw_index && saw_funding) {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let event = tokio::time::timeout(remaining, rx.recv())
            .await
            .expect("timed out waiting for data events")
            .expect("channel open");
        match event {
            DataEvent::Data(Data::Quote(q)) => {
                assert_eq!(q.instrument_id, btc_perp());
                saw_quote = true;
            }
            DataEvent::Data(Data::Trade(t)) => {
                assert_eq!(t.instrument_id, btc_perp());
                saw_trade = true;
            }
            DataEvent::Data(Data::MarkPrice(m)) => {
                assert_eq!(m.instrument_id, btc_perp());
                saw_mark = true;
            }
            DataEvent::Data(Data::IndexPrice(i)) => {
                assert_eq!(i.instrument_id, btc_perp());
                saw_index = true;
            }
            DataEvent::Data(Data::FundingRate(f)) => {
                assert_eq!(f.instrument_id, btc_perp());
                saw_funding = true;
            }
            _ => {}
        }
    }

    // Unsubscribing mark price alone must NOT drop the shared markPrice@1s stream.
    client
        .unsubscribe_mark_prices(&UnsubscribeMarkPrices::new(
            btc_perp(),
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(state.unsubscribes.lock().await.is_empty());

    // Unsubscribing the remaining two interests must unsubscribe btcusdt@markPrice@1s.
    client
        .unsubscribe_index_prices(&UnsubscribeIndexPrices::new(
            btc_perp(),
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    client
        .unsubscribe_funding_rates(&UnsubscribeFundingRates::new(
            btc_perp(),
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();

    wait_until_async(
        || {
            let state = state.clone();
            async move {
                state
                    .unsubscribes
                    .lock()
                    .await
                    .iter()
                    .flatten()
                    .any(|s| s == "btcusdt@markPrice@1s")
            }
        },
        Duration::from_secs(5),
    )
    .await;

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_data_client_book_deltas_snapshot_sync_and_gap_recovery() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);

    let state = MockMarketState::new();
    let addr = start_mock_server(state.clone()).await;
    let mut client = build_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    client.connect().await.expect("connect succeeds");

    client
        .subscribe_book_deltas(SubscribeBookDeltas::new(
            btc_perp(),
            BookType::L2_MBP,
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            false,
            None,
            None,
        ))
        .unwrap();

    wait_until_async(
        || {
            let state = state.clone();
            async move {
                state
                    .subscribes
                    .lock()
                    .await
                    .iter()
                    .flatten()
                    .any(|s| s == "btcusdt@depth@100ms")
                    && state.depth_calls.load(Ordering::SeqCst) >= 1
            }
        },
        Duration::from_secs(5),
    )
    .await;

    // Push bridging diff (U <= 101 && u >= 101) followed by contiguous diff (pu = 102).
    state.push_ws(&json!({
        "e": "depthUpdate",
        "E": 1_736_000_001_000_i64,
        "T": 1_736_000_001_000_i64,
        "s": "BTCUSDT",
        "U": 100,
        "u": 102,
        "pu": 99,
        "b": [["95000.0", "1.750"]],
        "a": []
    }));
    state.push_ws(&json!({
        "e": "depthUpdate",
        "E": 1_736_000_001_100_i64,
        "T": 1_736_000_001_100_i64,
        "s": "BTCUSDT",
        "U": 103,
        "u": 104,
        "pu": 102,
        "b": [["95000.0", "0.000"]],
        "a": []
    }));

    let mut clear_batches = 0_usize;
    let mut incremental_batches = 0_usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while clear_batches < 1 || incremental_batches < 1 {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let event = tokio::time::timeout(remaining, rx.recv())
            .await
            .expect("timed out waiting for book deltas")
            .expect("channel open");
        if let DataEvent::Data(Data::BookDeltas(batch)) = event {
            if batch
                .deltas
                .first()
                .is_some_and(|d| d.action == BookAction::Clear)
            {
                clear_batches += 1;
            } else {
                incremental_batches += 1;
            }
        }
    }

    // Trigger a sequence gap (pu = 500 != 104) and confirm a resync snapshot fetch occurs.
    state.depth_last_update_id.store(600, Ordering::SeqCst);
    state.push_ws(&json!({
        "e": "depthUpdate",
        "E": 1_736_000_002_000_i64,
        "T": 1_736_000_002_000_i64,
        "s": "BTCUSDT",
        "U": 501,
        "u": 505,
        "pu": 500,
        "b": [["95010.0", "1.000"]],
        "a": []
    }));

    wait_until_async(
        || {
            let state = state.clone();
            async move { state.depth_calls.load(Ordering::SeqCst) >= 2 }
        },
        Duration::from_secs(5),
    )
    .await;

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_data_client_rest_requests() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);

    let state = MockMarketState::new();
    let addr = start_mock_server(state).await;
    let mut client = build_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    client.connect().await.expect("connect succeeds");

    client
        .request_trades(RequestTrades::new(
            btc_perp(),
            None,
            None,
            NonZeroUsize::new(10),
            Some(ClientId::from("ASTER")),
            UUID4::new(),
            UnixNanos::default(),
            None,
        ))
        .unwrap();
    client
        .request_funding_rates(RequestFundingRates::new(
            btc_perp(),
            None,
            None,
            NonZeroUsize::new(10),
            Some(ClientId::from("ASTER")),
            UUID4::new(),
            UnixNanos::default(),
            None,
        ))
        .unwrap();
    let bar_type = BarType::new(
        btc_perp(),
        BarSpecification::new(1, BarAggregation::Minute, PriceType::Last),
        AggregationSource::External,
    );
    client
        .request_bars(RequestBars::new(
            bar_type,
            None,
            None,
            NonZeroUsize::new(10),
            Some(ClientId::from("ASTER")),
            UUID4::new(),
            UnixNanos::default(),
            None,
        ))
        .unwrap();
    client
        .request_book_snapshot(RequestBookSnapshot::new(
            btc_perp(),
            NonZeroUsize::new(10),
            Some(ClientId::from("ASTER")),
            UUID4::new(),
            UnixNanos::default(),
            None,
        ))
        .unwrap();

    let mut saw_trades = false;
    let mut saw_funding = false;
    let mut saw_bars = false;
    let mut saw_book = false;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !(saw_trades && saw_funding && saw_bars && saw_book) {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let event = tokio::time::timeout(remaining, rx.recv())
            .await
            .expect("timed out waiting for REST responses")
            .expect("channel open");
        if let DataEvent::Response(resp) = event {
            match resp {
                DataResponse::Trades(r) => {
                    assert_eq!(r.data.len(), 1);
                    saw_trades = true;
                }
                DataResponse::FundingRates(r) => {
                    assert_eq!(r.data.len(), 1);
                    saw_funding = true;
                }
                DataResponse::Bars(r) => {
                    assert_eq!(r.data.len(), 1);
                    saw_bars = true;
                }
                DataResponse::Book(r) => {
                    assert_eq!(r.data.instrument_id, btc_perp());
                    saw_book = true;
                }
                _ => {}
            }
        }
    }

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_data_client_disconnect_reconnect_preserves_book_sync_and_rejects_bid_bars() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);

    let state = MockMarketState::new();
    let addr = start_mock_server(state.clone()).await;
    let mut client = build_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    client.connect().await.expect("connect succeeds");

    // Non-Last price type bars must be rejected cleanly on both subscribe and request.
    let bid_bar = BarType::new(
        btc_perp(),
        BarSpecification::new(1, BarAggregation::Minute, PriceType::Bid),
        AggregationSource::External,
    );
    assert!(
        client
            .subscribe_bars(SubscribeBars::new(
                bid_bar,
                Some(ClientId::from("ASTER")),
                None,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .is_err()
    );
    assert!(
        client
            .request_bars(RequestBars::new(
                bid_bar,
                None,
                None,
                NonZeroUsize::new(10),
                Some(ClientId::from("ASTER")),
                UUID4::new(),
                UnixNanos::default(),
                None,
            ))
            .is_err()
    );

    // Subscribe to book deltas, wait for initial snapshot, then disconnect + reconnect.
    client
        .subscribe_book_deltas(SubscribeBookDeltas::new(
            btc_perp(),
            BookType::L2_MBP,
            Some(ClientId::from("ASTER")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            false,
            None,
            None,
        ))
        .unwrap();

    wait_until_async(
        || {
            let state = state.clone();
            async move { state.depth_calls.load(Ordering::SeqCst) >= 1 }
        },
        Duration::from_secs(5),
    )
    .await;

    let before_disconnect = state.depth_calls.load(Ordering::SeqCst);
    client.disconnect().await.expect("disconnect succeeds");
    state.depth_last_update_id.store(200, Ordering::SeqCst);
    client.connect().await.expect("reconnect succeeds");

    wait_until_async(
        || {
            let state = state.clone();
            async move { state.depth_calls.load(Ordering::SeqCst) > before_disconnect }
        },
        Duration::from_secs(5),
    )
    .await;

    // Push bridging diff after reconnect and confirm snapshot + diff still synchronize.
    state.push_ws(&json!({
        "e": "depthUpdate",
        "E": 1_736_000_005_000_i64,
        "T": 1_736_000_005_000_i64,
        "s": "BTCUSDT",
        "U": 200,
        "u": 202,
        "pu": 199,
        "b": [["95050.0", "2.000"]],
        "a": []
    }));

    let mut saw_post_reconnect_deltas = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !saw_post_reconnect_deltas {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Some(DataEvent::Data(Data::BookDeltas(batch))) =
            tokio::time::timeout(remaining, rx.recv()).await.unwrap()
            && batch.deltas.iter().any(|d| d.sequence == 202)
        {
            saw_post_reconnect_deltas = true;
        }
    }

    // stop() followed by disconnect() must shut down cleanly without leaving transport active.
    client.stop().expect("stop succeeds");
    client.disconnect().await.expect("idempotent disconnect");
}
