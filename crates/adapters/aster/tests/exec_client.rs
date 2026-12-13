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

//! Integration tests for [`AsterExecutionClient`].

use std::{
    cell::RefCell,
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{
        Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use futures_util::{SinkExt, StreamExt};
use nautilus_aster::{
    common::{consts::ASTER_VENUE, enums::AsterEnvironment},
    config::AsterExecutionClientConfig,
    execution::AsterExecutionClient,
};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    live::runner::replace_exec_event_sender,
    messages::{
        ExecutionEvent, ExecutionReport,
        execution::{
            BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateOrderStatusReportBuilder,
            GeneratePositionStatusReportsBuilder, ModifyOrder, SubmitOrder,
        },
    },
    testing::wait_until_async,
};
use nautilus_core::{UUID4, UnixNanos, string::secret::SecretString};
use nautilus_live::{ExecutionClientCore, config::InstrumentProviderConfig};
use nautilus_model::{
    enums::{AccountType, OmsType, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce},
    events::OrderEventAny,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId,
    },
    orders::{Order, OrderAny, OrderTestBuilder},
    types::{Price, Quantity},
};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::broadcast;

const TEST_PRIVATE_KEY: &str = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TEST_SIGNER: &str = "0xFCAd0B19bB29D4674531d6f115237E16AfCE377c";
const TEST_USER: &str = "0x1111111111111111111111111111111111111111";

fn load_fixture_json(file: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test_data")
        .join(file);
    let raw = std::fs::read_to_string(path).unwrap();
    let val: Value = serde_json::from_str(&raw).unwrap();
    val.get("response").cloned().unwrap_or(val)
}

fn btc_perp() -> InstrumentId {
    InstrumentId::from("BTCUSDT-PERP.ASTER")
}

fn eth_perp() -> InstrumentId {
    InstrumentId::from("ETHUSDT-PERP.ASTER")
}

#[derive(Clone)]
enum SubmitBehavior {
    Accept,
    VenueError { status: u16, code: i64, msg: String },
    Ambiguous503,
}

#[derive(Clone)]
struct MockExecState {
    hedge_mode: Arc<AtomicBool>,
    balance_calls: Arc<AtomicUsize>,
    listen_key_creates: Arc<AtomicUsize>,
    open_orders_calls: Arc<AtomicUsize>,
    single_order_queries: Arc<AtomicUsize>,
    cancel_all_calls: Arc<AtomicUsize>,
    cancel_single_calls: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>>,
    submitted_params: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>>,
    submit_behavior: Arc<tokio::sync::Mutex<SubmitBehavior>>,
    cancel_should_fail: Arc<AtomicBool>,
    balances_payload: Arc<tokio::sync::Mutex<Value>>,
    open_orders_payload: Arc<tokio::sync::Mutex<Value>>,
    all_orders_payload: Arc<tokio::sync::Mutex<Value>>,
    user_trades_payload: Arc<tokio::sync::Mutex<Value>>,
    positions_payload: Arc<tokio::sync::Mutex<Value>>,
    single_order_payload: Arc<tokio::sync::Mutex<Value>>,
    ws_tx: broadcast::Sender<String>,
}

impl MockExecState {
    fn new() -> Self {
        let (ws_tx, _) = broadcast::channel(128);
        Self {
            hedge_mode: Arc::new(AtomicBool::new(false)),
            balance_calls: Arc::new(AtomicUsize::new(0)),
            listen_key_creates: Arc::new(AtomicUsize::new(0)),
            open_orders_calls: Arc::new(AtomicUsize::new(0)),
            single_order_queries: Arc::new(AtomicUsize::new(0)),
            cancel_all_calls: Arc::new(AtomicUsize::new(0)),
            cancel_single_calls: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            submitted_params: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            submit_behavior: Arc::new(tokio::sync::Mutex::new(SubmitBehavior::Accept)),
            cancel_should_fail: Arc::new(AtomicBool::new(false)),
            balances_payload: Arc::new(tokio::sync::Mutex::new(load_fixture_json(
                "http_balance_testnet_unknown_assets.json",
            ))),
            open_orders_payload: Arc::new(tokio::sync::Mutex::new(json!([]))),
            all_orders_payload: Arc::new(tokio::sync::Mutex::new(json!([]))),
            user_trades_payload: Arc::new(tokio::sync::Mutex::new(json!([]))),
            positions_payload: Arc::new(tokio::sync::Mutex::new(json!([]))),
            single_order_payload: Arc::new(tokio::sync::Mutex::new(load_fixture_json(
                "http_order.json",
            ))),
            ws_tx,
        }
    }

    fn push_ws(&self, payload: &Value) {
        let _ = self.ws_tx.send(payload.to_string());
    }
}

async fn start_mock_exec_server(state: MockExecState) -> SocketAddr {
    let app = Router::new()
        .route("/fapi/v1/exchangeInfo", get(handle_exchange_info))
        .route("/fapi/v3/positionSide/dual", get(handle_position_mode))
        .route("/fapi/v3/balance", get(handle_balances))
        .route("/fapi/v3/openOrders", get(handle_open_orders))
        .route("/fapi/v3/allOrders", get(handle_all_orders))
        .route("/fapi/v3/userTrades", get(handle_user_trades))
        .route("/fapi/v3/positionRisk", get(handle_position_risk))
        .route(
            "/fapi/v3/order",
            get(handle_get_order)
                .post(handle_post_order)
                .delete(handle_delete_order),
        )
        .route("/fapi/v3/allOpenOrders", delete(handle_delete_all_orders))
        .route(
            "/fapi/v3/listenKey",
            post(handle_create_listen_key)
                .put(handle_keepalive_listen_key)
                .delete(handle_delete_listen_key),
        )
        .route("/ws/{listen_key}", get(handle_user_ws))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

fn assert_signed_params(params: &HashMap<String, String>) {
    assert!(params.contains_key("user"), "missing user in {params:?}");
    assert!(
        params.contains_key("signer"),
        "missing signer in {params:?}"
    );
    assert!(params.contains_key("nonce"), "missing nonce in {params:?}");
    assert!(
        params.contains_key("signature"),
        "missing signature in {params:?}"
    );
}

async fn handle_exchange_info() -> impl IntoResponse {
    Json(load_fixture_json("http_exchange_info.json"))
}

async fn handle_position_mode(
    State(state): State<MockExecState>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    assert_signed_params(&params);
    Json(json!({
        "dualSidePosition": state.hedge_mode.load(Ordering::SeqCst)
    }))
}

async fn handle_balances(
    State(state): State<MockExecState>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    assert_signed_params(&params);
    state.balance_calls.fetch_add(1, Ordering::SeqCst);
    Json(state.balances_payload.lock().await.clone())
}

async fn handle_open_orders(
    State(state): State<MockExecState>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    assert_signed_params(&params);
    state.open_orders_calls.fetch_add(1, Ordering::SeqCst);
    Json(state.open_orders_payload.lock().await.clone())
}

async fn handle_all_orders(
    State(state): State<MockExecState>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    assert_signed_params(&params);
    Json(state.all_orders_payload.lock().await.clone())
}

async fn handle_user_trades(
    State(state): State<MockExecState>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    assert_signed_params(&params);
    Json(state.user_trades_payload.lock().await.clone())
}

async fn handle_position_risk(
    State(state): State<MockExecState>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    assert_signed_params(&params);
    Json(state.positions_payload.lock().await.clone())
}

async fn handle_get_order(
    State(state): State<MockExecState>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    assert_signed_params(&params);
    state.single_order_queries.fetch_add(1, Ordering::SeqCst);
    Json(state.single_order_payload.lock().await.clone())
}

async fn handle_post_order(State(state): State<MockExecState>, body: String) -> Response {
    let params: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect();
    assert_signed_params(&params);
    state.submitted_params.lock().await.push(params.clone());

    let behavior = state.submit_behavior.lock().await.clone();
    match behavior {
        SubmitBehavior::Accept => {
            let mut order = load_fixture_json("http_order.json");
            if let Some(cid) = params.get("newClientOrderId") {
                order["clientOrderId"] = json!(cid);
            }
            if let Some(sym) = params.get("symbol") {
                order["symbol"] = json!(sym);
            }
            (StatusCode::OK, Json(order)).into_response()
        }
        SubmitBehavior::VenueError { status, code, msg } => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST),
            Json(json!({ "code": code, "msg": msg })),
        )
            .into_response(),
        SubmitBehavior::Ambiguous503 => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "code": -1006, "msg": "An unexpected response was received" })),
        )
            .into_response(),
    }
}

async fn handle_delete_order(State(state): State<MockExecState>, body: String) -> Response {
    let params: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect();
    assert_signed_params(&params);
    state.cancel_single_calls.lock().await.push(params);
    if state.cancel_should_fail.load(Ordering::SeqCst) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "code": -2011, "msg": "Unknown order sent." })),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        Json(load_fixture_json("http_cancel_order.json")),
    )
        .into_response()
}

async fn handle_delete_all_orders(
    State(state): State<MockExecState>,
    body: String,
) -> impl IntoResponse {
    let params: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect();
    assert_signed_params(&params);
    state.cancel_all_calls.fetch_add(1, Ordering::SeqCst);
    Json(load_fixture_json("http_cancel_all_orders.json"))
}

async fn handle_create_listen_key(
    State(state): State<MockExecState>,
    body: String,
) -> impl IntoResponse {
    let params: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect();
    assert_signed_params(&params);
    let n = state.listen_key_creates.fetch_add(1, Ordering::SeqCst) + 1;
    Json(json!({ "listenKey": format!("listen-key-{n}") }))
}

async fn handle_keepalive_listen_key(body: String) -> impl IntoResponse {
    let params: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect();
    assert_signed_params(&params);
    Json(json!({}))
}

async fn handle_delete_listen_key(body: String) -> impl IntoResponse {
    let params: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect();
    assert_signed_params(&params);
    Json(json!({}))
}

async fn handle_user_ws(
    ws: WebSocketUpgrade,
    Path(_listen_key): Path<String>,
    State(state): State<MockExecState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_user_ws_socket(socket, state))
}

async fn handle_user_ws_socket(socket: WebSocket, state: MockExecState) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.ws_tx.subscribe();

    let send_task = tokio::spawn(async move {
        while let Ok(text) = rx.recv().await {
            if sender.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(_)) = receiver.next().await {}
    send_task.abort();
}

fn build_exec_client(
    addr: SocketAddr,
    load_ids: Vec<String>,
) -> (AsterExecutionClient, Rc<RefCell<Cache>>) {
    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = ExecutionClientCore::new(
        TraderId::from("TRADER-001"),
        ClientId::from("ASTER"),
        *ASTER_VENUE,
        OmsType::Netting,
        AccountId::from("ASTER-001"),
        AccountType::Margin,
        None,
        cache.clone(),
    );
    let config = AsterExecutionClientConfig {
        account_id: AccountId::from("ASTER-001"),
        environment: AsterEnvironment::Mainnet,
        user_address: Some(TEST_USER.to_string()),
        signer_address: Some(TEST_SIGNER.to_string()),
        signer_private_key: Some(SecretString::from(TEST_PRIVATE_KEY)),
        base_url_http: Some(format!("http://{addr}")),
        base_url_ws: Some(format!("ws://{addr}/ws")),
        instrument_provider: InstrumentProviderConfig {
            load_all: false,
            load_ids: Some(load_ids),
            ..Default::default()
        },
        ..Default::default()
    };
    let client = AsterExecutionClient::new(core, config).expect("exec client builds");
    (client, cache)
}

fn sample_limit_order(client_order_id: &str, post_only: bool) -> OrderAny {
    OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(btc_perp())
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.010"))
        .price(Price::from("90000.0"))
        .time_in_force(TimeInForce::Gtc)
        .post_only(post_only)
        .client_order_id(ClientOrderId::from(client_order_id))
        .build()
}

fn cache_and_submit_cmd(cache: &Rc<RefCell<Cache>>, order: OrderAny) -> SubmitOrder {
    let init = order.init_event().clone();
    let cmd = SubmitOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("ASTER")),
        StrategyId::from("STRAT-001"),
        order.instrument_id(),
        order.client_order_id(),
        init,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
    );
    cache
        .borrow_mut()
        .add_order(order, None, None, false)
        .unwrap();
    cmd
}

#[rstest]
#[tokio::test]
async fn test_exec_client_rejects_hedge_mode_on_connect() {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);

    let state = MockExecState::new();
    state.hedge_mode.store(true, Ordering::SeqCst);
    let addr = start_mock_exec_server(state).await;

    let (mut client, _cache) = build_exec_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    let err = client
        .connect()
        .await
        .expect_err("hedge mode must fail connect");
    assert!(err.to_string().contains("hedge (dual-side)"), "{err}");
    assert!(!client.is_connected());
}

#[rstest]
#[tokio::test]
async fn test_exec_client_connect_balances_submit_fill_and_modify_denied() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);

    let state = MockExecState::new();
    let addr = start_mock_exec_server(state.clone()).await;

    let (mut client, cache) = build_exec_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    assert!(client.requires_authoritative_fills());
    assert!(client.retain_unresolved_submissions());

    client.connect().await.expect("connect succeeds");
    assert!(client.is_connected());
    assert_eq!(state.listen_key_creates.load(Ordering::SeqCst), 1);

    // First emitted event should be AccountState with unknown assets + clamped free <= total.
    let acct_event = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("account state emitted")
        .expect("channel open");
    match acct_event {
        ExecutionEvent::Account(acct) => {
            assert!(!acct.balances.is_empty());
            assert!(
                acct.balances
                    .iter()
                    .any(|b| b.currency.code.as_str() == "ASTER")
            );
            for b in &acct.balances {
                assert!(
                    b.free <= b.total,
                    "clamped balance invariant violated: {b:?}"
                );
            }
        }
        other => panic!("expected Account event first, got {other:?}"),
    }

    // Submit a post-only limit order and verify GTX is sent on the wire.
    let order = sample_limit_order("aster-ord-001", true);
    let submit_cmd = cache_and_submit_cmd(&cache, order);
    client.submit_order(submit_cmd).expect("submit dispatches");

    let submitted = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("OrderSubmitted")
        .expect("channel open");
    assert!(matches!(
        submitted,
        ExecutionEvent::Order(OrderEventAny::Submitted(_))
    ));

    wait_until_async(
        || {
            let state = state.clone();
            async move { !state.submitted_params.lock().await.is_empty() }
        },
        Duration::from_secs(3),
    )
    .await;
    {
        let sent = state.submitted_params.lock().await;
        assert_eq!(sent[0].get("timeInForce").map(String::as_str), Some("GTX"));
        assert_eq!(
            sent[0].get("newClientOrderId").map(String::as_str),
            Some("aster-ord-001")
        );
    }

    // Push ORDER_TRADE_UPDATE TRADE fill over WS and assert OrderWithFills report arrives.
    state.push_ws(&json!({
        "e": "ORDER_TRADE_UPDATE",
        "E": 1_736_000_010_000_i64,
        "T": 1_736_000_010_000_i64,
        "o": {
            "s": "BTCUSDT",
            "c": "aster-ord-001",
            "S": "BUY",
            "o": "LIMIT",
            "f": "GTX",
            "q": "0.010",
            "p": "90000.0",
            "ap": "90000.0",
            "sp": "0",
            "x": "TRADE",
            "X": "FILLED",
            "i": 123_456_789_i64,
            "l": "0.010",
            "z": "0.010",
            "L": "90000.0",
            "N": "USDT",
            "n": "0.018",
            "T": 1_736_000_010_000_i64,
            "t": 777_001_i64,
            "m": true,
            "R": false,
            "ps": "BOTH"
        }
    }));

    let mut saw_fill_bundle = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !saw_fill_bundle {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let ev = tokio::time::timeout(remaining, rx.recv())
            .await
            .expect("fill report bundle")
            .expect("channel open");
        if let ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, fills)) = ev {
            assert_eq!(order.order_status, OrderStatus::Filled);
            assert_eq!(fills.len(), 1);
            assert_eq!(fills[0].trade_id.as_str(), "777001");
            saw_fill_bundle = true;
        }
    }

    // modify_order must emit OrderModifyDenied with matching causation_id.
    let modify_cmd_id = UUID4::new();
    client
        .modify_order(ModifyOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("ASTER")),
            StrategyId::from("STRAT-001"),
            btc_perp(),
            ClientOrderId::from("aster-ord-001"),
            Some(VenueOrderId::from("123456789")),
            Some(Quantity::from("0.020")),
            Some(Price::from("90100.0")),
            None,
            modify_cmd_id,
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("modify_order succeeds by emitting OrderModifyDenied");

    let denied = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("OrderModifyDenied")
        .expect("channel open");
    match denied {
        ExecutionEvent::Order(OrderEventAny::ModifyDenied(ev)) => {
            assert_eq!(ev.causation_id, Some(modify_cmd_id));
        }
        other => panic!("expected ModifyDenied, got {other:?}"),
    }

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_exec_client_rejection_post_only_and_ambiguous_submission() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);

    let state = MockExecState::new();
    let addr = start_mock_exec_server(state.clone()).await;
    let (mut client, cache) = build_exec_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    client.connect().await.expect("connect succeeds");
    // Drain initial account state.
    let _ = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await;

    // 1. Venue leverage error -2027 preserves "Aster error -2027: ..." format for consumers.
    *state.submit_behavior.lock().await = SubmitBehavior::VenueError {
        status: 400,
        code: -2027,
        msg: "Exceeded the maximum allowable position at current leverage.".to_string(),
    };
    let cmd1 = cache_and_submit_cmd(&cache, sample_limit_order("rej-2027", false));
    client.submit_order(cmd1).unwrap();

    let mut saw_2027 = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !saw_2027 {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Some(ExecutionEvent::Order(OrderEventAny::Rejected(rej))) =
            tokio::time::timeout(remaining, rx.recv()).await.unwrap()
        {
            assert!(
                rej.reason.as_str().contains("Aster error -2027 ")
                    || rej.reason.as_str().contains("Aster error -2027:"),
                "{}",
                rej.reason
            );
            assert!(!rej.due_post_only);
            saw_2027 = true;
        }
    }

    // 2. Post-only rejection -5022 sets due_post_only = true.
    *state.submit_behavior.lock().await = SubmitBehavior::VenueError {
        status: 400,
        code: -5022,
        msg:
            "Due to the order could not be executed as maker, the Post Only order will be rejected."
                .to_string(),
    };
    let cmd2 = cache_and_submit_cmd(&cache, sample_limit_order("rej-5022", true));
    client.submit_order(cmd2).unwrap();

    let mut saw_post_only = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !saw_post_only {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Some(ExecutionEvent::Order(OrderEventAny::Rejected(rej))) =
            tokio::time::timeout(remaining, rx.recv()).await.unwrap()
        {
            assert!(rej.due_post_only);
            saw_post_only = true;
        }
    }

    // 3. Ambiguous 503/-1006 must NOT emit OrderRejected.
    *state.submit_behavior.lock().await = SubmitBehavior::Ambiguous503;
    let cmd3 = cache_and_submit_cmd(&cache, sample_limit_order("ambig-503", false));
    client.submit_order(cmd3).unwrap();

    // Expect Submitted, then NO Rejected within 250ms.
    let submitted = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        submitted,
        ExecutionEvent::Order(OrderEventAny::Submitted(_))
    ));
    let next = tokio::time::timeout(Duration::from_millis(250), rx.recv()).await;
    assert!(
        next.is_err(),
        "ambiguous 503 must not emit OrderRejected, got {next:?}"
    );

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_exec_client_cancel_paths_and_cancel_rejected() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);

    let state = MockExecState::new();
    let addr = start_mock_exec_server(state.clone()).await;
    let (mut client, _cache) = build_exec_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    client.connect().await.expect("connect succeeds");
    let _ = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await;

    // 1. Cancel failure emits OrderCancelRejected with causation_id.
    state.cancel_should_fail.store(true, Ordering::SeqCst);
    let cancel_cmd_id = UUID4::new();
    client
        .cancel_order(CancelOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("ASTER")),
            StrategyId::from("STRAT-001"),
            btc_perp(),
            ClientOrderId::from("missing-order"),
            Some(VenueOrderId::from("999")),
            cancel_cmd_id,
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();

    let ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("CancelRejected")
        .expect("channel open");
    match ev {
        ExecutionEvent::Order(OrderEventAny::CancelRejected(rej)) => {
            assert_eq!(rej.causation_id, Some(cancel_cmd_id));
            assert!(
                rej.reason.as_str().contains("Aster error -2011 ")
                    || rej.reason.as_str().contains("Aster error -2011:"),
                "{}",
                rej.reason
            );
        }
        other => panic!("expected CancelRejected, got {other:?}"),
    }

    // 2. Unfiltered cancel_all_orders uses DELETE /fapi/v3/allOpenOrders.
    state.cancel_should_fail.store(false, Ordering::SeqCst);
    client
        .cancel_all_orders(CancelAllOrders::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("ASTER")),
            StrategyId::from("STRAT-001"),
            btc_perp(),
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
            async move { state.cancel_all_calls.load(Ordering::SeqCst) == 1 }
        },
        Duration::from_secs(3),
    )
    .await;

    // 3. Side-filtered cancel_all_orders cancels only matching side via DELETE /fapi/v3/order.
    *state.open_orders_payload.lock().await = load_fixture_json("http_open_orders.json");
    state.cancel_single_calls.lock().await.clear();
    client
        .cancel_all_orders(CancelAllOrders::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("ASTER")),
            StrategyId::from("STRAT-001"),
            btc_perp(),
            Some(OrderSide::Buy),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();

    wait_until_async(
        || {
            let state = state.clone();
            async move { !state.cancel_single_calls.lock().await.is_empty() }
        },
        Duration::from_secs(3),
    )
    .await;

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_exec_client_account_update_refresh_and_listen_key_expired_reconnect() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);

    let state = MockExecState::new();
    let addr = start_mock_exec_server(state.clone()).await;
    let (mut client, _cache) = build_exec_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    client.connect().await.expect("connect succeeds");
    let _ = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await;
    let baseline_balances = state.balance_calls.load(Ordering::SeqCst);

    // Push ACCOUNT_UPDATE with zero wallet balance -> emits drained zero AccountState directly,
    // and non-zero wallet balance -> triggers REST balance refresh.
    state.push_ws(&json!({
        "e": "ACCOUNT_UPDATE",
        "E": 1_736_000_020_000_i64,
        "T": 1_736_000_020_000_i64,
        "a": {
            "m": "ORDER",
            "B": [
                { "a": "USDT", "wb": "0.00000000", "cw": "0.00000000", "bc": "0" },
                { "a": "USDC", "wb": "25.00000000", "cw": "25.00000000", "bc": "0" }
            ],
            "P": []
        }
    }));

    let mut saw_zero_usdt = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !saw_zero_usdt {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Some(ExecutionEvent::Account(acct)) =
            tokio::time::timeout(remaining, rx.recv()).await.unwrap()
            && acct
                .balances
                .iter()
                .any(|b| b.currency.code.as_str() == "USDT" && b.total.is_zero())
        {
            saw_zero_usdt = true;
        }
    }

    wait_until_async(
        || {
            let state = state.clone();
            async move { state.balance_calls.load(Ordering::SeqCst) > baseline_balances }
        },
        Duration::from_secs(3),
    )
    .await;

    // Push listenKeyExpired -> creates a new listenKey and runs reconnect sweep.
    let baseline_open = state.open_orders_calls.load(Ordering::SeqCst);
    state.push_ws(&json!({
        "e": "listenKeyExpired",
        "E": 1_736_000_030_000_i64
    }));

    wait_until_async(
        || {
            let state = state.clone();
            async move {
                state.listen_key_creates.load(Ordering::SeqCst) >= 2
                    && state.open_orders_calls.load(Ordering::SeqCst) > baseline_open
            }
        },
        Duration::from_secs(5),
    )
    .await;

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_exec_client_positions_omit_means_flat_and_mass_status_orphan_fill() {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);

    let state = MockExecState::new();
    // Position payload has only BTCUSDT closed; ETHUSDT is omitted and must synthesize Flat.
    *state.positions_payload.lock().await = json!([
        {
            "symbol": "BTCUSDT",
            "positionAmt": "0.050",
            "entryPrice": "95000.0",
            "markPrice": "95100.0",
            "unRealizedProfit": "5.0",
            "liquidationPrice": "50000.0",
            "leverage": "5",
            "marginType": "cross",
            "isolatedMargin": "0.0",
            "isAutoAddMargin": "false",
            "positionSide": "BOTH",
            "updateTime": 1_736_000_000_000_i64
        }
    ]);

    // Orphan fill references orderId 123456789 not in allOrders -> triggers GET /fapi/v3/order.
    *state.all_orders_payload.lock().await = json!([]);
    *state.user_trades_payload.lock().await = load_fixture_json("http_user_trades.json");

    let addr = start_mock_exec_server(state.clone()).await;
    let (mut client, _cache) = build_exec_client(
        addr,
        vec![
            "BTCUSDT-PERP.ASTER".to_string(),
            "ETHUSDT-PERP.ASTER".to_string(),
        ],
    );
    client.connect().await.expect("connect succeeds");

    assert!(client.provides_bulk_position_coverage(btc_perp()));
    assert!(client.provides_bulk_position_coverage(eth_perp()));
    assert!(!client.provides_bulk_position_coverage(InstrumentId::from("SOLUSDT-PERP.ASTER")));

    let pos_cmd = GeneratePositionStatusReportsBuilder::default()
        .command_id(UUID4::new())
        .ts_init(UnixNanos::default())
        .build()
        .unwrap();
    let positions = client
        .generate_position_status_reports(&pos_cmd)
        .await
        .expect("position reports");
    assert_eq!(positions.len(), 2);
    let btc_pos = positions
        .iter()
        .find(|p| p.instrument_id == btc_perp())
        .unwrap();
    let eth_pos = positions
        .iter()
        .find(|p| p.instrument_id == eth_perp())
        .unwrap();
    assert_eq!(btc_pos.position_side, PositionSide::Long);
    assert_eq!(eth_pos.position_side, PositionSide::Flat);

    let mass = client
        .generate_mass_status(Some(10))
        .await
        .expect("mass status")
        .expect("Some(ExecutionMassStatus)");
    assert!(
        state.single_order_queries.load(Ordering::SeqCst) >= 1,
        "orphan fill must fetch missing parent order via GET /fapi/v3/order"
    );
    assert!(!mass.fill_reports().is_empty());
    assert!(!mass.order_reports().is_empty());

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_exec_client_codex_reconciliation_regressions() {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);

    let state = MockExecState::new();
    // Resting older GTC order present ONLY in openOrders (absent from bounded allOrders).
    let mut resting = load_fixture_json("http_order.json");
    resting["orderId"] = json!(555_111);
    resting["symbol"] = json!("BTCUSDT");
    resting["clientOrderId"] = json!("older-gtc-resting");
    *state.open_orders_payload.lock().await = json!([resting]);
    *state.all_orders_payload.lock().await = json!([]);
    *state.user_trades_payload.lock().await = json!([]);
    *state.positions_payload.lock().await = json!([]);

    let addr = start_mock_exec_server(state.clone()).await;
    let (mut client, _cache) = build_exec_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    client.connect().await.expect("connect succeeds");

    // 1. Default mass status (lookback_mins = None) must include older openOrders AND set explicit
    // report window (never claiming unbounded when a 24h cutoff was applied).
    let mass = client
        .generate_mass_status(None)
        .await
        .expect("mass status")
        .expect("Some(ExecutionMassStatus)");
    assert!(
        mass.order_reports()
            .values()
            .any(|r| r.venue_order_id == VenueOrderId::from("555111")),
        "older resting open order must be merged into mass status"
    );
    assert!(
        mass.lookback_start().is_some(),
        "default 24h-bounded mass status must publish explicit lookback_start"
    );

    // 2. Unloaded instrument probe must return Err, NOT Ok(None).
    let unloaded_cmd = GenerateOrderStatusReportBuilder::default()
        .instrument_id(Some(InstrumentId::from("SOLUSDT-PERP.ASTER")))
        .venue_order_id(Some(VenueOrderId::from("999")))
        .command_id(UUID4::new())
        .ts_init(UnixNanos::default())
        .build()
        .unwrap();
    assert!(
        client
            .generate_order_status_report(&unloaded_cmd)
            .await
            .is_err(),
        "unloaded instrument must error instead of reporting venue absence Ok(None)"
    );

    // 3. Unparseable in-scope position row must fail instead of emitting a partial snapshot.
    *state.positions_payload.lock().await = json!([
        {
            "symbol": "BTCUSDT",
            "positionAmt": "not-a-decimal",
            "entryPrice": "95000.0",
            "markPrice": "95100.0",
            "unRealizedProfit": "0",
            "liquidationPrice": "0",
            "leverage": "5",
            "marginType": "cross",
            "isolatedMargin": "0",
            "isAutoAddMargin": "false",
            "positionSide": "BOTH",
            "updateTime": 1_736_000_000_000_i64
        }
    ]);
    let pos_cmd = GeneratePositionStatusReportsBuilder::default()
        .command_id(UUID4::new())
        .ts_init(UnixNanos::default())
        .build()
        .unwrap();
    assert!(
        client
            .generate_position_status_reports(&pos_cmd)
            .await
            .is_err(),
        "malformed in-scope position row must return Err to prevent synthetic flat closure"
    );

    client.disconnect().await.expect("disconnect succeeds");
}

#[rstest]
#[tokio::test]
async fn test_exec_client_missing_load_id_fails_connect_and_batch_cancel_dispatches() {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);

    let state = MockExecState::new();
    let addr = start_mock_exec_server(state.clone()).await;

    // 1. Explicitly requested load_id absent from exchangeInfo must fail connect().
    let (mut missing_client, _cache) =
        build_exec_client(addr, vec!["DOESNOTEXISTUSDT-PERP.ASTER".to_string()]);
    let err = missing_client
        .connect()
        .await
        .expect_err("missing selected execution instrument must fail connect");
    assert!(
        err.to_string().contains("DOESNOTEXISTUSDT-PERP.ASTER"),
        "{err}"
    );

    // 2. batch_cancel_orders dispatches each constituent cancel to DELETE /fapi/v3/order.
    let (mut client, _cache) = build_exec_client(addr, vec!["BTCUSDT-PERP.ASTER".to_string()]);
    client.connect().await.expect("connect succeeds");
    state.cancel_single_calls.lock().await.clear();

    let batch = BatchCancelOrders::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("ASTER")),
        StrategyId::from("STRAT-001"),
        btc_perp(),
        vec![
            CancelOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from("ASTER")),
                StrategyId::from("STRAT-001"),
                btc_perp(),
                ClientOrderId::from("batch-c1"),
                Some(VenueOrderId::from("1001")),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ),
            CancelOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from("ASTER")),
                StrategyId::from("STRAT-001"),
                btc_perp(),
                ClientOrderId::from("batch-c2"),
                Some(VenueOrderId::from("1002")),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ),
        ],
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    client.batch_cancel_orders(batch).unwrap();

    wait_until_async(
        || {
            let state = state.clone();
            async move { state.cancel_single_calls.lock().await.len() == 2 }
        },
        Duration::from_secs(3),
    )
    .await;

    client.disconnect().await.expect("disconnect succeeds");
}
