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

use std::{
    cell::RefCell,
    collections::HashMap,
    rc::Rc,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{Json, Router, body::Bytes, extract::Query, http::StatusCode, routing::get};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use nautilus_backpack::{
    common::{consts::BACKPACK_VENUE, credential::BackpackCredential},
    config::BackpackExecutionClientConfig,
    execution::BackpackExecutionClient,
};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    live::runner::replace_exec_event_sender,
    messages::{
        ExecutionEvent,
        execution::{CancelAllOrders, CancelOrder, ModifyOrder, SubmitOrder},
    },
};
use nautilus_core::{UUID4, UnixNanos, string::secret::SecretString};
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    enums::{AccountType, OmsType, OrderSide, OrderType, TimeInForce},
    events::OrderEventAny,
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId},
    orders::OrderTestBuilder,
    types::{Price, Quantity},
};
use nautilus_network::websocket::TransportBackend;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};
use tokio_tungstenite::{accept_async, tungstenite::Message as TgMessage};

static EXEC_SENDER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn test_execution_client_submit_cancel_modify_denied_and_mass_status() {
    let _guard = EXEC_SENDER_LOCK.lock().await;
    let seen_fill_queries = Arc::new(Mutex::new(Vec::<HashMap<String, String>>::new()));
    let seen_fill_queries_srv = Arc::clone(&seen_fill_queries);
    let app = Router::new()
        .route(
            "/api/v1/markets",
            get(|| async {
                Json(json!([{
                    "baseSymbol": "SOL",
                    "quoteSymbol": "USDC",
                    "symbol": "SOL_USDC_PERP",
                    "marketType": "PERP",
                    "orderBookState": "Open",
                    "visible": true,
                    "fundingInterval": 3_600_000,
                    "filters": {
                        "price": {"minPrice": "0.01", "maxPrice": "10000", "tickSize": "0.01"},
                        "quantity": {"minQuantity": "0.01", "maxQuantity": null, "stepSize": "0.01"}
                    }
                }]))
            }),
        )
        .route("/api/v1/orders", get(|| async { Json(json!([])) }))
        .route(
            "/api/v1/capital/collateral",
            get(|| async {
                Json(json!({
                    "assetsValue": "500.00",
                    "borrowLiability": "0",
                    "collateral": [],
                    "imf": "0.05",
                    "unsettledEquity": "10.00",
                    "liabilitiesValue": "0",
                    "marginFraction": "0.50",
                    "mmf": "0.025",
                    "netEquity": "510.00",
                    "netEquityAvailable": "480.00",
                    "netEquityLocked": "30.00",
                    "netExposureFutures": "600.00",
                    "pnlUnrealized": "10.00"
                }))
            }),
        )
        .route(
            "/api/v1/position",
            get(|| async {
                Json(json!([{
                    "symbol": "SOL_USDC_PERP",
                    "netQuantity": "2.00",
                    "entryPrice": "150.00",
                    "markPrice": "155.00",
                    "pnlRealized": "0",
                    "pnlUnrealized": "10.00",
                    "imf": "0.05",
                    "mmf": "0.025",
                    "positionId": "777"
                }]))
            }),
        )
        .route("/wapi/v1/history/orders", get(|| async { Json(json!([])) }))
        .route(
            "/wapi/v1/history/fills",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let recorded = Arc::clone(&seen_fill_queries_srv);
                async move {
                    recorded.lock().unwrap().push(params.clone());
                    if params.get("orderId").map(String::as_str) == Some("bp-ioc-partial") {
                        return Json(json!([{
                            "clientId": "2",
                            "fee": "0.01",
                            "feeSymbol": "USDC",
                            "isMaker": false,
                            "orderId": "bp-ioc-partial",
                            "price": "100.00",
                            "quantity": "0.04",
                            "side": "Bid",
                            "symbol": "SOL_USDC_PERP",
                            "systemOrderType": null,
                            "timestamp": "2026-10-01T00:00:00.500Z",
                            "tradeId": 55501
                        }]));
                    }
                    Json(json!([]))
                }
            }),
        )
        .route(
            "/api/v1/order",
            axum::routing::post(|body: Bytes| async move {
                let v: Value = serde_json::from_slice(&body).unwrap();
                if v["price"].as_str() == Some("429.00") {
                    return (
                        StatusCode::TOO_MANY_REQUESTS,
                        Json(
                            json!({"code": "TOO_MANY_REQUESTS", "message": "Rate limit exceeded"}),
                        ),
                    );
                }
                if v["timeInForce"].as_str() == Some("IOC") {
                    return (
                        StatusCode::OK,
                        Json(json!({
                            "id": "bp-ioc-partial",
                            "clientId": v["clientId"],
                            "createdAt": 1_790_915_500_000_i64,
                            "executedQuantity": "0.04",
                            "executedQuoteQuantity": "4.00",
                            "orderType": "Limit",
                            "postOnly": false,
                            "price": v["price"],
                            "quantity": v["quantity"],
                            "reduceOnly": false,
                            "side": "Bid",
                            "status": "Expired",
                            "symbol": v["symbol"],
                            "timeInForce": "IOC"
                        })),
                    );
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "id": "bp-ord-1",
                        "clientId": v["clientId"],
                        "createdAt": 1_790_915_500_000_i64,
                        "executedQuantity": "0",
                        "executedQuoteQuantity": "0",
                        "orderType": "Limit",
                        "postOnly": true,
                        "price": v["price"],
                        "quantity": v["quantity"],
                        "reduceOnly": false,
                        "side": "Bid",
                        "status": "New",
                        "symbol": v["symbol"],
                        "timeInForce": "GTC"
                    })),
                )
            })
            .delete(|body: Bytes| async move {
                let v: Value = serde_json::from_slice(&body).unwrap();
                Json(json!({
                    "id": v["orderId"],
                    "clientId": 1,
                    "createdAt": 1_790_915_500_000_i64,
                    "executedQuantity": "0",
                    "executedQuoteQuantity": "0",
                    "orderType": "Limit",
                    "postOnly": true,
                    "price": "100.00",
                    "quantity": "0.10",
                    "reduceOnly": false,
                    "side": "Bid",
                    "status": "Cancelled",
                    "symbol": v["symbol"],
                    "timeInForce": "GTC"
                }))
            }),
        );

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(http_listener, app).await.unwrap();
    });

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        while let Some(Ok(TgMessage::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            assert!(v["id"].is_string());
            let ack = json!({"id": v["id"], "error": null});
            let _ = ws.send(TgMessage::Text(ack.to_string().into())).await;
        }
    });

    let (tx, mut rx) = mpsc::unbounded_channel();
    replace_exec_event_sender(tx);

    let cache = Rc::new(RefCell::new(Cache::default()));
    let order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(TraderId::from("TRADER-001"))
        .strategy_id(StrategyId::from("STRAT-001"))
        .instrument_id(InstrumentId::from("SOL_USDC_PERP.BACKPACK"))
        .client_order_id(ClientOrderId::from("O-1"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.10"))
        .price(Price::from("100.00"))
        .time_in_force(TimeInForce::Gtc)
        .post_only(true)
        .build();
    let unloaded_order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(TraderId::from("TRADER-001"))
        .strategy_id(StrategyId::from("STRAT-001"))
        .instrument_id(InstrumentId::from("BTC_USDC_PERP.BACKPACK"))
        .client_order_id(ClientOrderId::from("O-UNLOADED"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.01"))
        .price(Price::from("80000.0"))
        .time_in_force(TimeInForce::Gtc)
        .post_only(true)
        .build();
    let ioc_order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(TraderId::from("TRADER-001"))
        .strategy_id(StrategyId::from("STRAT-001"))
        .instrument_id(InstrumentId::from("SOL_USDC_PERP.BACKPACK"))
        .client_order_id(ClientOrderId::from("O-IOC"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.10"))
        .price(Price::from("100.00"))
        .time_in_force(TimeInForce::Ioc)
        .post_only(false)
        .build();
    let rate_limit_order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(TraderId::from("TRADER-001"))
        .strategy_id(StrategyId::from("STRAT-001"))
        .instrument_id(InstrumentId::from("SOL_USDC_PERP.BACKPACK"))
        .client_order_id(ClientOrderId::from("O-429"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.10"))
        .price(Price::from("429.00"))
        .time_in_force(TimeInForce::Gtc)
        .post_only(true)
        .build();
    let ext_order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(TraderId::from("TRADER-001"))
        .strategy_id(StrategyId::from("STRAT-001"))
        .instrument_id(InstrumentId::from("SOL_USDC_PERP.BACKPACK"))
        .client_order_id(ClientOrderId::from("O-EXT"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.10"))
        .price(Price::from("100.00"))
        .time_in_force(TimeInForce::Gtc)
        .post_only(true)
        .build();
    let after_stop_order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(TraderId::from("TRADER-001"))
        .strategy_id(StrategyId::from("STRAT-001"))
        .instrument_id(InstrumentId::from("SOL_USDC_PERP.BACKPACK"))
        .client_order_id(ClientOrderId::from("O-AFTER-STOP"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.10"))
        .price(Price::from("100.00"))
        .time_in_force(TimeInForce::Gtc)
        .post_only(true)
        .build();
    {
        let mut c = cache.borrow_mut();
        c.add_order(order.clone(), None, None, false).unwrap();
        c.add_order(unloaded_order.clone(), None, None, false)
            .unwrap();
        c.add_order(ioc_order.clone(), None, None, false).unwrap();
        c.add_order(rate_limit_order.clone(), None, None, false)
            .unwrap();
        c.add_order(ext_order.clone(), None, None, false).unwrap();
        c.add_order(after_stop_order.clone(), None, None, false)
            .unwrap();
    }

    let core = ExecutionClientCore::new(
        TraderId::from("TRADER-001"),
        ClientId::from("BACKPACK"),
        *BACKPACK_VENUE,
        OmsType::Netting,
        AccountId::from("BACKPACK-001"),
        AccountType::Margin,
        None,
        cache,
    );

    let seed = STANDARD.encode([33_u8; 32]);
    let config = BackpackExecutionClientConfig::builder()
        .account_id(AccountId::from("BACKPACK-001"))
        .api_secret(SecretString::from(seed))
        .base_url_http(format!("http://{http_addr}"))
        .base_url_ws(format!("ws://{ws_addr}"))
        .transport_backend(TransportBackend::Tungstenite)
        .build();

    let mut client = BackpackExecutionClient::new(core, config).unwrap();
    assert!(client.requires_authoritative_fills());
    assert!(client.retain_unresolved_submissions());
    client.start().unwrap();
    client.connect().await.unwrap();

    // Expect AccountState with realized total = 510 - 10 = 500 USDC.
    let acct_ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    match acct_ev {
        ExecutionEvent::Account(state) => {
            assert_eq!(
                state.balances[0].total.as_decimal(),
                rust_decimal::Decimal::from(500)
            );
        }
        other => panic!("expected AccountState, got {other:?}"),
    }

    // Submit order -> expect Submitted then Accepted.
    let submit = SubmitOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("BACKPACK")),
        StrategyId::from("STRAT-001"),
        InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
        ClientOrderId::from("O-1"),
        order.init_event().clone(),
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(10),
        None,
    );
    client.submit_order(submit).unwrap();

    let ev1 = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ev1,
        ExecutionEvent::Order(OrderEventAny::Submitted(_))
    ));

    let ev2 = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let venue_id = match ev2 {
        ExecutionEvent::Order(OrderEventAny::Accepted(a)) => a.venue_order_id,
        other => panic!("expected OrderAccepted, got {other:?}"),
    };
    assert_eq!(venue_id.as_str(), "bp-ord-1");

    // Modify order -> expect OrderModifyDenied with matching causation_id.
    let mod_cmd_id = UUID4::new();
    let modify = ModifyOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("BACKPACK")),
        StrategyId::from("STRAT-001"),
        InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
        ClientOrderId::from("O-1"),
        Some(venue_id),
        Some(Quantity::from("0.20")),
        Some(Price::from("99.00")),
        None,
        mod_cmd_id,
        UnixNanos::from(20),
        None,
        None,
    );
    client.modify_order(modify).unwrap();
    let mod_ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    match mod_ev {
        ExecutionEvent::Order(OrderEventAny::ModifyDenied(d)) => {
            assert_eq!(d.causation_id, Some(mod_cmd_id));
        }
        other => panic!("expected OrderModifyDenied, got {other:?}"),
    }

    // Cancel order -> expect OrderCanceled.
    let cancel = CancelOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("BACKPACK")),
        StrategyId::from("STRAT-001"),
        InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
        ClientOrderId::from("O-1"),
        Some(venue_id),
        UUID4::new(),
        UnixNanos::from(30),
        None,
        None,
    );
    client.cancel_order(cancel).unwrap();
    let cancel_ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        cancel_ev,
        ExecutionEvent::Order(OrderEventAny::Canceled(_))
    ));

    // Verify bulk position coverage and order status query support reflect loaded instruments only.
    assert!(client.provides_bulk_position_coverage(InstrumentId::from("SOL_USDC_PERP.BACKPACK")));
    assert!(!client.provides_bulk_position_coverage(InstrumentId::from("BTC_USDC_PERP.BACKPACK")));
    assert!(client.supports_order_status_query(InstrumentId::from("SOL_USDC_PERP.BACKPACK")));
    assert!(!client.supports_order_status_query(InstrumentId::from("BTC_USDC_PERP.BACKPACK")));

    // Submitting an unloaded instrument must be denied locally before hitting the network.
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("BACKPACK")),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("BTC_USDC_PERP.BACKPACK"),
            ClientOrderId::from("O-UNLOADED"),
            unloaded_order.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(11),
            None,
        ))
        .unwrap();
    let denied_ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        denied_ev,
        ExecutionEvent::Order(OrderEventAny::Denied(_))
    ));

    // IOC partial fill + Expired must query fills by orderId and emit Filled BEFORE Expired.
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("BACKPACK")),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
            ClientOrderId::from("O-IOC"),
            ioc_order.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(12),
            None,
        ))
        .unwrap();
    let ioc_sub = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ioc_sub,
        ExecutionEvent::Order(OrderEventAny::Submitted(_))
    ));
    let ioc_acc = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ioc_acc,
        ExecutionEvent::Order(OrderEventAny::Accepted(_))
    ));
    let ioc_fill = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ioc_fill,
        ExecutionEvent::Order(OrderEventAny::Filled(_))
    ));
    let ioc_exp = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ioc_exp,
        ExecutionEvent::Order(OrderEventAny::Expired(_))
    ));
    assert!(
        seen_fill_queries
            .lock()
            .unwrap()
            .iter()
            .any(|q| q.get("orderId").map(String::as_str) == Some("bp-ioc-partial"))
    );

    // HTTP 429 rate-limit response must definitively reject the submission.
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("BACKPACK")),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
            ClientOrderId::from("O-429"),
            rate_limit_order.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(13),
            None,
        ))
        .unwrap();
    let rl_sub = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        rl_sub,
        ExecutionEvent::Order(OrderEventAny::Submitted(_))
    ));
    let rl_rej = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        rl_rej,
        ExecutionEvent::Order(OrderEventAny::Rejected(_))
    ));

    // Reconciled external order registered via register_external_order must receive cancel updates.
    client.register_external_order(
        ClientOrderId::from("O-EXT"),
        nautilus_model::identifiers::VenueOrderId::from("bp-ext-1"),
        InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
        StrategyId::from("STRAT-001"),
        UnixNanos::from(14),
    );
    client
        .cancel_order(CancelOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("BACKPACK")),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
            ClientOrderId::from("O-EXT"),
            Some(nautilus_model::identifiers::VenueOrderId::from("bp-ext-1")),
            UUID4::new(),
            UnixNanos::from(15),
            None,
            None,
        ))
        .unwrap();
    let ext_cancel = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ext_cancel,
        ExecutionEvent::Order(OrderEventAny::Canceled(_))
    ));

    // Verify mass status sets report window and netting position has venue_position_id = None.
    let mass = client
        .generate_mass_status(Some(60))
        .await
        .unwrap()
        .unwrap();
    let positions = mass.position_reports();
    let sol_positions = positions
        .get(&InstrumentId::from("SOL_USDC_PERP.BACKPACK"))
        .unwrap();
    assert_eq!(sol_positions.len(), 1);
    assert_eq!(sol_positions[0].venue_position_id, None);

    // After stop(), task admission must fail cleanly without emitting a ghost Submitted event.
    client.stop().unwrap();
    assert!(
        client
            .submit_order(SubmitOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from("BACKPACK")),
                StrategyId::from("STRAT-001"),
                InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
                ClientOrderId::from("O-AFTER-STOP"),
                after_stop_order.init_event().clone(),
                None,
                None,
                None,
                UUID4::new(),
                UnixNanos::from(40),
                None,
            ))
            .is_err()
    );
    assert!(rx.try_recv().is_err());

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn test_nonblocking_collateral_worker_ws_post_only_and_concurrent_side_cancel_all() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _guard = EXEC_SENDER_LOCK.lock().await;
    let collateral_calls = Arc::new(AtomicUsize::new(0));
    let collateral_calls_srv = Arc::clone(&collateral_calls);
    let cancel_in_flight = Arc::new(AtomicUsize::new(0));
    let max_cancel_concurrency = Arc::new(AtomicUsize::new(0));
    let cancel_in_flight_srv = Arc::clone(&cancel_in_flight);
    let max_cancel_concurrency_srv = Arc::clone(&max_cancel_concurrency);
    let cancelled_ids = Arc::new(Mutex::new(Vec::<String>::new()));
    let cancelled_ids_srv = Arc::clone(&cancelled_ids);

    let app = Router::new()
        .route(
            "/api/v1/markets",
            get(|| async {
                Json(json!([{
                    "baseSymbol": "SOL",
                    "quoteSymbol": "USDC",
                    "symbol": "SOL_USDC_PERP",
                    "marketType": "PERP",
                    "orderBookState": "Open",
                    "visible": true,
                    "fundingInterval": 3_600_000,
                    "filters": {
                        "price": {"minPrice": "0.01", "maxPrice": "10000", "tickSize": "0.01"},
                        "quantity": {"minQuantity": "0.01", "maxQuantity": null, "stepSize": "0.01"}
                    }
                }]))
            }),
        )
        .route(
            "/api/v1/orders",
            get(|| async {
                Json(json!([
                    {
                        "id": "bp-buy-1",
                        "clientId": 101,
                        "createdAt": 1_790_915_500_000_i64,
                        "executedQuantity": "0",
                        "executedQuoteQuantity": "0",
                        "orderType": "Limit",
                        "postOnly": true,
                        "price": "50.00",
                        "quantity": "0.10",
                        "reduceOnly": false,
                        "side": "Bid",
                        "status": "New",
                        "symbol": "SOL_USDC_PERP",
                        "timeInForce": "GTC"
                    },
                    {
                        "id": "bp-buy-2",
                        "clientId": 102,
                        "createdAt": 1_790_915_500_000_i64,
                        "executedQuantity": "0",
                        "executedQuoteQuantity": "0",
                        "orderType": "Limit",
                        "postOnly": true,
                        "price": "49.50",
                        "quantity": "0.10",
                        "reduceOnly": false,
                        "side": "Bid",
                        "status": "New",
                        "symbol": "SOL_USDC_PERP",
                        "timeInForce": "GTC"
                    },
                    {
                        "id": "bp-sell-keep",
                        "clientId": 103,
                        "createdAt": 1_790_915_500_000_i64,
                        "executedQuantity": "0",
                        "executedQuoteQuantity": "0",
                        "orderType": "Limit",
                        "postOnly": true,
                        "price": "70.00",
                        "quantity": "0.10",
                        "reduceOnly": false,
                        "side": "Ask",
                        "status": "New",
                        "symbol": "SOL_USDC_PERP",
                        "timeInForce": "GTC"
                    }
                ]))
            }),
        )
        .route("/wapi/v1/history/fills", get(|| async { Json(json!([])) }))
        .route(
            "/api/v1/capital/collateral",
            get(move || {
                let calls = Arc::clone(&collateral_calls_srv);
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    if n >= 1 {
                        // Delay post-connect collateral refresh to prove private WS orderUpdate is not blocked.
                        tokio::time::sleep(Duration::from_millis(120)).await;
                    }
                    let eq = format!("{}.00", 500 + n);
                    Json(json!({
                        "assetsValue": eq,
                        "borrowLiability": "0",
                        "collateral": [],
                        "imf": "0.05",
                        "unsettledEquity": "0",
                        "liabilitiesValue": "0",
                        "marginFraction": "0.50",
                        "mmf": "0.025",
                        "netEquity": eq,
                        "netEquityAvailable": eq,
                        "netEquityLocked": "0",
                        "netExposureFutures": "0",
                        "pnlUnrealized": "0"
                    }))
                }
            }),
        )
        .route(
            "/api/v1/order",
            axum::routing::delete(move |body: Bytes| {
                let in_flight = Arc::clone(&cancel_in_flight_srv);
                let max_conc = Arc::clone(&max_cancel_concurrency_srv);
                let ids = Arc::clone(&cancelled_ids_srv);
                async move {
                    let v: Value = serde_json::from_slice(&body).unwrap();
                    let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    max_conc.fetch_max(cur, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    let oid = v["orderId"].as_str().unwrap().to_string();
                    ids.lock().unwrap().push(oid.clone());
                    Json(json!({
                        "id": oid,
                        "clientId": 101,
                        "createdAt": 1_790_915_500_000_i64,
                        "executedQuantity": "0",
                        "executedQuoteQuantity": "0",
                        "orderType": "Limit",
                        "postOnly": true,
                        "price": "50.00",
                        "quantity": "0.10",
                        "reduceOnly": false,
                        "side": "Bid",
                        "status": "Cancelled",
                        "symbol": v["symbol"],
                        "timeInForce": "GTC"
                    }))
                }
            }),
        );

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(http_listener, app).await.unwrap();
    });

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_sub_count = Arc::new(AtomicUsize::new(0));
    let ws_sub_count_srv = Arc::clone(&ws_sub_count);
    let (drop_ws_tx, drop_ws_rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        // First connection: send burst of 3 balanceUpdates + external postOnly orderAccepted, then close on trigger.
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        if let Some(Ok(TgMessage::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            ws_sub_count_srv.fetch_add(1, Ordering::SeqCst);
            let ack = json!({"id": v["id"], "error": null});
            let _ = ws.send(TgMessage::Text(ack.to_string().into())).await;

            for idx in 0..3_u64 {
                let bal = json!({
                    "stream": "account.balanceUpdate",
                    "data": {
                        "e": "balanceUpdate",
                        "E": 1_797_158_483_000_000_u64 + idx,
                        "T": 1_797_158_483_000_000_u64 + idx,
                        "a": "USDC",
                        "A": "500.00",
                        "L": "0",
                        "S": "0"
                    }
                });
                let _ = ws.send(TgMessage::Text(bal.to_string().into())).await;
            }
            let ext_order = json!({
                "stream": "account.orderUpdate",
                "data": {
                    "e": "orderAccepted",
                    "E": 1_797_158_483_000_010_u64,
                    "T": 1_797_158_483_000_010_u64,
                    "s": "SOL_USDC_PERP",
                    "S": "Bid",
                    "o": "Limit",
                    "f": "GTC",
                    "q": "0.11",
                    "p": "46.00",
                    "r": false,
                    "X": "New",
                    "i": "87292372541",
                    "z": "0",
                    "Z": "0",
                    "y": true
                }
            });
            let _ = ws.send(TgMessage::Text(ext_order.to_string().into())).await;
        }
        let _ = drop_ws_rx.await;
        let _ = ws.close(None).await;
        drop(ws);

        // Subsequent connections after reconnect or reset(): ACK fresh re-subscribe and push a
        // fresh balanceUpdate on post-reset connections (>= 3) so the test proves the new WS
        // session and collateral worker are live.
        while let Ok((next_stream, _)) = ws_listener.accept().await {
            let sub_counter = Arc::clone(&ws_sub_count_srv);
            tokio::spawn(async move {
                if let Ok(mut next_ws) = accept_async(next_stream).await {
                    while let Some(Ok(TgMessage::Text(txt))) = next_ws.next().await {
                        let v: Value = serde_json::from_str(&txt).unwrap();
                        let sub_num = sub_counter.fetch_add(1, Ordering::SeqCst) + 1;
                        let ack = json!({"id": v["id"], "error": null});
                        let _ = next_ws.send(TgMessage::Text(ack.to_string().into())).await;
                        if sub_num >= 3 {
                            let bal = json!({
                                "stream": "account.balanceUpdate",
                                "data": {
                                    "e": "balanceUpdate",
                                    "E": 1_797_158_484_000_000_u64 + sub_num as u64,
                                    "T": 1_797_158_484_000_000_u64 + sub_num as u64,
                                    "a": "USDC",
                                    "A": "500.00",
                                    "L": "0",
                                    "S": "0"
                                }
                            });
                            let _ = next_ws.send(TgMessage::Text(bal.to_string().into())).await;
                        }
                    }
                }
            });
        }
    });

    let (tx, mut rx) = mpsc::unbounded_channel();
    replace_exec_event_sender(tx);

    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = ExecutionClientCore::new(
        TraderId::from("TRADER-001"),
        ClientId::from("BACKPACK"),
        *BACKPACK_VENUE,
        OmsType::Netting,
        AccountId::from("BACKPACK-001"),
        AccountType::Margin,
        None,
        cache,
    );

    let seed = STANDARD.encode([44_u8; 32]);
    let api_key = BackpackCredential::new(None, &seed)
        .unwrap()
        .verifying_key()
        .to_string();
    let config = BackpackExecutionClientConfig::builder()
        .account_id(AccountId::from("BACKPACK-001"))
        .api_key(SecretString::from(api_key))
        .api_secret(SecretString::from(seed))
        .base_url_http(format!("http://{http_addr}"))
        .base_url_ws(format!("ws://{ws_addr}"))
        .transport_backend(TransportBackend::Tungstenite)
        .build();

    let mut client = BackpackExecutionClient::new(core, config).unwrap();
    client.start().unwrap();
    client.connect().await.unwrap();

    // 1. Initial AccountState from connect().
    let initial_acct = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(initial_acct, ExecutionEvent::Account(_)));

    // 2. External WS orderAccepted MUST arrive BEFORE the 120ms-delayed collateral refresh (no HOL blocking)
    // and MUST preserve `post_only = true`.
    let next_ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    match next_ev {
        ExecutionEvent::Report(report) => {
            let nautilus_common::messages::ExecutionReport::Order(ord_rep) = report else {
                panic!("expected OrderStatusReport, got {report:?}");
            };
            assert_eq!(ord_rep.venue_order_id.as_str(), "87292372541");
            assert!(ord_rep.post_only);
        }
        other => panic!(
            "expected non-blocked WS OrderStatusReport before delayed AccountState, got {other:?}"
        ),
    }

    // 3. Delayed coalesced AccountState arrives afterwards (3 balanceUpdates coalesce to <= 2 refreshes).
    let refreshed_acct = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(refreshed_acct, ExecutionEvent::Account(_)));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        collateral_calls.load(Ordering::SeqCst) <= 3,
        "burst of 3 balanceUpdates must coalesce instead of spawning 3 concurrent fetches"
    );

    // 4. Side-filtered cancel_all_orders(Buy) cancels both BUY orders concurrently and skips SELL.
    client
        .cancel_all_orders(CancelAllOrders::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("BACKPACK")),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("SOL_USDC_PERP.BACKPACK"),
            Some(OrderSide::Buy),
            UUID4::new(),
            UnixNanos::from(50),
            None,
            None,
        ))
        .unwrap();

    let mut canceled_reports = 0_usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while canceled_reports < 2 && tokio::time::Instant::now() < deadline {
        if let Ok(Some(ExecutionEvent::Report(_))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
        {
            canceled_reports += 1;
        }
    }
    assert_eq!(canceled_reports, 2);
    assert!(
        max_cancel_concurrency.load(Ordering::SeqCst) >= 2,
        "expected side-filtered cancel_all_orders to execute matching cancels concurrently"
    );
    let mut ids = cancelled_ids.lock().unwrap().clone();
    ids.sort();
    assert_eq!(ids, vec!["bp-buy-1".to_string(), "bp-buy-2".to_string()]);

    // 5. Private WS reconnect must trigger a fresh collateral refresh through the worker.
    while rx.try_recv().is_ok() {}
    let calls_before_reconnect = collateral_calls.load(Ordering::SeqCst);
    let _ = drop_ws_tx.send(());
    let mut saw_reconnect_acct = false;
    let rc_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < rc_deadline {
        if let Ok(Some(ExecutionEvent::Account(_))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
        {
            saw_reconnect_acct = true;
            break;
        }
    }
    assert!(
        saw_reconnect_acct && collateral_calls.load(Ordering::SeqCst) > calls_before_reconnect,
        "expected private WS reconnect to trigger a fresh collateral AccountState refresh"
    );

    // 6. reset() must initiate task + WS shutdown cleanly so a subsequent connect() opens a fresh
    // WebSocket subscription and spawns a live collateral worker that processes balanceUpdate.
    while rx.try_recv().is_ok() {}
    let subs_before_reset = ws_sub_count.load(Ordering::SeqCst);
    let calls_before_reset = collateral_calls.load(Ordering::SeqCst);
    client.reset().unwrap();
    client.connect().await.unwrap();
    assert!(
        ws_sub_count.load(Ordering::SeqCst) > subs_before_reset,
        "expected fresh WS subscription after reset() + connect()"
    );
    let mut post_reset_accts = 0_usize;
    let post_reset_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while post_reset_accts < 2 && tokio::time::Instant::now() < post_reset_deadline {
        if let Ok(Some(ExecutionEvent::Account(_))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
        {
            post_reset_accts += 1;
        }
    }
    assert!(
        post_reset_accts >= 2 && collateral_calls.load(Ordering::SeqCst) >= calls_before_reset + 2,
        "expected initial AccountState plus fresh collateral worker AccountState after reset()"
    );

    client.disconnect().await.unwrap();
}
