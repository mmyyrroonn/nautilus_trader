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
    str::FromStr,
    sync::{Arc, Mutex},
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{delete, get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use nautilus_backpack::{
    common::{
        credential::BackpackCredential,
        enums::{BackpackEnvironment, BackpackOrderType, BackpackSide, BackpackTimeInForce},
    },
    http::{
        client::{BackpackHttpClient, BackpackRawHttpClient},
        models::{BackpackCancelAllOutcome, BackpackCancelOutcome},
        query::{BackpackDepthQuery, BackpackExecuteOrderParams, BackpackOrderTargetParams},
    },
    signing::BackpackReceiveWindow,
};
use nautilus_live::node::config::InstrumentProviderConfig;
use nautilus_model::instruments::Instrument;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::net::TcpListener;

#[derive(Default)]
struct MockState {
    recorded_headers: Mutex<Vec<(String, String, String, String)>>,
    recorded_delete_bodies: Mutex<Vec<Value>>,
    return_202_on_cancel: Mutex<bool>,
}

fn verify_ed25519(headers: &HeaderMap, canonical: &str) {
    let key_b64 = headers.get("x-api-key").unwrap().to_str().unwrap();
    let sig_b64 = headers.get("x-signature").unwrap().to_str().unwrap();
    let key_bytes: [u8; 32] = STANDARD.decode(key_b64).unwrap().try_into().unwrap();
    let sig_bytes: [u8; 64] = STANDARD.decode(sig_b64).unwrap().try_into().unwrap();
    let vk = VerifyingKey::from_bytes(&key_bytes).unwrap();
    let sig = Signature::from_bytes(&sig_bytes);
    vk.verify(canonical.as_bytes(), &sig)
        .expect("Ed25519 signature verification failed");
}

async fn start_mock_server() -> (String, Arc<MockState>) {
    let state = Arc::new(MockState::default());

    let app = Router::new()
        .route(
            "/api/v1/markets",
            get(|| async {
                Json(json!([
                    {
                        "baseSymbol": "SOL",
                        "quoteSymbol": "USDC",
                        "symbol": "SOL_USDC_PERP",
                        "marketType": "PERP",
                        "orderBookState": "Open",
                        "visible": true,
                        "fundingInterval": 3_600_000,
                        "imfFunction": {"base": "0.02", "factor": "0.0001"},
                        "mmfFunction": {"base": "0.01", "factor": "0.00005"},
                        "filters": {
                            "price": {"minPrice": "0.01", "maxPrice": "10000", "tickSize": "0.01"},
                            "quantity": {"minQuantity": "0.01", "maxQuantity": null, "stepSize": "0.01"}
                        }
                    },
                    {
                        "baseSymbol": "NVDA.US",
                        "quoteSymbol": "USDC",
                        "symbol": "NVDA.US_USDC_PERP",
                        "marketType": "PERP",
                        "orderBookState": "Open",
                        "visible": true,
                        "fundingInterval": 3_600_000,
                        "imfFunction": {"base": "0.10", "factor": "0.0001"},
                        "mmfFunction": {"base": "0.05", "factor": "0.00005"},
                        "filters": {
                            "price": {"minPrice": "0.01", "maxPrice": "5000", "tickSize": "0.01"},
                            "quantity": {"minQuantity": "0.01", "maxQuantity": null, "stepSize": "0.01"}
                        }
                    },
                    {
                        "baseSymbol": "SOL",
                        "quoteSymbol": "USDC",
                        "symbol": "SOL_USDC",
                        "marketType": "SPOT",
                        "orderBookState": "Open",
                        "visible": true,
                        "filters": {
                            "price": {"minPrice": "0.01", "maxPrice": "10000", "tickSize": "0.01"},
                            "quantity": {"minQuantity": "0.01", "maxQuantity": null, "stepSize": "0.01"}
                        }
                    }
                ]))
            }),
        )
        .route(
            "/api/v1/depth",
            get(|| async {
                Json(json!({
                    "asks": [["150.10", "12.50"]],
                    "bids": [["150.00", "8.25"]],
                    "lastUpdateId": "5001",
                    "timestamp": 1_790_915_412_979_224_u64
                }))
            }),
        )
        .route(
            "/api/v1/order",
            post(|State(st): State<Arc<MockState>>, headers: HeaderMap, body: Bytes| async move {
                let ts = headers.get("x-timestamp").unwrap().to_str().unwrap();
                let win = headers.get("x-window").unwrap().to_str().unwrap();
                let v: Value = serde_json::from_slice(&body).unwrap();
                let canonical = format!(
                    "instruction=orderExecute&clientId={}&orderType={}&postOnly={}&price={}&quantity={}&reduceOnly={}&side={}&symbol={}&timeInForce={}&timestamp={ts}&window={win}",
                    v["clientId"].as_u64().unwrap(),
                    v["orderType"].as_str().unwrap(),
                    v["postOnly"].as_bool().unwrap(),
                    v["price"].as_str().unwrap(),
                    v["quantity"].as_str().unwrap(),
                    v["reduceOnly"].as_bool().unwrap(),
                    v["side"].as_str().unwrap(),
                    v["symbol"].as_str().unwrap(),
                    v["timeInForce"].as_str().unwrap(),
                );
                verify_ed25519(&headers, &canonical);
                st.recorded_headers.lock().unwrap().push((
                    "POST".to_string(),
                    headers.get("x-api-key").unwrap().to_str().unwrap().to_string(),
                    ts.to_string(),
                    win.to_string(),
                ));
                (
                    StatusCode::OK,
                    Json(json!({
                        "id": "ord-100",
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
            .delete(
                |State(st): State<Arc<MockState>>, headers: HeaderMap, body: Bytes| async move {
                    let ts = headers.get("x-timestamp").unwrap().to_str().unwrap();
                    let win = headers.get("x-window").unwrap().to_str().unwrap();
                    let v: Value = serde_json::from_slice(&body).unwrap();
                    let canonical = format!(
                        "instruction=orderCancel&orderId={}&symbol={}&timestamp={ts}&window={win}",
                        v["orderId"].as_str().unwrap(),
                        v["symbol"].as_str().unwrap(),
                    );
                    verify_ed25519(&headers, &canonical);
                    st.recorded_delete_bodies.lock().unwrap().push(v.clone());

                    if *st.return_202_on_cancel.lock().unwrap() {
                        return (StatusCode::ACCEPTED, Json(json!({})));
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "id": v["orderId"],
                            "clientId": 7,
                            "createdAt": 1_790_915_500_000_i64,
                            "executedQuantity": "0",
                            "executedQuoteQuantity": "0",
                            "orderType": "Limit",
                            "postOnly": true,
                            "price": "120.00",
                            "quantity": "0.10",
                            "reduceOnly": false,
                            "side": "Bid",
                            "status": "Cancelled",
                            "symbol": v["symbol"],
                            "timeInForce": "GTC"
                        })),
                    )
                },
            ),
        )
        .route(
            "/api/v1/orders",
            delete(|headers: HeaderMap, body: Bytes| async move {
                let ts = headers.get("x-timestamp").unwrap().to_str().unwrap();
                let win = headers.get("x-window").unwrap().to_str().unwrap();
                let v: Value = serde_json::from_slice(&body).unwrap();
                let canonical = format!(
                    "instruction=orderCancelAll&symbol={}&timestamp={ts}&window={win}",
                    v["symbol"].as_str().unwrap(),
                );
                verify_ed25519(&headers, &canonical);
                (StatusCode::ACCEPTED, Json(json!([])))
            }),
        )
        .with_state(Arc::clone(&state));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), state)
}

#[tokio::test]
async fn test_http_markets_rwa_discovery_and_signed_order_lifecycle() {
    let (base_url, state) = start_mock_server().await;
    let seed = STANDARD.encode([11_u8; 32]);
    let cred = BackpackCredential::new(None, &seed).unwrap();

    let raw = BackpackRawHttpClient::new(
        BackpackEnvironment::Mainnet,
        Some(base_url),
        10,
        None,
        Some(cred),
        BackpackReceiveWindow::default(),
    )
    .unwrap();
    let client = BackpackHttpClient::from_raw(raw);

    // 1. Load all eligible USDC perps (SOL + RWA NVDA.US; SPOT SOL_USDC excluded).
    let instruments = client
        .request_instruments(&InstrumentProviderConfig::default())
        .await
        .unwrap();
    let ids: Vec<String> = instruments.iter().map(|i| i.id().to_string()).collect();
    assert!(ids.contains(&"SOL_USDC_PERP.BACKPACK".to_string()));
    assert!(ids.contains(&"NVDA.US_USDC_PERP.BACKPACK".to_string()));
    assert_eq!(ids.len(), 2);

    // 2. Filter via load_ids for single-dot RWA symbol.
    let filtered = client
        .request_instruments(&InstrumentProviderConfig {
            load_all: false,
            load_ids: Some(vec!["NVDA.US_USDC_PERP.BACKPACK".to_string()]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id().to_string(), "NVDA.US_USDC_PERP.BACKPACK");

    // 3. Depth snapshot.
    let depth = client
        .raw()
        .get_depth(&BackpackDepthQuery {
            symbol: "SOL_USDC_PERP".to_string(),
            limit: Some(5),
        })
        .await
        .unwrap();
    assert_eq!(depth.last_update_id, 5001);

    // 4. Signed order execute (verified by Ed25519 inside mock server).
    let order = client
        .raw()
        .execute_order(&BackpackExecuteOrderParams {
            symbol: "NVDA.US_USDC_PERP".to_string(),
            side: BackpackSide::Bid,
            order_type: BackpackOrderType::Limit,
            time_in_force: Some(BackpackTimeInForce::Gtc),
            quantity: Decimal::from_str("0.10").unwrap(),
            price: Decimal::from_str("120.00").ok(),
            client_id: Some(7),
            post_only: Some(true),
            reduce_only: false,
        })
        .await
        .unwrap();
    assert_eq!(order.id, "ord-100");
    assert_eq!(order.client_id, Some(7));

    // 5. Signed DELETE /api/v1/order with JSON body (200 OK).
    let outcome = client
        .raw()
        .cancel_order(&BackpackOrderTargetParams::by_order_id(
            "NVDA.US_USDC_PERP",
            "ord-100",
        ))
        .await
        .unwrap();
    assert!(matches!(outcome, BackpackCancelOutcome::Cancelled(_)));

    // 6. Signed DELETE /api/v1/order returning 202 Accepted -> Pending.
    *state.return_202_on_cancel.lock().unwrap() = true;
    let pending = client
        .raw()
        .cancel_order(&BackpackOrderTargetParams::by_order_id(
            "NVDA.US_USDC_PERP",
            "ord-100",
        ))
        .await
        .unwrap();
    assert!(matches!(pending, BackpackCancelOutcome::Pending));
    assert_eq!(state.recorded_delete_bodies.lock().unwrap().len(), 2);

    // 7. Signed DELETE /api/v1/orders with JSON body returning 202 Accepted -> Pending.
    let cancel_all = client
        .raw()
        .cancel_all_orders("NVDA.US_USDC_PERP")
        .await
        .unwrap();
    assert!(matches!(cancel_all, BackpackCancelAllOutcome::Pending));
}
