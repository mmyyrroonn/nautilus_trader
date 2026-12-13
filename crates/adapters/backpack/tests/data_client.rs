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
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{Json, Router, http::StatusCode, routing::get};
use futures_util::{SinkExt, StreamExt};
use nautilus_backpack::{config::BackpackDataClientConfig, data::BackpackDataClient};
use nautilus_common::{
    clients::DataClient,
    live::runner::replace_data_event_sender,
    messages::{
        DataEvent,
        data::{SubscribeBookDeltas, SubscribeQuotes, SubscribeTrades},
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::Data,
    enums::BookType,
    identifiers::{ClientId, InstrumentId},
    orderbook::OrderBook,
    types::Price,
};
use nautilus_network::websocket::TransportBackend;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};
use tokio_tungstenite::{accept_async, tungstenite::Message as TgMessage};

#[tokio::test]
async fn test_data_client_streams_instruments_quotes_depth_burst_and_trades() {
    // 1. Start mock REST server (fail first depth snapshot once to verify recovery retry loop).
    let depth_attempts = Arc::new(AtomicUsize::new(0));
    let depth_attempts_srv = Arc::clone(&depth_attempts);
    let app = Router::new()
        .route(
            "/api/v1/markets",
            get(|| async {
                Json(json!([{
                    "baseSymbol": "BTC",
                    "quoteSymbol": "USDC",
                    "symbol": "BTC_USDC_PERP",
                    "marketType": "PERP",
                    "orderBookState": "Open",
                    "visible": true,
                    "fundingInterval": 3_600_000,
                    "filters": {
                        "price": {"minPrice": "0.1", "maxPrice": "1000000", "tickSize": "0.1"},
                        "quantity": {"minQuantity": "0.00001", "maxQuantity": null, "stepSize": "0.00001"}
                    }
                }]))
            }),
        )
        .route(
            "/api/v1/depth",
            get(move || {
                let attempts = Arc::clone(&depth_attempts_srv);
                async move {
                    if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        return (
                            StatusCode::BAD_GATEWAY,
                            Json(json!({"code": "SERVER_ERROR", "message": "transient"})),
                        );
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "asks": [["86646.0", "2.00000"]],
                            "bids": [["86645.0", "1.50000"]],
                            "lastUpdateId": "100",
                            "timestamp": 1_790_915_412_979_224_u64
                        })),
                    )
                }
            }),
        );
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(http_listener, app).await.unwrap();
    });

    // 2. Start mock WS server that emits bookTicker, trade, and a 200-frame contiguous depth burst.
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        while let Some(Ok(TgMessage::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            assert!(v["id"].is_string());
            let ack = json!({"id": v["id"], "error": null});
            ws.send(TgMessage::Text(ack.to_string().into()))
                .await
                .unwrap();
            let params = v["params"].as_array().cloned().unwrap_or_default();
            for topic in params {
                let t = topic.as_str().unwrap_or_default();
                if t == "bookTicker.BTC_USDC_PERP" {
                    let frame = json!({
                        "stream": "bookTicker.BTC_USDC_PERP",
                        "data": {
                            "e": "bookTicker", "E": 1_790_915_525_118_154_u64, "T": 1_790_915_525_118_046_u64,
                            "s": "BTC_USDC_PERP", "b": "86645.2", "B": "1.60813", "a": "86645.3", "A": "7.76096",
                            "u": 6_904_947_654_u64
                        }
                    });
                    ws.send(TgMessage::Text(frame.to_string().into()))
                        .await
                        .unwrap();
                } else if t == "trade.BTC_USDC_PERP" {
                    let frame = json!({
                        "stream": "trade.BTC_USDC_PERP",
                        "data": {
                            "e": "trade", "E": 1_790_915_531_026_313_u64, "T": 1_790_915_531_025_000_u64,
                            "s": "BTC_USDC_PERP", "p": "86642.9", "q": "0.07206", "m": false, "t": 99_419_870_u64
                        }
                    });
                    ws.send(TgMessage::Text(frame.to_string().into()))
                        .await
                        .unwrap();
                } else if t == "depth.BTC_USDC_PERP" {
                    for seq in 101_u64..=300 {
                        let bid_px = if seq == 300 { "86645.5" } else { "86645.1" };
                        let frame = json!({
                            "stream": "depth.BTC_USDC_PERP",
                            "data": {
                                "e": "depth", "E": 1_790_915_525_103_070_u64 + seq, "T": 1_790_915_525_102_951_u64 + seq,
                                "s": "BTC_USDC_PERP",
                                "b": [[bid_px, "3.00000"]],
                                "a": [],
                                "U": seq, "u": seq
                            }
                        });
                        ws.send(TgMessage::Text(frame.to_string().into()))
                            .await
                            .unwrap();
                    }
                }
            }
        }
    });

    let (tx, mut rx) = mpsc::unbounded_channel();
    replace_data_event_sender(tx);

    let config = BackpackDataClientConfig::builder()
        .base_url_http(format!("http://{http_addr}"))
        .base_url_ws(format!("ws://{ws_addr}"))
        .update_instruments_interval_mins(0)
        .transport_backend(TransportBackend::Tungstenite)
        .build();

    let mut client = BackpackDataClient::new(ClientId::from("BACKPACK"), config).unwrap();
    client.connect().await.unwrap();

    let inst_id = InstrumentId::from("BTC_USDC_PERP.BACKPACK");
    client
        .subscribe_quotes(SubscribeQuotes::new(
            inst_id,
            Some(ClientId::from("BACKPACK")),
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
            None,
        ))
        .unwrap();
    client
        .subscribe_trades(SubscribeTrades::new(
            inst_id,
            Some(ClientId::from("BACKPACK")),
            None,
            UUID4::new(),
            UnixNanos::from(2),
            None,
            None,
        ))
        .unwrap();
    client
        .subscribe_book_deltas(SubscribeBookDeltas::new(
            inst_id,
            BookType::L2_MBP,
            Some(ClientId::from("BACKPACK")),
            None,
            UUID4::new(),
            UnixNanos::from(3),
            None,
            true,
            None,
            None,
        ))
        .unwrap();

    let mut saw_instrument = false;
    let mut saw_quote = false;
    let mut saw_trade = false;
    let mut latest_seq = 0_u64;
    let mut book = OrderBook::new(inst_id, BookType::L2_MBP);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline
        && !(saw_instrument && saw_quote && saw_trade && latest_seq == 300)
    {
        if let Ok(Some(event)) = tokio::time::timeout(Duration::from_millis(250), rx.recv()).await {
            match event {
                DataEvent::Data(Data::Instrument(_)) => saw_instrument = true,
                DataEvent::Data(Data::Quote(q)) => {
                    assert_eq!(q.bid_price, Price::from("86645.2"));
                    saw_quote = true;
                }
                DataEvent::Data(Data::Trade(t)) => {
                    assert_eq!(t.price, Price::from("86642.9"));
                    saw_trade = true;
                }
                DataEvent::Data(Data::BookDeltas(deltas)) => {
                    latest_seq = deltas.sequence;
                    book.apply_deltas(&deltas).unwrap();
                }
                _ => {}
            }
        }
    }

    assert!(saw_instrument);
    assert!(saw_quote);
    assert!(saw_trade);
    assert_eq!(latest_seq, 300);
    assert!(depth_attempts.load(Ordering::SeqCst) >= 2);
    assert_eq!(book.best_bid_price().unwrap(), Price::from("86645.5"));
    assert_eq!(book.best_ask_price().unwrap(), Price::from("86646.0"));

    client.disconnect().await.unwrap();
}
