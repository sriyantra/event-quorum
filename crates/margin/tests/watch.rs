use std::collections::BTreeSet;
use std::time::Duration;

use axum::routing::post;
use axum::{Json, Router};
use cross_venue_margin::engine::AccountId;
use cross_venue_margin::risk::{MarketId, Side, Venue};
use margin_quorum::External;
use margin_quorum::watch::{self, Wallet};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

fn coins() -> BTreeSet<String> {
    BTreeSet::from(["BTC".to_string()])
}

fn fill_body() -> Value {
    json!([
        {"coin": "AAVE", "px": "94.036", "sz": "4.25", "side": "B", "time": 1000, "tid": 1},
        {"coin": "BTC", "px": "60443.0", "sz": "0.13400", "side": "B", "time": 2000, "tid": 2,
         "dir": "Open Long", "fee": "0.1", "crossed": true},
        {"coin": "BTC", "px": "60500", "sz": "0.05", "side": "A", "time": 4000, "tid": 3},
        {"coin": "BTC", "px": "60500", "sz": "0", "side": "A", "time": 5000, "tid": 4},
        {"coin": "BTC", "px": "60500", "sz": "0.05", "side": "X", "time": 5000, "tid": 5}
    ])
}

fn ledger_body() -> Value {
    json!([
        {"time": 3000, "hash": "0xaa", "delta": {"type": "deposit", "usdc": "1500.0"}},
        {"time": 3500, "hash": "0xbb", "delta": {"type": "withdraw", "usdc": "10.0", "fee": "1.0"}}
    ])
}

#[test]
fn fills_keep_tracked_coins_and_normalize_numbers() {
    let found = watch::fills(AccountId(7), &coins(), &fill_body());
    assert_eq!(found.len(), 2);
    assert_eq!(
        found[0],
        (
            2000,
            External::Filled {
                reference: "hyperliquid:fill:2".into(),
                account: AccountId(7),
                market: MarketId::new(Venue::Hyperliquid, "BTC"),
                side: Side::Long,
                size: "0.134".parse().unwrap(),
                px: Decimal::from(60443),
            }
        )
    );
    assert!(matches!(
        &found[1].1,
        External::Filled {
            side: Side::Short,
            ..
        }
    ));
    assert!(watch::fills(AccountId(7), &coins(), &json!({"error": "x"})).is_empty());
}

#[test]
fn only_deposits_are_read_from_the_ledger() {
    let found = watch::deposits(AccountId(7), &ledger_body());
    assert_eq!(
        found,
        vec![(
            3000,
            External::Deposited {
                reference: "hyperliquid:deposit:0xaa".into(),
                account: AccountId(7),
                asset: "USDC".into(),
                amount: Decimal::from(1500),
            }
        )]
    );
}

#[test]
fn wallets_parse_from_the_environment_format() {
    assert_eq!(
        watch::parse_wallets("0xAB=1, 0xcd=2").unwrap(),
        vec![
            Wallet {
                address: "0xab".into(),
                account: AccountId(1)
            },
            Wallet {
                address: "0xcd".into(),
                account: AccountId(2)
            },
        ]
    );
    assert!(watch::parse_wallets("0xab").is_err());
    assert!(watch::parse_wallets("").unwrap().is_empty());
}

#[tokio::test]
async fn the_watcher_reports_venue_events_in_time_order() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let venue = Router::new().route(
        "/info",
        post(|Json(request): Json<Value>| async move {
            assert_eq!(request["user"], "0xab");
            let since = request["startTime"].as_u64().unwrap();
            let body = match request["type"].as_str().unwrap() {
                "userFillsByTime" => fill_body(),
                _ => ledger_body(),
            };
            let recent: Vec<Value> = body
                .as_array()
                .unwrap()
                .iter()
                .filter(|entry| entry["time"].as_u64().unwrap() >= since)
                .cloned()
                .collect();
            Json(Value::Array(recent))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, venue).await });

    let (sink, mut events) = mpsc::channel(16);
    let shutdown = CancellationToken::new();
    tokio::spawn(watch::run(
        base,
        vec![Wallet {
            address: "0xab".into(),
            account: AccountId(1),
        }],
        coins(),
        1500,
        Duration::from_millis(20),
        sink,
        shutdown.clone(),
    ));

    let mut references = Vec::new();
    while references.len() < 5 {
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap();
        references.push(match event {
            External::Filled { reference, .. } | External::Deposited { reference, .. } => reference,
            External::AccountOpened { reference, .. } => reference,
        });
    }
    shutdown.cancel();
    assert_eq!(
        references[..3],
        [
            "hyperliquid:fill:2",
            "hyperliquid:deposit:0xaa",
            "hyperliquid:fill:3"
        ]
    );
    assert_eq!(
        references[3..],
        ["hyperliquid:deposit:0xaa", "hyperliquid:fill:3"]
    );
}
