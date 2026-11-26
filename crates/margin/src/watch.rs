use std::collections::BTreeSet;
use std::time::Duration;

use cross_venue_margin::engine::AccountId;
use cross_venue_margin::risk::{CASH_ASSET, MarketId, Side, Venue};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::External;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Wallet {
    pub address: String,
    pub account: AccountId,
}

pub fn parse_wallets(spec: &str) -> Result<Vec<Wallet>, String> {
    spec.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            let (address, account) = entry
                .split_once('=')
                .ok_or_else(|| format!("{entry} is not address=account"))?;
            let account = account
                .parse()
                .map_err(|_| format!("{account} is not an account number"))?;
            Ok(Wallet {
                address: address.to_lowercase(),
                account: AccountId(account),
            })
        })
        .collect()
}

fn positive(value: &Value) -> Option<Decimal> {
    let number: Decimal = value.as_str()?.parse().ok()?;
    (number > Decimal::ZERO).then(|| number.normalize())
}

pub fn fills(account: AccountId, coins: &BTreeSet<String>, body: &Value) -> Vec<(u64, External)> {
    let Some(entries) = body.as_array() else {
        return Vec::new();
    };
    entries
        .iter()
        .filter_map(|fill| {
            let coin = fill["coin"].as_str()?;
            if !coins.contains(coin) {
                return None;
            }
            let side = match fill["side"].as_str()? {
                "B" => Side::Long,
                "A" => Side::Short,
                _ => return None,
            };
            let event = External::Filled {
                reference: format!("hyperliquid:fill:{}", fill["tid"].as_u64()?),
                account,
                market: MarketId::new(Venue::Hyperliquid, coin),
                side,
                size: positive(&fill["sz"])?,
                px: positive(&fill["px"])?,
            };
            Some((fill["time"].as_u64()?, event))
        })
        .collect()
}

pub fn deposits(account: AccountId, body: &Value) -> Vec<(u64, External)> {
    let Some(entries) = body.as_array() else {
        return Vec::new();
    };
    entries
        .iter()
        .filter_map(|entry| {
            if entry["delta"]["type"].as_str()? != "deposit" {
                return None;
            }
            let event = External::Deposited {
                reference: format!("hyperliquid:deposit:{}", entry["hash"].as_str()?),
                account,
                asset: CASH_ASSET.to_string(),
                amount: positive(&entry["delta"]["usdc"])?,
            };
            Some((entry["time"].as_u64()?, event))
        })
        .collect()
}

struct Cursor {
    wallet: Wallet,
    fills: u64,
    ledger: u64,
}

async fn fetch(
    client: &reqwest::Client,
    base: &str,
    kind: &str,
    user: &str,
    since: u64,
) -> Option<Value> {
    let body = json!({ "type": kind, "user": user, "startTime": since });
    let reply = client
        .post(format!("{base}/info"))
        .json(&body)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status);
    match reply {
        Ok(reply) => reply.json().await.ok(),
        Err(error) => {
            warn!(kind, %error, "venue request failed");
            None
        }
    }
}

pub async fn run(
    base: String,
    wallets: Vec<Wallet>,
    coins: BTreeSet<String>,
    since: u64,
    every: Duration,
    sink: mpsc::Sender<External>,
    shutdown: CancellationToken,
) {
    let Ok(client) = reqwest::Client::builder().timeout(REQUEST_TIMEOUT).build() else {
        return;
    };
    let mut cursors: Vec<Cursor> = wallets
        .into_iter()
        .map(|wallet| Cursor {
            wallet,
            fills: since,
            ledger: since,
        })
        .collect();
    loop {
        for cursor in &mut cursors {
            let user = cursor.wallet.address.as_str();
            let mut seen = Vec::new();
            if let Some(body) = fetch(&client, &base, "userFillsByTime", user, cursor.fills).await {
                let found = fills(cursor.wallet.account, &coins, &body);
                cursor.fills = found
                    .iter()
                    .map(|(time, _)| *time)
                    .fold(cursor.fills, u64::max);
                seen.extend(found);
            }
            if let Some(body) = fetch(
                &client,
                &base,
                "userNonFundingLedgerUpdates",
                user,
                cursor.ledger,
            )
            .await
            {
                let found = deposits(cursor.wallet.account, &body);
                cursor.ledger = found
                    .iter()
                    .map(|(time, _)| *time)
                    .fold(cursor.ledger, u64::max);
                seen.extend(found);
            }
            seen.sort_by_key(|(time, _)| *time);
            for (_, event) in seen {
                if sink.send(event).await.is_err() {
                    return;
                }
            }
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(every) => {}
        }
    }
}
