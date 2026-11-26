use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use axum::extract::{Path as UrlPath, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use consensus::{PublicKey, SecretKey, Signature, ValidatorId, ValidatorSet};
use cross_venue_margin::engine::AccountId;
use cross_venue_margin::feed::{Feeds, MarkRx};
use cross_venue_margin::metrics::Metrics;
use cross_venue_margin::risk::{MarketId, Venue};
use cross_venue_margin::venue;
use margin_quorum::watch;
use margin_quorum::{External, MarginApp, Payload};
use node::runtime::{self, Handle, Peer, now_ms};
use node::{Config, Core, FileStorage};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::info;

type Node = Handle<MarginApp, FileStorage<Payload>>;

#[derive(Serialize, Deserialize)]
struct Validator {
    public: String,
    proof: String,
}

fn keygen(count: usize, dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let file = dir.join("validators.json");
    if file.exists() {
        println!("{} exists, keeping the keys", file.display());
        return Ok(());
    }
    let mut validators = Vec::new();
    for node in 0..count {
        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).map_err(|error| anyhow!("no randomness: {error}"))?;
        let key = SecretKey::from_seed(&seed);
        let path = dir.join(format!("node-{node}.key"));
        std::fs::write(&path, hex::encode(seed))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        }
        validators.push(Validator {
            public: hex::encode(key.public().to_bytes()),
            proof: hex::encode(key.prove_possession().as_bytes()),
        });
    }
    std::fs::write(&file, serde_json::to_vec_pretty(&validators)?)?;
    println!("wrote {count} keys and {}", file.display());
    Ok(())
}

fn validator_set(path: &str) -> Result<ValidatorSet> {
    let bytes = std::fs::read(path).with_context(|| format!("reading {path}"))?;
    let validators: Vec<Validator> = serde_json::from_slice(&bytes)?;
    let mut keys = Vec::new();
    for validator in &validators {
        let public = PublicKey::from_bytes(&hex::decode(&validator.public)?)
            .context("a validator key is not a valid public key")?;
        keys.push((
            public,
            Signature::from_bytes(hex::decode(&validator.proof)?),
        ));
    }
    ValidatorSet::new(&keys).context("a validator's proof of possession does not verify")
}

fn var(name: &str) -> Result<String> {
    std::env::var(name).with_context(|| format!("{name} is not set"))
}

fn var_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

async fn watch_mark(node: Node, market: MarketId, mut marks: MarkRx, shutdown: CancellationToken) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            changed = marks.changed() => {
                if changed.is_err() {
                    return;
                }
            }
        }
        let px = marks.borrow_and_update().as_ref().map(|view| view.mark);
        if let Some(px) = px {
            let market = market.clone();
            node.call(move |core| core.app_mut().observe_mark(market, px, now_ms()))
                .await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn status(State(node): State<Node>) -> Result<Json<Value>, StatusCode> {
    node.call(|core| {
        let app = core.app();
        let marks: serde_json::Map<String, Value> = app
            .marks()
            .iter()
            .map(|(market, px)| (market.to_string(), json!(px)))
            .collect();
        json!({
            "validator": core.id().0,
            "height": core.height(),
            "round": core.round(),
            "committed": core.committed(),
            "app_hash": hex::encode(core.app_hash()),
            "events_applied": app.applied(),
            "events_pending": app.pending(),
            "events_rejected": app.rejected(),
            "equivocations_seen": core.evidence().len(),
            "diverged": core.diverged(),
            "marks": marks,
        })
    })
    .await
    .map(Json)
    .ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

async fn account(
    State(node): State<Node>,
    UrlPath(id): UrlPath<u64>,
) -> Result<Json<Value>, StatusCode> {
    node.call(move |core| core.app().engine().view(AccountId(id)))
        .await
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?
        .and_then(|view| serde_json::to_value(view).ok())
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

async fn observe(State(node): State<Node>, Json(event): Json<External>) -> StatusCode {
    match node.call(move |core| core.app_mut().observe(event)).await {
        Some(()) => StatusCode::ACCEPTED,
        None => StatusCode::SERVICE_UNAVAILABLE,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("keygen") {
        let (Some(count), Some(dir)) = (args.get(2), args.get(3)) else {
            bail!("usage: margin-quorum keygen <validators> <directory>");
        };
        return keygen(count.parse()?, Path::new(dir));
    }

    let _ = rustls::crypto::ring::default_provider().install_default();

    let id = ValidatorId(
        var("NODE_ID")?
            .parse()
            .context("NODE_ID must be a number")?,
    );
    let key_file = var("KEY_FILE")?;
    let seed: [u8; 32] = hex::decode(std::fs::read_to_string(&key_file)?.trim())?
        .try_into()
        .map_err(|_| anyhow!("{key_file} must hold 32 bytes in hex"))?;
    let key = SecretKey::from_seed(&seed);
    let set = Arc::new(validator_set(&var("VALIDATORS_FILE")?)?);
    ensure!(
        set.key(id) == Some(&key.public()),
        "the key in {key_file} is not validator {}",
        id.0
    );

    let peers: Vec<Peer> = var("PEERS")?
        .split(',')
        .enumerate()
        .map(|(index, addr)| Peer {
            id: ValidatorId(index as u16),
            addr: addr.trim().to_string(),
        })
        .collect();
    ensure!(
        peers.len() == set.len(),
        "PEERS must list one address per validator, in validator order"
    );

    let coins: Vec<String> = var_or("COINS", "BTC,ETH")
        .split(',')
        .map(|coin| coin.trim().to_string())
        .filter(|coin| !coin.is_empty())
        .collect();
    let listen: SocketAddr = var_or("LISTEN", "0.0.0.0:7000").parse()?;
    let bind: SocketAddr = var_or("BIND", "127.0.0.1:8080").parse()?;
    let config = Config {
        propose_timeout_ms: 1_000,
        prevote_timeout_ms: 500,
        precommit_timeout_ms: 500,
        timeout_step_ms: 250,
        max_clock_drift_ms: 500,
        block_interval_ms: var_or("BLOCK_INTERVAL_MS", "500").parse()?,
    };

    let storage = FileStorage::open(var_or("DATA_DIR", "data"))?;
    let app = MarginApp::new(id, key.clone(), Arc::clone(&set), &coins);
    let core = Core::new(id, key, Arc::clone(&set), app, storage, config);
    info!(
        validator = id.0,
        committed = core.committed(),
        "state rebuilt from the block log"
    );

    let shutdown = CancellationToken::new();
    let listener = TcpListener::bind(listen).await?;
    let (node, task) = runtime::spawn(
        core,
        listener,
        peers,
        Duration::from_millis(200),
        shutdown.clone(),
    );

    let markets = margin_quorum::markets(&coins);
    let (feeds, mut publishers) = Feeds::channels(&markets);
    let metrics = Metrics::new();
    tokio::spawn(venue::hyperliquid::run(
        var_or("HL_WS_URL", "wss://api.hyperliquid.xyz/ws"),
        publishers.take(Venue::Hyperliquid),
        metrics.clone(),
        shutdown.clone(),
    ));
    tokio::spawn(venue::okx::run(
        var_or("OKX_WS_URL", "wss://ws.okx.com:443/ws/v5/public"),
        publishers.take(Venue::Okx),
        metrics,
        shutdown.clone(),
    ));
    for (market, marks) in feeds.mark_receivers() {
        tokio::spawn(watch_mark(
            node.clone(),
            market.clone(),
            marks,
            shutdown.clone(),
        ));
    }

    let wallets =
        watch::parse_wallets(&var_or("WATCH_WALLETS", "")).map_err(|error| anyhow!(error))?;
    if !wallets.is_empty() {
        let (events_tx, mut events) = tokio::sync::mpsc::channel(256);
        tokio::spawn(watch::run(
            var_or("HL_API_URL", "https://api.hyperliquid.xyz"),
            wallets,
            coins.iter().cloned().collect(),
            var_or("WATCH_SINCE_MS", "0").parse()?,
            Duration::from_millis(var_or("WATCH_INTERVAL_MS", "5000").parse()?),
            events_tx,
            shutdown.clone(),
        ));
        let node = node.clone();
        tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                node.call(move |core| core.app_mut().observe(event)).await;
            }
        });
    }

    let api = Router::new()
        .route("/status", get(status))
        .route("/accounts/{id}", get(account))
        .route("/observe", post(observe))
        .with_state(node);
    let http = TcpListener::bind(bind).await?;
    info!(%listen, %bind, "running");
    let server = axum::serve(http, api).with_graceful_shutdown(shutdown.clone().cancelled_owned());
    let server = tokio::spawn(async move { server.await });

    stop_signal().await;
    shutdown.cancel();
    let _ = task.await;
    let _ = server.await;
    Ok(())
}
