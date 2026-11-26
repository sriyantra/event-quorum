use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use consensus::ValidatorId;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::core::{App, Core, Effect, Msg, Wake};
use crate::storage::Storage;

const MAX_FRAME: usize = 8 << 20;
const INBOUND_QUEUE: usize = 4096;
const OUTBOUND_QUEUE: usize = 1024;
const CALL_QUEUE: usize = 256;
const MIN_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct Peer {
    pub id: ValidatorId,
    pub addr: String,
}

type Call<A, S> = Box<dyn FnOnce(&mut Core<A, S>) + Send>;
type Frame = Arc<[u8]>;

pub struct Handle<A: App, S> {
    calls: mpsc::Sender<Call<A, S>>,
}

impl<A: App, S> Clone for Handle<A, S> {
    fn clone(&self) -> Self {
        Self {
            calls: self.calls.clone(),
        }
    }
}

impl<A: App + 'static, S: 'static> Handle<A, S> {
    pub async fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Core<A, S>) -> R + Send + 'static,
    ) -> Option<R> {
        let (reply, result) = oneshot::channel();
        let call: Call<A, S> = Box::new(move |core| {
            let _ = reply.send(f(core));
        });
        self.calls.send(call).await.ok()?;
        result.await.ok()
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

pub fn spawn<A, S>(
    core: Core<A, S>,
    listener: TcpListener,
    peers: Vec<Peer>,
    validators: usize,
    tick: Duration,
    shutdown: CancellationToken,
) -> (Handle<A, S>, JoinHandle<()>)
where
    A: App + Send + 'static,
    A::Payload: Send + Sync + 'static,
    S: Storage<A::Payload> + Send + 'static,
{
    let (calls_tx, calls_rx) = mpsc::channel(CALL_QUEUE);
    let (inbound_tx, inbound_rx) = mpsc::channel(INBOUND_QUEUE);
    let me = core.id();

    let mut outbound = BTreeMap::new();
    for peer in peers.into_iter().filter(|peer| peer.id != me) {
        let (tx, rx) = mpsc::channel(OUTBOUND_QUEUE);
        outbound.insert(peer.id, tx);
        tokio::spawn(write_peer(me, peer.addr, rx, shutdown.clone()));
    }
    tokio::spawn(accept(listener, inbound_tx, validators, shutdown.clone()));

    let task = tokio::spawn(run(core, outbound, inbound_rx, calls_rx, tick, shutdown));
    (Handle { calls: calls_tx }, task)
}

async fn run<A, S>(
    mut core: Core<A, S>,
    outbound: BTreeMap<ValidatorId, mpsc::Sender<Frame>>,
    mut inbound: mpsc::Receiver<(ValidatorId, Msg<A::Payload>)>,
    mut calls: mpsc::Receiver<Call<A, S>>,
    tick: Duration,
    shutdown: CancellationToken,
) where
    A: App + Send + 'static,
    A::Payload: Send + Sync + 'static,
    S: Storage<A::Payload> + Send + 'static,
{
    let (wakes_tx, mut wakes) = mpsc::unbounded_channel::<Wake>();
    let mut ticker = tokio::time::interval(tick);
    let mut effects = core.start(now_ms());
    loop {
        for effect in effects.drain(..) {
            match effect {
                Effect::Broadcast(msg) => {
                    let frame = encode(&msg);
                    for tx in outbound.values() {
                        let _ = tx.try_send(Arc::clone(&frame));
                    }
                }
                Effect::Send(to, msg) => {
                    if let Some(tx) = outbound.get(&to) {
                        let _ = tx.try_send(encode(&msg));
                    }
                }
                Effect::Timer { after_ms, wake } => {
                    let wakes = wakes_tx.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(after_ms)).await;
                        let _ = wakes.send(wake);
                    });
                }
            }
        }
        effects = tokio::select! {
            _ = shutdown.cancelled() => return,
            Some((from, msg)) = inbound.recv() => core.on_message(from, msg, now_ms()),
            Some(wake) = wakes.recv() => core.on_wake(wake, now_ms()),
            Some(call) = calls.recv() => {
                call(&mut core);
                Vec::new()
            }
            _ = ticker.tick() => core.on_tick(now_ms()),
        };
    }
}

fn encode<P: serde::Serialize>(msg: &Msg<P>) -> Frame {
    let body = rmp_serde::to_vec(msg).expect("a message encodes");
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(&body);
    frame.into()
}

async fn write_peer(
    me: ValidatorId,
    addr: String,
    mut frames: mpsc::Receiver<Frame>,
    shutdown: CancellationToken,
) {
    let mut backoff = MIN_BACKOFF;
    loop {
        if let Ok(mut stream) = TcpStream::connect(&addr).await {
            let _ = stream.set_nodelay(true);
            if stream.write_u16_le(me.0).await.is_ok() {
                debug!(peer = %addr, "connected");
                backoff = MIN_BACKOFF;
                loop {
                    let frame = tokio::select! {
                        _ = shutdown.cancelled() => return,
                        frame = frames.recv() => frame,
                    };
                    let Some(frame) = frame else {
                        return;
                    };
                    if stream.write_all(&frame).await.is_err() {
                        break;
                    }
                }
                warn!(peer = %addr, "connection lost");
            }
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn accept<P>(
    listener: TcpListener,
    inbound: mpsc::Sender<(ValidatorId, Msg<P>)>,
    validators: usize,
    shutdown: CancellationToken,
) where
    P: serde::de::DeserializeOwned + Send + 'static,
{
    loop {
        let accepted = tokio::select! {
            _ = shutdown.cancelled() => return,
            accepted = listener.accept() => accepted,
        };
        let Ok((stream, _)) = accepted else {
            continue;
        };
        tokio::spawn(read_peer(
            stream,
            inbound.clone(),
            validators,
            shutdown.clone(),
        ));
    }
}

async fn read_peer<P>(
    mut stream: TcpStream,
    inbound: mpsc::Sender<(ValidatorId, Msg<P>)>,
    validators: usize,
    shutdown: CancellationToken,
) where
    P: serde::de::DeserializeOwned + Send + 'static,
{
    let Ok(id) = stream.read_u16_le().await else {
        return;
    };
    if id as usize >= validators {
        return;
    }
    let mut body = Vec::new();
    loop {
        let len = tokio::select! {
            _ = shutdown.cancelled() => return,
            len = stream.read_u32_le() => len,
        };
        let Ok(len) = len.map(|len| len as usize) else {
            return;
        };
        if len > MAX_FRAME {
            return;
        }
        body.resize(len, 0);
        if stream.read_exact(&mut body).await.is_err() {
            return;
        }
        let Ok(msg) = rmp_serde::from_slice(&body) else {
            return;
        };
        if inbound.send((ValidatorId(id), msg)).await.is_err() {
            return;
        }
    }
}
