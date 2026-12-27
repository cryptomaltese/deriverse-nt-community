//! Feed lifecycle against a local websocket server standing in for the
//! Solana pubsub endpoint.
//! - Quotes flow again after the data client's session ends and `connect`
//!   runs again, whichever of `disconnect`, `stop` and `reset` ended it.
//! - A socket the peer closes after the handshake is retried with a growing
//!   delay.
//! - A subscription held is not subscribed a second time.
//! - A feed whose heartbeat is silent is reported degraded.
//! - A subscription's first quote is a read made when it is made, after
//!   `connect` and after `reset`; one made while disconnected is read at
//!   `connect`; the read does not hold the socket's quotes back.
//! - A socket that notifies nothing is reported degraded once two interval
//!   reads contradict it, whatever agreed between them, until it notifies
//!   or a new session begins. A read with no quote to compare against, and
//!   one that fails, are no contradiction.
//! - An interval read whose top prices the last quote did not have is a
//!   divergence when its slot is newer than the last applied, and a stale
//!   drop when it is not.
//! - A top of book Nautilus cannot represent is no quote and one ERROR
//!   line; the task that read it reads on.
//! - The execution client subscribes to the venue program's logs on a
//!   websocket of its own and reads the transaction a notification names.

mod common;

use std::mem::offset_of;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use solana_pubkey::Pubkey;
use tokio::net::TcpListener;
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;

use drv_models::state::instrument::InstrAccountHeader;
use drv_models::state::types::account_type::AccountType;

use nautilus_common::clients::DataClient;
use nautilus_common::live::runner::replace_data_event_sender;
use nautilus_common::messages::data::{
    DataResponse, InstrumentsResponse, RequestInstruments, SubscribeQuotes, SubscriptionError,
};
use nautilus_common::messages::DataEvent;
use nautilus_core::{UnixNanos, UUID4};
use nautilus_model::data::Data;
use nautilus_model::identifiers::{ClientId, InstrumentId};
use nautilus_model::instruments::Instrument;
use nautilus_model::types::Price;

use deriverse_nt::common::consts::{INSTR_HEADER_LEN, PROGRAM_ID, PROGRAM_VERSION};
use deriverse_nt::common::enums::Commitment;
use deriverse_nt::config::DeriverseDataClientConfig;
use deriverse_nt::data::{snapshot_to_quote, DeriverseDataClient, FeedFreshness};
use deriverse_nt::decode::instr::decode_instr_account;
use deriverse_nt::rpc::ws::DeriverseRpcSubscriptionClient;
use deriverse_nt::rpc::{DeriverseRpcClient, SolanaRpc};

use common::{
    capture_logs, captured_logs, eventually, instr0_pubkey, instr_snapshot_with_tob, Method,
    ScriptedRpc,
};

/// `cond` holds within 10 s: five passes of the watchdog.
async fn within_passes(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "not within 10 s: {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// One accepted socket: its outbound frames and the server-side ids of its
/// `accountSubscribe` requests.
struct Peer {
    out: mpsc::UnboundedSender<Message>,
    account_subs: Vec<u64>,
    slot_subs: Vec<u64>,
    /// Each `logsSubscribe` request's id here and its `params`.
    logs_subs: Vec<(u64, Value)>,
}

#[derive(Default)]
struct ServerState {
    /// Sockets accepted so far.
    accepted: AtomicUsize,
    /// Sockets accepted and not yet closed.
    open: AtomicUsize,
    /// The newest socket, while it is open.
    newest: Mutex<Option<Peer>>,
    /// The `x-api-key` header of each handshake, in order.
    api_keys: Mutex<Vec<Option<String>>>,
}

struct PubsubServer {
    url: String,
    state: Arc<ServerState>,
}

impl PubsubServer {
    /// Acknowledges every subscribe request with a fresh subscription id.
    async fn serving() -> Self {
        Self::start(true).await
    }

    /// Completes the websocket handshake, then closes the socket.
    async fn closing_after_handshake() -> Self {
        Self::start(false).await
    }

    async fn start(serve: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("addr"));
        let state = Arc::new(ServerState::default());
        let shared = Arc::clone(&state);
        tokio::spawn(async move {
            let mut next_sub_id = 100u64;
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let seen = Arc::clone(&shared);
                // The error type is the handshake callback's, not this test's.
                #[allow(clippy::result_large_err)]
                let capture = move |request: &Request, response: Response| {
                    let key = request
                        .headers()
                        .get("x-api-key")
                        .map(|v| v.to_str().expect("ascii header").to_string());
                    seen.api_keys.lock().expect("server lock").push(key);
                    Ok(response)
                };
                let Ok(socket) = tokio_tungstenite::accept_hdr_async(tcp, capture).await else {
                    continue;
                };
                shared.accepted.fetch_add(1, Ordering::SeqCst);
                if !serve {
                    drop(socket);
                    continue;
                }
                shared.open.fetch_add(1, Ordering::SeqCst);
                let (mut sink, mut stream) = socket.split();
                let (out, mut out_rx) = mpsc::unbounded_channel::<Message>();
                *shared.newest.lock().expect("server lock") = Some(Peer {
                    out: out.clone(),
                    account_subs: Vec::new(),
                    slot_subs: Vec::new(),
                    logs_subs: Vec::new(),
                });
                tokio::spawn(async move {
                    while let Some(frame) = out_rx.recv().await {
                        if sink.send(frame).await.is_err() {
                            break;
                        }
                    }
                });
                let first_sub_id = next_sub_id;
                next_sub_id += 1_000;
                let peer_state = Arc::clone(&shared);
                tokio::spawn(async move {
                    let mut sub_id = first_sub_id;
                    while let Some(Ok(frame)) = stream.next().await {
                        let Message::Text(text) = frame else {
                            continue;
                        };
                        let request: Value = serde_json::from_str(&text).expect("json request");
                        let method = request["method"].as_str().unwrap_or_default();
                        if !method.ends_with("Subscribe") {
                            continue;
                        }
                        sub_id += 1;
                        let mut newest = peer_state.newest.lock().expect("server lock");
                        let Some(peer) = newest.as_mut().filter(|p| p.out.same_channel(&out))
                        else {
                            continue;
                        };
                        if method == "accountSubscribe" {
                            peer.account_subs.push(sub_id);
                        }
                        if method == "slotSubscribe" {
                            peer.slot_subs.push(sub_id);
                        }
                        if method == "logsSubscribe" {
                            peer.logs_subs.push((sub_id, request["params"].clone()));
                        }
                        let reply =
                            json!({"jsonrpc": "2.0", "id": request["id"], "result": sub_id});
                        let _ = peer.out.send(Message::Text(reply.to_string().into()));
                    }
                    peer_state.open.fetch_sub(1, Ordering::SeqCst);
                    let mut newest = peer_state.newest.lock().expect("server lock");
                    if newest.as_ref().is_some_and(|p| p.out.same_channel(&out)) {
                        *newest = None;
                    }
                });
            }
        });
        Self { url, state }
    }

    fn accepted(&self) -> usize {
        self.state.accepted.load(Ordering::SeqCst)
    }

    fn open(&self) -> usize {
        self.state.open.load(Ordering::SeqCst)
    }

    fn api_keys(&self) -> Vec<Option<String>> {
        self.state.api_keys.lock().expect("server lock").clone()
    }

    /// `accountSubscribe` requests acknowledged on the newest open socket.
    fn account_subscriptions(&self) -> usize {
        self.state
            .newest
            .lock()
            .expect("server lock")
            .as_ref()
            .map_or(0, |p| p.account_subs.len())
    }

    /// The `params` of each `logsSubscribe` request acknowledged on the
    /// newest open socket.
    fn logs_subscriptions(&self) -> Vec<Value> {
        let newest = self.state.newest.lock().expect("server lock");
        newest.as_ref().map_or_else(Vec::new, |p| {
            p.logs_subs
                .iter()
                .map(|(_, params)| params.clone())
                .collect()
        })
    }

    /// Push one `logsNotification` of a transaction that succeeded per log
    /// subscription of the newest open socket.
    fn notify_logs(&self, slot: u64, signature: &str, logs: &[String]) {
        let newest = self.state.newest.lock().expect("server lock");
        let peer = newest.as_ref().expect("an open socket");
        for (sub_id, _) in &peer.logs_subs {
            let frame = json!({
                "jsonrpc": "2.0",
                "method": "logsNotification",
                "params": {
                    "subscription": sub_id,
                    "result": {
                        "context": {"slot": slot},
                        "value": {"signature": signature, "err": null, "logs": logs},
                    },
                },
            });
            peer.out
                .send(Message::Text(frame.to_string().into()))
                .expect("socket open");
        }
    }

    /// Push one `slotNotification` per slot subscription of the newest
    /// open socket; whether there was one.
    fn notify_slot(&self, slot: u64) -> bool {
        let newest = self.state.newest.lock().expect("server lock");
        let Some(peer) = newest.as_ref().filter(|p| !p.slot_subs.is_empty()) else {
            return false;
        };
        for sub_id in &peer.slot_subs {
            let frame = json!({
                "jsonrpc": "2.0",
                "method": "slotNotification",
                "params": {
                    "subscription": sub_id,
                    "result": {"parent": slot - 1, "root": slot - 32, "slot": slot},
                },
            });
            let _ = peer.out.send(Message::Text(frame.to_string().into()));
        }
        true
    }

    /// Push one `accountNotification` per account subscription of the
    /// newest open socket.
    fn notify_account(&self, slot: u64, bytes: &[u8]) {
        let newest = self.state.newest.lock().expect("server lock");
        let peer = newest.as_ref().expect("an open socket");
        let data = base64::engine::general_purpose::STANDARD.encode(bytes);
        for sub_id in &peer.account_subs {
            let frame = json!({
                "jsonrpc": "2.0",
                "method": "accountNotification",
                "params": {
                    "subscription": sub_id,
                    "result": {"context": {"slot": slot}, "value": {"data": [data, "base64"]}},
                },
            });
            peer.out
                .send(Message::Text(frame.to_string().into()))
                .expect("socket open");
        }
    }
}

/// Above the capture slot of the instrument the scripted venue serves by
/// REST: a notification below it is dropped as stale once a reconcile ran.
const FIRST_SLOT: u64 = 500_000_000;
/// Two books the REST instrument does not show, as raw (bid, ask).
const BOOK_ONE: (i64, i64) = (76_700_000_000, 76_800_000_000);
const BOOK_TWO: (i64, i64) = (77_700_000_000, 77_800_000_000);

fn spot() -> InstrumentId {
    InstrumentId::from("WSOL-USDC.DERIVERSE")
}

fn subscribe(client: &mut DeriverseDataClient) {
    client
        .subscribe_quotes(SubscribeQuotes::new(
            spot(),
            Some(ClientId::from("DERIVERSE")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("subscribe_quotes");
}

/// A connected data client over the scripted venue and `server`, and the
/// receiver of the events it emits.
async fn connected(server: &PubsubServer) -> (DeriverseDataClient, UnboundedReceiver<DataEvent>) {
    connected_with(server, None).await
}

async fn connected_with(
    server: &PubsubServer,
    api_key_path: Option<PathBuf>,
) -> (DeriverseDataClient, UnboundedReceiver<DataEvent>) {
    let (tx, rx) = mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);
    let config = DeriverseDataClientConfig {
        ws_url: Some(server.url.clone()),
        api_key_path,
        ..DeriverseDataClientConfig::default()
    };
    let mut client = DeriverseDataClient::new(ClientId::from("DERIVERSE"), config)
        .expect("data client")
        .with_rpc(Arc::new(ScriptedRpc::mainnet()));
    client.connect().await.expect("connect");
    (client, rx)
}

/// The server pushes `book` at `slot`; the quote of that book arrives
/// within 2 s. Quotes of other books (the REST reconcile's) are passed over.
async fn assert_quote_arrives(
    server: &PubsubServer,
    rx: &mut UnboundedReceiver<DataEvent>,
    slot: u64,
    book: (i64, i64),
) {
    eventually(|| server.account_subscriptions() == 1).await;
    server.notify_account(slot, &instr_snapshot_with_tob(book.0, book.1));
    let pushed = (book.0 as f64 / 1e9, book.1 as f64 / 1e9);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let event = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no quote of the book pushed at slot {slot} within 2 s"))
            .expect("open channel");
        if let DataEvent::Data(Data::Quote(quote)) = event {
            assert_eq!(quote.instrument_id, spot());
            if (quote.bid_price.as_f64(), quote.ask_price.as_f64()) == pushed {
                return;
            }
        }
    }
}

#[tokio::test]
async fn quotes_flow_again_after_disconnect_then_connect() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx) = connected(&server).await;
    subscribe(&mut client);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;

    client.disconnect().await.expect("disconnect");
    eventually(|| server.open() == 0).await;
    client.connect().await.expect("connect again");

    assert_quote_arrives(&server, &mut rx, FIRST_SLOT + 100, BOOK_TWO).await;
    assert_eq!((server.accepted(), server.open()), (2, 1));
}

#[tokio::test]
async fn a_list_subscription_serves_its_known_members_and_names_them_in_the_error() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx) = connected(&server).await;
    // The unknown member comes first: it does not stop the one after it.
    let unknown = InstrumentId::from("NOPE-USDC.DERIVERSE");
    let error = client
        .subscribe_quotes(SubscribeQuotes::new(
            vec![unknown, spot()],
            Some(ClientId::from("DERIVERSE")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect_err("one member is outside the directory");
    let partial = error
        .downcast_ref::<SubscriptionError>()
        .expect("the error lists the accepted members");
    assert_eq!(partial.instrument_ids_accepted, [spot()]);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;
}

#[tokio::test]
async fn quotes_flow_again_after_stop_then_connect() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx) = connected(&server).await;
    subscribe(&mut client);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;

    client.stop().expect("stop");
    eventually(|| server.open() == 0).await;
    client.connect().await.expect("connect again");

    assert_quote_arrives(&server, &mut rx, FIRST_SLOT + 100, BOOK_TWO).await;
    assert_eq!((server.accepted(), server.open()), (2, 1));
}

/// `reset` forgets the subscriptions: the session it ends leaves no socket
/// behind, and a new subscription on the next session delivers.
#[tokio::test]
async fn reset_closes_the_socket_and_a_new_subscription_delivers() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx) = connected(&server).await;
    subscribe(&mut client);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;

    client.reset().expect("reset");
    eventually(|| server.open() == 0).await;
    client.connect().await.expect("connect again");
    subscribe(&mut client);

    assert_quote_arrives(&server, &mut rx, FIRST_SLOT + 100, BOOK_TWO).await;
    assert_eq!((server.accepted(), server.open()), (2, 1));
}

/// `stop` ended the session while a read of the instrument waited for its
/// answer. The read is then answered with a book no quote has shown: a task
/// that outlived the session would emit it.
async fn assert_a_waiting_read_emits_nothing_after_stop(
    mut client: DeriverseDataClient,
    mut rx: UnboundedReceiver<DataEvent>,
    rpc: &ScriptedRpc,
) {
    client.stop().expect("stop");
    while rx.try_recv().is_ok() {}
    venue_shows(rpc, FIRST_SLOT, BOOK_ONE);
    rpc.hold_account_reads(false);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let after_stop: Vec<String> = std::iter::from_fn(|| rx.try_recv().ok())
        .filter_map(|event| match event {
            DataEvent::Data(Data::Quote(quote)) => Some(quote.to_string()),
            _ => None,
        })
        .collect();
    assert!(after_stop.is_empty(), "quotes after stop: {after_stop:?}");
}

/// The reconcile pass is waiting on its read of the instrument when `stop`
/// ends the session.
#[tokio::test]
async fn a_reconcile_pass_waiting_on_a_read_emits_nothing_after_stop() {
    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _freshness) = watching(&server, &rpc, 1).await;
    subscribe(&mut client);
    // The subscription's first read is answered: the next is the interval's.
    next_quote(&mut rx).await;

    rpc.hold_account_reads(true);
    within_passes("the interval's read waits", || {
        rpc.account_reads_waiting() == 1
    })
    .await;
    assert_a_waiting_read_emits_nothing_after_stop(client, rx, &rpc).await;
}

/// A subscription's first read is waiting when `stop` ends the session.
#[tokio::test]
async fn a_first_read_waiting_emits_nothing_after_stop() {
    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, rx, _freshness) = watching(&server, &rpc, 30).await;

    rpc.hold_account_reads(true);
    subscribe(&mut client);
    within_passes("the first read waits", || rpc.account_reads_waiting() == 1).await;
    assert_a_waiting_read_emits_nothing_after_stop(client, rx, &rpc).await;
}

/// Without a delay the actor reconnects as fast as the peer closes: hundreds
/// of handshakes in this window. With a 250 ms first delay that doubles, the
/// sockets open at 0, 250 and 750 ms.
#[tokio::test]
async fn a_socket_closed_after_the_handshake_is_retried_with_a_growing_delay() {
    let server = PubsubServer::closing_after_handshake().await;
    let ws = DeriverseRpcSubscriptionClient::new(server.url.clone(), Commitment::Confirmed, None)
        .expect("client");
    let _slots = ws.slot_subscribe();
    ws.connect();
    tokio::time::sleep(Duration::from_millis(600)).await;
    ws.disconnect();

    let sockets = server.accepted();
    assert!(
        (2..=3).contains(&sockets),
        "expected 2 sockets in 600 ms (3 at most), got {sockets}"
    );
}

/// The data client's sockets authenticate by header, on the first session
/// and on the one after a reconnect; a client without a key sends none.
#[tokio::test]
async fn every_websocket_handshake_carries_the_api_key() {
    let key_path = std::env::temp_dir().join(format!("{}-apikey-feed", std::process::id()));
    std::fs::write(&key_path, "k-5e2b-secret\n").expect("write key file");
    let server = PubsubServer::serving().await;
    let (mut client, _rx) = connected_with(&server, Some(key_path)).await;
    eventually(|| server.accepted() == 1).await;
    client.disconnect().await.expect("disconnect");
    client.connect().await.expect("connect again");
    eventually(|| server.accepted() == 2).await;
    let key = Some("k-5e2b-secret".to_string());
    assert_eq!(server.api_keys(), [key.clone(), key]);

    let keyless = PubsubServer::serving().await;
    let (_client, _rx) = connected(&keyless).await;
    eventually(|| keyless.accepted() == 1).await;
    assert_eq!(keyless.api_keys(), [None]);
}

/// The engine drops an instrument on `unsubscribe_quotes`, which this client
/// does not implement, and forwards the next subscribe: a second drain and a
/// second `accountSubscribe` on the one account, each cycle.
#[tokio::test]
async fn a_subscription_held_is_not_subscribed_again() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx) = connected(&server).await;
    subscribe(&mut client);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;

    subscribe(&mut client);
    subscribe(&mut client);
    // A second request would be acknowledged within this wait.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(server.account_subscriptions(), 1);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT + 100, BOOK_TWO).await;
}

/// The watchdog measured an instrument against the heartbeat and skipped
/// while there was none: a socket that never came up, or carried no slot,
/// left the feed reported healthy on the 30 s REST reconcile alone.
#[tokio::test]
async fn a_feed_whose_heartbeat_is_silent_is_degraded_until_it_beats_again() {
    let server = PubsubServer::serving().await;
    let (tx, _rx) = mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);
    // 2 slots: silent after 1.2 s without a heartbeat.
    let freshness = FeedFreshness::new(2).expect("threshold");
    let config = DeriverseDataClientConfig {
        ws_url: Some(server.url.clone()),
        ..DeriverseDataClientConfig::default()
    };
    let mut client = DeriverseDataClient::new(ClientId::from("DERIVERSE"), config)
        .expect("data client")
        .with_rpc(Arc::new(ScriptedRpc::mainnet()))
        .with_freshness(freshness.clone());
    client.connect().await.expect("connect");
    subscribe(&mut client);
    assert!(!freshness.is_degraded(&spot()));

    // The server sends no slot: degraded at the watchdog's next 2 s tick.
    within_passes("degraded", || freshness.is_degraded(&spot())).await;

    // The heartbeat resumes, at a slot that keeps rising.
    let beating = tokio::spawn({
        let state = Arc::clone(&server.state);
        let server = PubsubServer {
            url: server.url.clone(),
            state,
        };
        async move {
            let mut slot = FIRST_SLOT;
            loop {
                slot += 1;
                server.notify_slot(slot);
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    });
    within_passes("recovered", || !freshness.is_degraded(&spot())).await;
    beating.abort();
}

/// A data client over `server` and `rpc`, connected, whose reconcile reads
/// every `interval_secs`; the receiver of its events and its freshness
/// handle. The heartbeat is not these tests' subject: it is silent after
/// 100 minutes.
async fn watching(
    server: &PubsubServer,
    rpc: &Arc<ScriptedRpc>,
    interval_secs: u64,
) -> (
    DeriverseDataClient,
    UnboundedReceiver<DataEvent>,
    FeedFreshness,
) {
    let (tx, rx) = mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);
    let freshness = FeedFreshness::new(10_000).expect("threshold");
    let config = DeriverseDataClientConfig {
        ws_url: Some(server.url.clone()),
        reconcile_interval_secs: interval_secs,
        ..DeriverseDataClientConfig::default()
    };
    let mut client = DeriverseDataClient::new(ClientId::from("DERIVERSE"), config)
        .expect("data client")
        .with_rpc(Arc::clone(rpc) as Arc<dyn SolanaRpc>)
        .with_freshness(freshness.clone());
    client.connect().await.expect("connect");
    (client, rx, freshness)
}

/// `watching` at a 1 s interval over a venue whose instrument shows
/// `BOOK_ONE` at `FIRST_SLOT`, subscribed, once its first read is emitted.
async fn watched(
    server: &PubsubServer,
) -> (
    DeriverseDataClient,
    UnboundedReceiver<DataEvent>,
    Arc<ScriptedRpc>,
    FeedFreshness,
) {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    venue_shows(&rpc, FIRST_SLOT, BOOK_ONE);
    let (mut client, rx, freshness) = watching(server, &rpc, 1).await;
    subscribe(&mut client);
    within_passes("the first read", || {
        freshness.last_slot(&spot()) == Some(FIRST_SLOT)
    })
    .await;
    (client, rx, rpc, freshness)
}

/// The instrument is read at `slot` with `book` on top.
fn venue_shows(rpc: &ScriptedRpc, slot: u64, book: (i64, i64)) {
    rpc.set_account(
        &instr0_pubkey(),
        &[slot],
        instr_snapshot_with_tob(book.0, book.1),
    );
}

/// The REST reads of the instrument's account so far, answered or not.
fn instrument_reads(rpc: &ScriptedRpc) -> usize {
    let instrument = instr0_pubkey();
    rpc.account_calls()
        .iter()
        .filter(|(pubkey, _)| *pubkey == instrument)
        .count()
}

/// The next quote among `rx`'s events, within 10 s.
async fn next_quote(rx: &mut UnboundedReceiver<DataEvent>) -> nautilus_model::data::QuoteTick {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let DataEvent::Data(Data::Quote(quote)) = rx.recv().await.expect("open channel") {
                break quote;
            }
        }
    })
    .await
    .expect("a quote within 10 s")
}

/// `connect` started the reconcile, whose first pass ran before a
/// subscription was made: its first read came one `reconcile_interval_secs`
/// (30 s) later, and on a book that did not change in that time it had no
/// quote. After `reset` the last quote's prices and slot were still held:
/// the first read agreed with them, and no quote was emitted.
#[tokio::test]
async fn a_subscription_is_read_when_it_is_made_after_connect_and_after_reset() {
    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, freshness) = watching(&server, &rpc, 30).await;
    // The reconcile's first pass is 30 s away and the server pushes no
    // account: each quote is the read of a subscription just made.
    subscribe(&mut client);
    let first = next_quote(&mut rx).await;
    assert_eq!(first.instrument_id, spot());

    client.reset().expect("reset");
    assert_eq!(
        (
            freshness.last_slot(&spot()),
            freshness.last_tob(&spot()),
            freshness.is_degraded(&spot())
        ),
        (None, None, false),
        "reset leaves no per-instrument state"
    );
    client.connect().await.expect("connect again");
    subscribe(&mut client);
    let again = next_quote(&mut rx).await;
    assert_eq!(
        (again.bid_price, again.ask_price),
        (first.bid_price, first.ask_price)
    );
}

/// The client's answer to a `request_instruments` with the bounds `start`
/// and `end`.
fn instruments_answer(
    client: &DeriverseDataClient,
    rx: &mut UnboundedReceiver<DataEvent>,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> InstrumentsResponse {
    client
        .request_instruments(RequestInstruments::new(
            start.map(|t| t.to_datetime_utc()),
            end.map(|t| t.to_datetime_utc()),
            Some(ClientId::from("DERIVERSE")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
        ))
        .expect("request_instruments");
    loop {
        match rx.try_recv().expect("an instruments response") {
            DataEvent::Response(DataResponse::Instruments(response)) => return response,
            _ => continue,
        }
    }
}

/// The venue keeps no history of its definitions. The engine trims a
/// response to the bounds it carries, by `ts_init`: one that carried the
/// request's was emptied by a `start` after the `connect` or an `end`
/// before it.
#[tokio::test]
async fn a_bounded_instruments_request_is_answered_with_every_instrument_and_no_bound() {
    let server = PubsubServer::serving().await;
    let (client, mut rx) = connected(&server).await;
    // 1970-01-01 and 2100-01-01: the `connect` is between them.
    let (past, future) = (
        UnixNanos::from(1),
        UnixNanos::from(4_102_444_800_000_000_000),
    );
    for (start, end) in [(None, None), (Some(future), None), (None, Some(past))] {
        let answer = instruments_answer(&client, &mut rx, start, end);
        let ids: Vec<InstrumentId> = answer.data.iter().map(|i| i.id()).collect();
        assert_eq!(ids, [spot()], "{start:?} {end:?}");
        assert_eq!((answer.start, answer.end), (None, None));
    }
}

/// The ids an unbounded `request_instruments` is answered with.
fn listed(
    client: &DeriverseDataClient,
    rx: &mut UnboundedReceiver<DataEvent>,
) -> Vec<InstrumentId> {
    let answer = instruments_answer(client, rx, None, None);
    answer.data.iter().map(|i| i.id()).collect()
}

/// The venue lists instrument 1 alone: instrument 0's account, renumbered
/// 1, over a third token.
fn lists_another_instrument_alone(rpc: &ScriptedRpc) {
    let mint = Pubkey::new_from_array([42; 32]);
    rpc.set_token(3, &mint, &Pubkey::default(), 9);
    let mut instr1 = instr_snapshot_with_tob(1, 2);
    for (at, value) in [
        (offset_of!(InstrAccountHeader, instr_id), 1u32),
        (offset_of!(InstrAccountHeader, asset_token_id), 3),
    ] {
        instr1[at..at + 4].copy_from_slice(&value.to_le_bytes());
    }
    let at = offset_of!(InstrAccountHeader, asset_mint);
    instr1[at..at + 32].copy_from_slice(mint.as_ref());
    let account = Pubkey::new_from_array([41; 32]).to_string();
    rpc.set_program_accounts(AccountType::Instr as u32, vec![(account, instr1)]);
}

/// An instrument the venue's listing no longer holds at a second `connect`
/// is answered no more.
#[tokio::test]
async fn an_instrument_a_second_connect_does_not_list_is_answered_no_more() {
    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _freshness) = watching(&server, &rpc, 30).await;
    assert_eq!(listed(&client, &mut rx), [spot()]);

    client.disconnect().await.expect("disconnect");
    lists_another_instrument_alone(&rpc);
    client.connect().await.expect("connect again");
    let now = listed(&client, &mut rx);
    assert_eq!(now.len(), 1, "{now:?}");
    assert_ne!(now, [spot()]);
}

/// A REST read is a subscription's first or the interval's. `connect`
/// reads each subscription held once, by its drain: the reconcile's first
/// pass is one interval later.
#[tokio::test]
async fn a_reconnect_reads_each_held_subscription_once() {
    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, _rx, _freshness) = watching(&server, &rpc, 30).await;
    let reads = || instrument_reads(&rpc);
    assert_eq!(reads(), 0, "connect reads no instrument");
    subscribe(&mut client);
    within_passes("the subscription's read", || reads() == 1).await;

    client.disconnect().await.expect("disconnect");
    client.connect().await.expect("connect again");
    within_passes("the held subscription's read", || reads() == 2).await;
    // A pass of the reconcile at `connect` would have read by now.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(reads(), 2);
}

/// The socket acknowledges the subscription and notifies nothing, while the
/// heartbeat beats and REST answers: the book's changes reach the client by
/// the interval's reads alone. The feed is reported degraded at the second
/// read that contradicts the socket, and healthy again at the socket's next
/// notification.
#[tokio::test]
async fn a_socket_that_notifies_nothing_is_degraded_once_two_reads_contradict_it() {
    let server = PubsubServer::serving().await;
    let (_client, _rx, rpc, freshness) = watched(&server).await;

    // The book changes before each read, and the server pushes no account.
    let mut changes = 0;
    within_passes("degraded", || {
        if freshness.reconcile_divergence_count() == changes {
            changes += 1;
            let book = if changes % 2 == 1 { BOOK_TWO } else { BOOK_ONE };
            venue_shows(&rpc, FIRST_SLOT + changes, book);
        }
        freshness.is_degraded(&spot())
    })
    .await;

    // The reads fail from here: none can agree. A notification arrives.
    rpc.set_account_info_failure(&instr0_pubkey(), true);
    eventually(|| server.account_subscriptions() == 1).await;
    server.notify_account(
        FIRST_SLOT + 1_000,
        &instr_snapshot_with_tob(BOOK_ONE.0, BOOK_ONE.1),
    );
    within_passes("recovered", || !freshness.is_degraded(&spot())).await;
}

/// After a read that diverged, the last quote is that read's own: the next
/// read agreed with REST, not with the socket, and cleared the count. A top
/// price that moved before every other read went 1, 0, 1 and a socket that
/// delivered nothing was never reported. An agreeing read clears nothing,
/// neither the count nor the flag.
#[tokio::test]
async fn a_read_that_agrees_says_nothing_about_the_socket() {
    let server = PubsubServer::serving().await;
    let (_client, _rx, rpc, freshness) = watched(&server).await;
    let next_agreement = || {
        let agreed = freshness.reconcile_agreement_count();
        let freshness = freshness.clone();
        async move {
            within_passes("the next read agrees", || {
                freshness.reconcile_agreement_count() > agreed
            })
            .await;
        }
    };

    venue_shows(&rpc, FIRST_SLOT + 1, BOOK_TWO);
    within_passes("a read diverges", || {
        freshness.reconcile_divergence_count() == 1
    })
    .await;
    next_agreement().await;
    venue_shows(&rpc, FIRST_SLOT + 2, BOOK_ONE);
    within_passes("degraded at the second contradiction", || {
        freshness.is_degraded(&spot())
    })
    .await;

    next_agreement().await;
    // One pass of the watchdog at the least.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(freshness.is_degraded(&spot()));
}

/// An interval read at a slot newer than the last applied, whose top prices
/// the last quote did not have, is one divergence: its top is the quote,
/// and the reads after it agree.
#[tokio::test]
async fn a_read_newer_than_the_last_quote_with_another_top_is_a_divergence() {
    let server = PubsubServer::serving().await;
    let (_client, mut rx, rpc, freshness) = watched(&server).await;
    let divergences = freshness.reconcile_divergence_count();
    let stale = freshness.drops_stale_count();

    venue_shows(&rpc, FIRST_SLOT + 1, BOOK_TWO);
    while next_quote(&mut rx).await.bid_price.as_f64() != BOOK_TWO.0 as f64 / 1e9 {}
    let reads = instrument_reads(&rpc);
    within_passes("a whole pass after the quote", || {
        instrument_reads(&rpc) >= reads + 2
    })
    .await;

    assert_eq!(freshness.reconcile_divergence_count(), divergences + 1);
    assert_eq!(freshness.drops_stale_count(), stale);
    assert_eq!(freshness.last_slot(&spot()), Some(FIRST_SLOT + 1));
    assert_eq!(freshness.last_tob(&spot()), Some(BOOK_TWO));
}

/// An interval read at a slot not newer than the last applied is dropped,
/// whatever its top: the socket's quote stands. One whose top prices the
/// last quote did not have was counted as a divergence, and as a stale
/// drop.
#[tokio::test]
async fn a_read_older_than_the_last_quote_is_a_stale_drop_not_a_divergence() {
    let server = PubsubServer::serving().await;
    let (_client, mut rx, rpc, freshness) = watched(&server).await;
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT + 10, BOOK_TWO).await;
    assert_eq!(freshness.last_slot(&spot()), Some(FIRST_SLOT + 10));

    // REST is behind the socket, with another top.
    venue_shows(&rpc, FIRST_SLOT + 5, BOOK_ONE);
    let divergences = freshness.reconcile_divergence_count();
    let stale = freshness.drops_stale_count();
    let reads = instrument_reads(&rpc);
    within_passes("a whole pass after the change", || {
        instrument_reads(&rpc) >= reads + 2
    })
    .await;

    assert_eq!(
        freshness.reconcile_divergence_count(),
        divergences,
        "a read behind the socket is counted as a divergence"
    );
    assert!(freshness.drops_stale_count() > stale);
    assert_eq!(freshness.last_slot(&spot()), Some(FIRST_SLOT + 10));
    assert_eq!(freshness.last_tob(&spot()), Some(BOOK_TWO));
    assert!(!freshness.is_unserved(&spot()));
    let book_one = (BOOK_ONE.0 as f64 / 1e9, BOOK_ONE.1 as f64 / 1e9);
    while let Ok(event) = rx.try_recv() {
        if let DataEvent::Data(Data::Quote(quote)) = event {
            assert_ne!(
                (quote.bid_price.as_f64(), quote.ask_price.as_f64()),
                book_one,
                "a read behind the socket is emitted"
            );
        }
    }
}

/// A subscription whose first read failed has no quote when the interval's
/// read comes: there is nothing for that read to diverge from. It took the
/// divergence arm, and a healthy subscription started one contradiction
/// from the report.
#[tokio::test]
async fn a_read_with_no_quote_to_compare_against_is_no_contradiction() {
    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    venue_shows(&rpc, FIRST_SLOT, BOOK_ONE);
    rpc.set_account_info_failure(&instr0_pubkey(), true);
    let (mut client, mut rx, freshness) = watching(&server, &rpc, 1).await;
    // The mock reads the scripted failure when it answers a call, not when
    // the call is made: a wait on the call ends before the failure is read.
    let answered = rpc.calls(Method::GetAccountInfo);
    subscribe(&mut client);
    within_passes("the first read fails", || {
        rpc.calls(Method::GetAccountInfo) > answered
    })
    .await;

    // The interval's read is the first to answer: its quote is the first.
    rpc.set_account_info_failure(&instr0_pubkey(), false);
    next_quote(&mut rx).await;
    assert_eq!(freshness.reconcile_divergence_count(), 0);

    // One contradiction: with the first counted, this is the second.
    venue_shows(&rpc, FIRST_SLOT + 1, BOOK_TWO);
    within_passes("a read diverges", || {
        freshness.reconcile_divergence_count() == 1
    })
    .await;
    // One pass of the watchdog at the least.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(!freshness.is_degraded(&spot()));
}

/// The count is the socket's: a session that begins on a new socket begins
/// at none. It carried over `disconnect` and `connect`, and a quiet book
/// stayed reported on the new socket until it changed.
#[tokio::test]
async fn a_new_session_inherits_no_contradiction() {
    let server = PubsubServer::serving().await;
    let (mut client, _rx, rpc, freshness) = watched(&server).await;
    let mut changes = 0;
    within_passes("degraded", || {
        if freshness.reconcile_divergence_count() == changes {
            changes += 1;
            let book = if changes % 2 == 1 { BOOK_TWO } else { BOOK_ONE };
            venue_shows(&rpc, FIRST_SLOT + changes, book);
        }
        freshness.is_degraded(&spot())
    })
    .await;

    // The book is quiet from here, and the new socket pushes no account.
    client.disconnect().await.expect("disconnect");
    client.connect().await.expect("connect again");
    within_passes("healthy on the new socket", || {
        !freshness.is_degraded(&spot())
    })
    .await;
}

/// `connect` started the watchdog, whose first pass is immediate, and then
/// cleared the count the session before had left: that pass could report a
/// socket that had notified nothing yet as not serving. The pass and the
/// clear raced over a few statements, so this fails on that order only when
/// the pass wins; it always fails on a `connect` that does not clear.
#[tokio::test]
async fn the_first_watchdog_pass_of_a_session_reads_no_count_of_the_session_before() {
    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, _rx, freshness) = watching(&server, &rpc, 30).await;
    subscribe(&mut client);
    client.disconnect().await.expect("disconnect");
    // The session ended on its second contradiction, before the watchdog's
    // next pass: the count is at the report and the flag is not raised.
    freshness.contradict(spot());
    freshness.contradict(spot());
    assert!(freshness.is_unserved(&spot()) && !freshness.is_degraded(&spot()));

    client.connect().await.expect("connect again");
    // The first pass is at `connect` and the second 2 s later.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while tokio::time::Instant::now() < deadline {
        assert!(
            !freshness.is_degraded(&spot()),
            "the new socket is reported on the count of the last"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// `connect` cleared the count and kept the last quote. The book moved
/// while the client was disconnected and the new session's first read
/// failed: the interval's read diverged from a quote the new socket never
/// carried, one contradiction it did not cause.
#[tokio::test]
async fn a_read_is_not_compared_with_a_quote_of_the_session_before() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx, rpc, freshness) = watched(&server).await;
    // The first session's quote is received before its end: `watched` saw
    // its slot, which is set before the quote is sent.
    next_quote(&mut rx).await;
    client.disconnect().await.expect("disconnect");
    while rx.try_recv().is_ok() {}

    venue_shows(&rpc, FIRST_SLOT + 1, BOOK_TWO);
    rpc.set_account_info_failure(&instr0_pubkey(), true);
    let answered = rpc.calls(Method::GetAccountInfo);
    client.connect().await.expect("connect again");
    within_passes("the session's first read fails", || {
        rpc.calls(Method::GetAccountInfo) > answered
    })
    .await;

    // The interval's read is the session's first quote: it diverges from
    // none.
    rpc.set_account_info_failure(&instr0_pubkey(), false);
    let quote = next_quote(&mut rx).await;
    assert_eq!(
        (quote.bid_price.as_f64(), quote.ask_price.as_f64()),
        (BOOK_TWO.0 as f64 / 1e9, BOOK_TWO.1 as f64 / 1e9)
    );
    assert_eq!(freshness.reconcile_divergence_count(), 0);

    // One contradiction: with the move while disconnected counted, this is
    // the second.
    venue_shows(&rpc, FIRST_SLOT + 2, BOOK_ONE);
    within_passes("a read diverges", || {
        freshness.reconcile_divergence_count() == 1
    })
    .await;
    // One pass of the watchdog at the least.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(!freshness.is_degraded(&spot()));
}

/// The drain awaited the first read before it polled its queue: on an RPC
/// that answers late (15 s a send, up to three sends) the socket's quotes
/// were held back, then emitted in a burst.
#[tokio::test]
async fn a_first_read_that_does_not_answer_holds_no_quote_of_the_socket_back() {
    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _freshness) = watching(&server, &rpc, 30).await;

    rpc.hold_account_reads(true);
    subscribe(&mut client);
    within_passes("the first read waits", || rpc.account_reads_waiting() >= 1).await;
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;
    rpc.hold_account_reads(false);
}

/// A subscription made while the client is disconnected is held: it read
/// REST and emitted a quote outside any session, then got a second drain
/// and a second read at `connect`.
#[tokio::test]
async fn a_subscription_made_while_disconnected_is_read_at_connect() {
    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _freshness) = watching(&server, &rpc, 30).await;
    let reads = || instrument_reads(&rpc);

    client.disconnect().await.expect("disconnect");
    subscribe(&mut client);
    // A read made outside the session would have been made by now.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(reads(), 0, "read while disconnected");

    client.connect().await.expect("connect again");
    next_quote(&mut rx).await;
    // A second drain's read would have been made by now.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(reads(), 1);
}

/// The book is quiet and the socket pushes nothing; the interval's reads
/// fail. Neither is a sign of a socket that does not serve.
#[tokio::test]
async fn reads_that_fail_on_a_quiet_book_leave_the_feed_healthy() {
    let server = PubsubServer::serving().await;
    let (_client, _rx, rpc, freshness) = watched(&server).await;

    let reads = || rpc.calls(Method::GetAccountInfo);
    rpc.set_account_info_failure(&instr0_pubkey(), true);
    let before = reads();
    within_passes("three reads failed", || reads() >= before + 3).await;
    // One pass of the watchdog at the least.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(!freshness.is_degraded(&spot()));
    assert_eq!(freshness.reconcile_divergence_count(), 0);
}

/// Mainnet instrument 0 with `book` on top, its level-0 bid of `bid_size`
/// raw.
fn snapshot_with_bid_size(book: (i64, i64), bid_size: i64) -> Vec<u8> {
    let mut bytes = instr_snapshot_with_tob(book.0, book.1);
    bytes[INSTR_HEADER_LEN + 8..INSTR_HEADER_LEN + 16].copy_from_slice(&bid_size.to_le_bytes());
    bytes
}

/// A top of book Nautilus cannot represent is no quote and one ERROR line.
/// `Quantity::new` and `Price::new` panicked on the first three of these, in
/// the task that read it; the last was emitted as a quote.
#[test]
fn a_top_of_book_nautilus_cannot_represent_is_no_quote_and_one_error_line() {
    let quote_and_errors = |bytes: &[u8], size_decs: u32| {
        capture_logs();
        let snap = decode_instr_account(bytes, 1, PROGRAM_VERSION).expect("decodes");
        let quote = snapshot_to_quote(&snap, spot(), 9, 9, size_decs, UnixNanos::default());
        let errors = captured_logs()
            .iter()
            .filter(|(level, _)| *level == log::Level::Error)
            .count();
        (quote.is_some(), errors)
    };
    let book = instr_snapshot_with_tob(BOOK_ONE.0, BOOK_ONE.1);
    assert_eq!(quote_and_errors(&book, 9), (true, 0));
    // A size below zero.
    let negative = snapshot_with_bid_size(BOOK_ONE, -1);
    assert_eq!(quote_and_errors(&negative, 9), (false, 1));
    // A size past the largest quantity: 9.2e18 units of a token of 0 decimals.
    let oversized = snapshot_with_bid_size(BOOK_ONE, i64::MAX);
    assert_eq!(quote_and_errors(&oversized, 0), (false, 1));
    // A price past the largest price.
    let overpriced = instr_snapshot_with_tob(BOOK_ONE.0, i64::MAX);
    assert_eq!(quote_and_errors(&overpriced, 9), (false, 1));
    // The raw price Nautilus reads as its error mark. Its checked constructor
    // takes that one value without a range check: the quote was emitted.
    let marked = Price::from_mantissa_exponent_checked(i64::MIN, -9, 9).expect("taken");
    assert!(marked.is_error());
    let error_mark = instr_snapshot_with_tob(i64::MIN, BOOK_ONE.1);
    assert_eq!(quote_and_errors(&error_mark, 9), (false, 1));
}

/// The drain of a subscription went down with the panic: the notifications
/// after it were not read.
#[tokio::test]
async fn the_drain_reads_on_after_a_top_of_book_nautilus_cannot_represent() {
    let server = PubsubServer::serving().await;
    let (_client, mut rx, _rpc, freshness) = watched(&server).await;
    eventually(|| server.account_subscriptions() == 1).await;

    server.notify_account(FIRST_SLOT + 1, &snapshot_with_bid_size(BOOK_TWO, -1));
    within_passes("the notification is read", || {
        freshness.last_slot(&spot()) == Some(FIRST_SLOT + 1)
    })
    .await;

    assert_quote_arrives(&server, &mut rx, FIRST_SLOT + 2, BOOK_TWO).await;
}

/// The reconcile is one task for every subscription. It went down with the
/// panic: no subscription was read again, and none was reported degraded.
#[tokio::test]
async fn the_reconcile_reads_on_after_a_top_of_book_nautilus_cannot_represent() {
    let server = PubsubServer::serving().await;
    let (_client, mut rx, rpc, freshness) = watched(&server).await;

    rpc.set_account(
        &instr0_pubkey(),
        &[FIRST_SLOT + 1],
        snapshot_with_bid_size(BOOK_TWO, -1),
    );
    within_passes("the read is made", || {
        freshness.last_slot(&spot()) == Some(FIRST_SLOT + 1)
    })
    .await;

    // The next pass reads the same prices over a size that is one.
    venue_shows(&rpc, FIRST_SLOT + 2, BOOK_TWO);
    while next_quote(&mut rx).await.bid_price.as_f64() != BOOK_TWO.0 as f64 / 1e9 {}
}

/// On `http` and `ws` the API key and every signed transaction travel in
/// clear, and nothing said so.
#[test]
fn a_transport_built_on_a_plain_scheme_logs_one_notice() {
    capture_logs();
    let warns = || -> Vec<String> {
        captured_logs()
            .into_iter()
            .filter(|(level, _)| *level == log::Level::Warn)
            .map(|(_, text)| text)
            .collect()
    };
    let rpc = |url: &str| {
        DeriverseRpcClient::new(
            url.to_string(),
            PROGRAM_ID.to_string(),
            Commitment::Confirmed,
            15,
            None,
        )
        .expect("an HTTP client");
    };
    let ws = |url: &str| {
        DeriverseRpcSubscriptionClient::new(url.to_string(), Commitment::Confirmed, None)
            .expect("a websocket client");
    };
    rpc("https://rpc.example/v1");
    ws("wss://rpc.example");
    assert_eq!(warns(), Vec::<String>::new(), "on https and wss");
    rpc("http://rpc.example:8899/v1/path-SECRET?token=q-SECRET");
    ws("ws://rpc.example");
    assert_eq!(
        warns(),
        [
            "deriverse: rpc_url is plain http (rpc.example:8899): nothing sent or received \
             on it is encrypted or authenticated",
            "deriverse: ws_url is plain ws (rpc.example): nothing sent or received on it is \
             encrypted or authenticated",
        ]
    );
}

/// Spec §1.9 Hint, §2.1, Invariant 17: `connect` opens the execution
/// client's own websocket and subscribes to the logs that mention the venue
/// program, at the config's commitment. A notification that holds a fill of
/// ours, full (a slot, lines and no cut), is handed over as the socket
/// carried it and applied, with no read of the transaction. The order here
/// came from the read at `connect` and the node holds none under its venue
/// order id, so the entry's report is sent in the event's place.
/// `disconnect` closes the socket.
#[tokio::test]
async fn the_execution_client_applies_the_transaction_its_log_subscription_notifies() {
    use std::str::FromStr;

    use drv_models::log::{log_type, PlaceSwapOrderReport, SpotFillOrderReport};
    use drv_models::new_types::client::ClientId as DrvClientId;
    use nautilus_common::clients::ExecutionClient;
    use nautilus_common::messages::{ExecutionEvent, ExecutionReport};
    use nautilus_model::enums::OrderStatus;

    use common::{
        program_data_lines, script_order_state, signing_key, test_client_with, venue_invocations,
        Seq,
    };
    use deriverse_nt::config::DeriverseExecClientConfig;
    use deriverse_nt::tx::accounts::{resolve_directory, VenueContext};
    use deriverse_nt::tx::keys::signer_pubkey;

    let server = PubsubServer::serving().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let program_id = solana_pubkey::Pubkey::from_str(PROGRAM_ID).expect("program id");
    let dir = resolve_directory(&ScriptedRpc::mainnet(), &program_id, PROGRAM_VERSION)
        .await
        .expect("directory");
    let primary = VenueContext::new(dir, signer_pubkey(&signing_key()))
        .client_primary
        .to_string();
    // Our bid 700 rests for 0.06 at 76.72.
    script_order_state(
        &rpc,
        &primary,
        900,
        5_000,
        &[(700, 0, 60_000_000, 76_720_000_000)],
    );
    let config = DeriverseExecClientConfig {
        ws_url: Some(server.url.clone()),
        ..Default::default()
    };
    let (mut client, mut rx, _cache) = test_client_with(rpc.clone(), config);
    client.connect().await.expect("connect");
    within_passes("the log subscription", || {
        server.logs_subscriptions().len() == 1
    })
    .await;
    assert_eq!(
        server.logs_subscriptions(),
        [json!([{"mentions": [PROGRAM_ID]}, {"commitment": "confirmed"}])]
    );
    assert_eq!(server.account_subscriptions(), 0);

    // Another party's swap fills 0.01 of it.
    let head = PlaceSwapOrderReport {
        tag: log_type::SWAP_ORDER,
        seq_no: 5_000,
        ..Default::default()
    };
    let fill = SpotFillOrderReport {
        tag: log_type::SPOT_FILL_ORDER,
        client_id: DrvClientId(65),
        order_id: 700,
        qty: 10_000_000,
        price: 76_720_000_000,
        seq_no: 5_001,
        ..Default::default()
    };
    let logs = program_data_lines(&[bytemuck::bytes_of(&head), bytemuck::bytes_of(&fill)]);
    let read = (905, None, logs.clone(), venue_invocations(&logs));
    rpc.set_transaction("SWAP", Seq::of([Some(read)]));
    server.notify_logs(905, "SWAP", &logs);

    let report = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match rx.recv().await.expect("open channel") {
                ExecutionEvent::Report(ExecutionReport::Order(report)) => return report,
                _ => continue,
            }
        }
    })
    .await
    .expect("the entry's report within 10 s");
    assert_eq!(
        (
            report.venue_order_id.as_str(),
            report.order_status,
            report.filled_qty.to_string().as_str()
        ),
        ("0-700", OrderStatus::PartiallyFilled, "0.010000000")
    );
    assert_eq!(rpc.transaction_calls(), Vec::<String>::new());

    assert_eq!(server.open(), 1);
    client.disconnect().await.expect("disconnect");
    within_passes("the socket closes", || server.open() == 0).await;
}
