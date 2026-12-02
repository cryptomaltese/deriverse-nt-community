//! Solana WS subscription client (spec §2.1): lean tokio-tungstenite per
//! socket (in-repo Extended/Pacifica pattern), resubscribe-on-connect,
//! `last_text_at` staleness guard. In-band JSON-RPC error replies are an
//! owned frame class: a subscription bounce logs LOUD and triggers a
//! resubscribe — never dropped on the floor (spec §2.1).
//!
//! Truth model (Invariant 3/4): everything on this socket is a latency
//! hint. Account notifications feed the QuoteTick path but are reconciled
//! by REST; `logsSubscribe` never creates an order event by itself.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::common::enums::Commitment;
use crate::rpc::http::decode_account_data;
use crate::rpc::{endpoint_text, ApiKey, API_KEY_HEADER, ENDPOINT_TEXT_CHARS};

/// One `accountNotification` (full current-state snapshot — no delta
/// variant exists on this API).
#[derive(Clone, Debug)]
pub struct AccountNotification {
    pub slot: u64,
    pub bytes: Vec<u8>,
}

/// One `logsNotification`.
#[derive(Clone, Debug)]
pub struct LogsNotification {
    pub slot: u64,
    pub signature: String,
    pub logs: Vec<String>,
}

#[derive(Clone)]
enum SubSink {
    Account(mpsc::UnboundedSender<AccountNotification>),
    Logs(mpsc::UnboundedSender<LogsNotification>),
    Slot(mpsc::UnboundedSender<u64>),
}

#[derive(Clone)]
struct SubSpec {
    kind: SubKind,
    sink: SubSink,
}

#[derive(Clone, Debug, PartialEq)]
enum SubKind {
    Account { pubkey: String },
    Logs { program_id: String },
    Slot,
}

impl SubKind {
    fn request(&self, id: u64, commitment: Commitment) -> Value {
        match self {
            Self::Account { pubkey } => json!({
                "jsonrpc": "2.0", "id": id, "method": "accountSubscribe",
                "params": [pubkey, {"encoding": "base64+zstd", "commitment": commitment.as_str()}],
            }),
            Self::Logs { program_id } => json!({
                "jsonrpc": "2.0", "id": id, "method": "logsSubscribe",
                "params": [{"mentions": [program_id]}, {"commitment": commitment.as_str()}],
            }),
            Self::Slot => json!({
                "jsonrpc": "2.0", "id": id, "method": "slotSubscribe", "params": [],
            }),
        }
    }
}

/// Shared registry: specs survive reconnects; (pending request id |
/// live server subscription id) → registry index.
#[derive(Default)]
struct Registry {
    specs: Vec<SubSpec>,
    pending: std::collections::HashMap<u64, usize>, // request id → spec idx
    live: std::collections::HashMap<u64, usize>,    // server sub id → spec idx
    /// The newest slot a slot notification of this socket has named; 0
    /// before the first.
    newest_slot: u64,
}

impl Registry {
    /// A fresh socket: every mapping of the one before is void, and so is
    /// the newest slot it named.
    fn new_socket(&mut self) {
        self.pending.clear();
        self.live.clear();
        self.newest_slot = 0;
    }

    /// Specs with neither a live subscription nor an in-flight request —
    /// newly registered or bounced — that a (re)subscribe pass must send.
    fn unsubscribed(&self) -> Vec<usize> {
        (0..self.specs.len())
            .filter(|idx| {
                !self.live.values().any(|i| i == idx) && !self.pending.values().any(|i| i == idx)
            })
            .collect()
    }
}

pub struct DeriverseRpcSubscriptionClient {
    ws_url: String,
    commitment: Commitment,
    /// Sent as a header of every websocket handshake.
    api_key: Option<ApiKey>,
    registry: Arc<Mutex<Registry>>,
    /// Wakes the actor to (re)send subscribe frames for new specs.
    resubscribe: Arc<tokio::sync::Notify>,
    cancel: CancellationToken,
    started: AtomicBool,
}

impl DeriverseRpcSubscriptionClient {
    /// `Err` when `ws_url` is not an absolute `ws` or `wss` URL.
    pub fn new(
        ws_url: String,
        commitment: Commitment,
        api_key: Option<ApiKey>,
    ) -> anyhow::Result<Self> {
        let host = super::endpoint_host("ws_url", &ws_url, super::WS_SCHEMES)?;
        super::warn_plain_scheme("ws_url", &ws_url, &host);
        Ok(Self {
            ws_url,
            commitment,
            api_key,
            registry: Arc::new(Mutex::new(Registry::default())),
            resubscribe: Arc::new(tokio::sync::Notify::new()),
            cancel: CancellationToken::new(),
            started: AtomicBool::new(false),
        })
    }

    fn register(&self, kind: SubKind, sink: SubSink) {
        self.registry
            .lock()
            .expect("ws registry lock")
            .specs
            .push(SubSpec { kind, sink });
        self.resubscribe.notify_one();
    }

    #[must_use]
    pub fn account_subscribe(
        &self,
        pubkey: String,
    ) -> mpsc::UnboundedReceiver<AccountNotification> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.register(SubKind::Account { pubkey }, SubSink::Account(tx));
        rx
    }

    #[must_use]
    pub fn logs_subscribe(&self, program_id: String) -> mpsc::UnboundedReceiver<LogsNotification> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.register(SubKind::Logs { program_id }, SubSink::Logs(tx));
        rx
    }

    #[must_use]
    pub fn slot_subscribe(&self) -> mpsc::UnboundedReceiver<u64> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.register(SubKind::Slot, SubSink::Slot(tx));
        rx
    }

    /// Spawn the connect/reconnect actor onto the ambient tokio runtime.
    /// A client runs one actor: after `disconnect` it does not start again
    /// (the data client builds a new client per session).
    pub fn connect(&self) {
        if self.started.swap(true, Ordering::AcqRel) {
            return;
        }
        let ws_url = self.ws_url.clone();
        let api_key = self.api_key.clone();
        let commitment = self.commitment;
        let registry = Arc::clone(&self.registry);
        let resubscribe = Arc::clone(&self.resubscribe);
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let mut delay = RECONNECT_DELAY_MIN;
            loop {
                let began = tokio::time::Instant::now();
                let end = run_session(
                    &ws_url,
                    api_key.as_ref(),
                    commitment,
                    &registry,
                    &resubscribe,
                    &cancel,
                )
                .await;
                if end == SessionEnd::Cancelled {
                    break;
                }
                if end == SessionEnd::Dropped && began.elapsed() >= RECONNECT_DELAY_MAX {
                    delay = RECONNECT_DELAY_MIN;
                }
                log::warn!("deriverse ws: reconnecting in {} ms", delay.as_millis());
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep(delay) => {}
                }
                delay = (delay * 2).min(RECONNECT_DELAY_MAX);
            }
            log::debug!("deriverse ws actor stopped");
        });
    }

    /// Stop the actor and close its socket.
    pub fn disconnect(&self) {
        self.cancel.cancel();
    }
}

/// Delay before the first reconnect. It doubles after every session, up to
/// [`RECONNECT_DELAY_MAX`], and returns here after a session whose socket
/// came up and that lasted that long: a connect that fails, and a socket
/// the peer drops sooner, count as failed attempts.
const RECONNECT_DELAY_MIN: Duration = Duration::from_millis(250);
const RECONNECT_DELAY_MAX: Duration = Duration::from_secs(10);
/// The longest one connect (TCP, TLS and the upgrade) may take. A peer that
/// accepts and never answers the upgrade ends here, a failed connect.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How far past the newest slot notification of its socket an account
/// notification's slot may be (spec §2.1). On the venue's endpoint none was
/// past it at all (2026-12-02, 394 notifications in 100 s: at that slot at
/// `processed`, 1 to 3 slots behind it at `confirmed`). No other endpoint
/// was measured.
const SLOT_LEAD_MAX: u64 = 150;

#[derive(Debug, PartialEq, Eq)]
enum SessionEnd {
    /// `disconnect` was called; the socket, or the connect in progress,
    /// is closed.
    Cancelled,
    /// No socket came up: the connect failed or went unanswered for
    /// [`CONNECT_TIMEOUT`]. Never a session that lasted, however long the
    /// connect took.
    ConnectFailed,
    /// The socket ended, erred or went stale.
    Dropped,
}

/// One socket, from connect to its end: subscribe every registered spec,
/// then route frames until the socket ends or `cancel` fires.
async fn run_session(
    ws_url: &str,
    api_key: Option<&ApiKey>,
    commitment: Commitment,
    registry: &Arc<Mutex<Registry>>,
    resubscribe: &tokio::sync::Notify,
    cancel: &CancellationToken,
) -> SessionEnd {
    let mut request = match ws_url.into_client_request() {
        Ok(request) => request,
        Err(e) => {
            log::error!("deriverse ws url: {e}");
            return SessionEnd::ConnectFailed;
        }
    };
    if let Some(key) = api_key {
        let mut value = HeaderValue::from_str(key.expose()).expect("an ApiKey is visible ASCII");
        value.set_sensitive(true);
        request.headers_mut().insert(API_KEY_HEADER, value);
    }
    let connect = tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(request));
    // `cancel` first: a connect that completes as the session ends must not
    // go on to subscribe.
    let mut socket = tokio::select! {
        biased;
        () = cancel.cancelled() => return SessionEnd::Cancelled,
        connected = connect => match connected {
            Ok(Ok((socket, _resp))) => socket,
            Ok(Err(e)) => {
                log::error!("deriverse ws connect failed: {e}");
                return SessionEnd::ConnectFailed;
            }
            Err(_) => {
                log::error!(
                    "deriverse ws connect: no answer in {} s",
                    CONNECT_TIMEOUT.as_secs()
                );
                return SessionEnd::ConnectFailed;
            }
        },
    };
    let mut next_id: u64 = 1;
    registry.lock().expect("ws registry lock").new_socket();
    // Every send below is given up when the session ends (Invariant 18): a
    // peer that reads nothing holds a send for as long as it likes. The
    // socket is then dropped as it is.
    match cancel
        .run_until_cancelled(resend_all(&mut socket, registry, commitment, &mut next_id))
        .await
    {
        None => return SessionEnd::Cancelled,
        Some(Err(_)) => return SessionEnd::Dropped,
        Some(Ok(())) => {}
    }
    let mut last_text_at = tokio::time::Instant::now();
    let mut staleness = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                // The close frame goes out if the socket takes it at once.
                let _ = socket.close(None).now_or_never();
                return SessionEnd::Cancelled;
            }
            () = resubscribe.notified() => {
                match cancel
                    .run_until_cancelled(resend_unsubscribed(&mut socket, registry, commitment, &mut next_id))
                    .await
                {
                    None => return SessionEnd::Cancelled,
                    Some(Err(_)) => return SessionEnd::Dropped,
                    Some(Ok(())) => {}
                }
            }
            _ = staleness.tick() => {
                // slotSubscribe ticks once a slot (about 4.7 a second at
                // a 214 ms slot); >30s of silence on a socket carrying any
                // subscription = dead feed.
                let has_subs = !registry.lock().expect("ws registry lock").specs.is_empty();
                if has_subs && last_text_at.elapsed() > Duration::from_secs(30) {
                    log::error!("deriverse ws stale (>30s no frames) — reconnecting");
                    return match cancel.run_until_cancelled(socket.close(None)).await {
                        None => SessionEnd::Cancelled,
                        Some(_) => SessionEnd::Dropped,
                    };
                }
                // Periodic retry of bounced subscriptions: an
                // in-band error reply leaves the spec neither
                // live nor pending, and nothing else nudges it
                // on a healthy socket (the resubscribe Notify
                // only fires on register()). Tick cadence bounds
                // the retry rate — no hot loop against a
                // persistently bouncing server.
                match cancel
                    .run_until_cancelled(resend_unsubscribed(&mut socket, registry, commitment, &mut next_id))
                    .await
                {
                    None => return SessionEnd::Cancelled,
                    Some(Err(_)) => return SessionEnd::Dropped,
                    Some(Ok(())) => {}
                }
            }
            frame = socket.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        last_text_at = tokio::time::Instant::now();
                        handle_text(&text, registry);
                    }
                    Some(Ok(Message::Ping(p))) => {
                        if cancel.run_until_cancelled(socket.send(Message::Pong(p))).await.is_none() {
                            return SessionEnd::Cancelled;
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => { log::error!("deriverse ws error: {e}"); return SessionEnd::Dropped; }
                    None => { log::warn!("deriverse ws closed by peer"); return SessionEnd::Dropped; }
                }
            }
        }
    }
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn send_subscribe(
    socket: &mut Socket,
    registry: &Arc<Mutex<Registry>>,
    commitment: Commitment,
    next_id: &mut u64,
    idx: usize,
) -> anyhow::Result<()> {
    let req = {
        let mut reg = registry.lock().expect("ws registry lock");
        let id = *next_id;
        *next_id += 1;
        reg.pending.insert(id, idx);
        reg.specs[idx].kind.request(id, commitment)
    };
    socket
        .send(Message::Text(req.to_string().into()))
        .await
        .map_err(|e| anyhow::anyhow!("ws send: {e}"))
}

async fn resend_all(
    socket: &mut Socket,
    registry: &Arc<Mutex<Registry>>,
    commitment: Commitment,
    next_id: &mut u64,
) -> anyhow::Result<()> {
    let n = registry.lock().expect("ws registry lock").specs.len();
    for idx in 0..n {
        send_subscribe(socket, registry, commitment, next_id, idx).await?;
    }
    Ok(())
}

async fn resend_unsubscribed(
    socket: &mut Socket,
    registry: &Arc<Mutex<Registry>>,
    commitment: Commitment,
    next_id: &mut u64,
) -> anyhow::Result<()> {
    let todo: Vec<usize> = registry.lock().expect("ws registry lock").unsubscribed();
    for idx in todo {
        send_subscribe(socket, registry, commitment, next_id, idx).await?;
    }
    Ok(())
}

/// Pure frame router (unit-tested): subscribe confirmations, in-band error
/// replies (LOUD + rearm), and the three notification kinds.
fn handle_text(text: &str, registry: &Arc<Mutex<Registry>>) {
    let Ok(v) = serde_json::from_str::<Value>(text) else {
        log::warn!("deriverse ws: non-JSON frame");
        return;
    };
    // Reply to a subscribe request?
    if let Some(id) = v.get("id").and_then(Value::as_u64) {
        let mut reg = registry.lock().expect("ws registry lock");
        let Some(idx) = reg.pending.remove(&id) else {
            return;
        };
        if let Some(err) = v.get("error") {
            // Owned frame class: subscription bounce ⇒ loud error; the spec
            // survives in the registry (neither live nor pending), so the
            // actor's periodic retry tick — or the next reconnect — resends
            // it (Registry::unsubscribed selects it).
            log::error!(
                "deriverse ws subscription bounced (spec {:?}): {}",
                reg.specs[idx].kind,
                endpoint_text([&*err.to_string()], ENDPOINT_TEXT_CHARS)
            );
            return;
        }
        if let Some(sub_id) = v.get("result").and_then(Value::as_u64) {
            reg.live.insert(sub_id, idx);
        }
        return;
    }
    // Notification?
    let method = v.get("method").and_then(Value::as_str).unwrap_or_default();
    let params = &v["params"];
    let Some(sub_id) = params.get("subscription").and_then(Value::as_u64) else {
        return;
    };
    let (sink, newest_slot) = {
        let reg = registry.lock().expect("ws registry lock");
        let sink = reg
            .live
            .get(&sub_id)
            .map(|idx| reg.specs[*idx].sink.clone());
        (sink, reg.newest_slot)
    };
    let Some(sink) = sink else {
        log::warn!("deriverse ws: notification for unknown subscription {sub_id}");
        return;
    };
    match (method, sink) {
        ("accountNotification", SubSink::Account(tx)) => {
            let result = &params["result"];
            let slot = result["context"]["slot"].as_u64().unwrap_or_default();
            // A slot the chain is nowhere near would be the instrument's
            // newest for good: every later quote and read of it stale.
            if newest_slot > 0 && slot > newest_slot.saturating_add(SLOT_LEAD_MAX) {
                log::error!(
                    "deriverse ws: account notification at slot {slot}, more than \
                     {SLOT_LEAD_MAX} past the socket's newest slot notification \
                     ({newest_slot}): dropped"
                );
                return;
            }
            match decode_account_data(&result["value"]["data"]) {
                Ok(bytes) => {
                    let _ = tx.send(AccountNotification { slot, bytes });
                }
                Err(e) => log::error!("deriverse ws account data decode: {e}"),
            }
        }
        ("logsNotification", SubSink::Logs(tx)) => {
            let result = &params["result"];
            let slot = result["context"]["slot"].as_u64().unwrap_or_default();
            let value = &result["value"];
            let text = |text: &str| endpoint_text([text], ENDPOINT_TEXT_CHARS);
            let _ = tx.send(LogsNotification {
                slot,
                signature: text(value["signature"].as_str().unwrap_or_default()),
                logs: value["logs"]
                    .as_array()
                    .map(|a| a.iter().filter_map(Value::as_str).map(text).collect())
                    .unwrap_or_default(),
            });
        }
        ("slotNotification", SubSink::Slot(tx)) => {
            if let Some(slot) = params["result"]["slot"].as_u64() {
                let mut reg = registry.lock().expect("ws registry lock");
                reg.newest_slot = reg.newest_slot.max(slot);
                drop(reg);
                let _ = tx.send(slot);
            }
        }
        (m, _) => log::warn!(
            "deriverse ws: sink/method mismatch for {}",
            endpoint_text([m], ENDPOINT_TEXT_CHARS)
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;

    fn client_with_account_sub() -> (
        DeriverseRpcSubscriptionClient,
        mpsc::UnboundedReceiver<AccountNotification>,
    ) {
        let client = DeriverseRpcSubscriptionClient::new(
            "wss://unused.invalid".to_string(),
            Commitment::Confirmed,
            None,
        )
        .expect("client");
        let rx = client.account_subscribe("SomePubkey".to_string());
        (client, rx)
    }

    #[test]
    fn subscribe_confirmation_then_notification_routes() {
        let (client, mut rx) = client_with_account_sub();
        // Simulate the actor's request-id bookkeeping.
        client.registry.lock().unwrap().pending.insert(1, 0);
        handle_text(
            r#"{"jsonrpc":"2.0","id":1,"result":5551}"#,
            &client.registry,
        );
        let b64 = base64::engine::general_purpose::STANDARD.encode(b"payload");
        let frame = format!(
            r#"{{"jsonrpc":"2.0","method":"accountNotification","params":{{"subscription":5551,"result":{{"context":{{"slot":361000123}},"value":{{"data":["{b64}","base64"]}}}}}}}}"#
        );
        handle_text(&frame, &client.registry);
        let n = rx.try_recv().expect("notification routed");
        assert_eq!(n.slot, 361_000_123);
        assert_eq!(n.bytes, b"payload");
    }

    #[test]
    fn error_reply_is_loud_but_keeps_spec_registered() {
        let (client, mut rx) = client_with_account_sub();
        client.registry.lock().unwrap().pending.insert(1, 0);
        handle_text(
            r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"Invalid params"}}"#,
            &client.registry,
        );
        let reg = client.registry.lock().unwrap();
        assert_eq!(reg.specs.len(), 1, "spec survives for resubscribe");
        assert!(reg.live.is_empty());
        drop(reg);
        assert!(rx.try_recv().is_err(), "no notification fabricated");
    }

    /// M1b gate (#67 item 3): a bounced subscription must be picked up by the
    /// periodic retry — nothing else nudges it on a healthy socket.
    #[test]
    fn bounced_subscription_is_selected_for_periodic_retry() {
        let (client, _rx) = client_with_account_sub();
        client.registry.lock().unwrap().pending.insert(1, 0);
        handle_text(
            r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"Invalid params"}}"#,
            &client.registry,
        );
        let reg = client.registry.lock().unwrap();
        assert_eq!(
            reg.unsubscribed(),
            vec![0],
            "bounced spec (neither live nor pending) must be selected for resubscribe"
        );
    }

    #[test]
    fn live_and_pending_specs_are_not_reselected() {
        let (client, _rx) = client_with_account_sub();
        {
            // In-flight request: not reselected (a duplicate would double-subscribe).
            let mut reg = client.registry.lock().unwrap();
            reg.pending.insert(1, 0);
            assert!(reg.unsubscribed().is_empty());
        }
        // Confirmed live: not reselected.
        handle_text(
            r#"{"jsonrpc":"2.0","id":1,"result":5551}"#,
            &client.registry,
        );
        let reg = client.registry.lock().unwrap();
        assert!(reg.pending.is_empty());
        assert_eq!(reg.live.len(), 1);
        assert!(reg.unsubscribed().is_empty());
    }

    #[test]
    fn slot_notifications_route() {
        let client = DeriverseRpcSubscriptionClient::new(
            "wss://unused.invalid".to_string(),
            Commitment::Confirmed,
            None,
        )
        .expect("client");
        let mut rx = client.slot_subscribe();
        client.registry.lock().unwrap().pending.insert(1, 0);
        handle_text(r#"{"id":1,"result":9}"#, &client.registry);
        handle_text(
            r#"{"method":"slotNotification","params":{"subscription":9,"result":{"parent":1,"root":1,"slot":361000200}}}"#,
            &client.registry,
        );
        assert_eq!(rx.try_recv().unwrap(), 361_000_200);
    }

    /// A client with one subscription, connecting to a listener of this
    /// test's: the peer decides when, and whether, the upgrade is answered.
    async fn connecting_client() -> (
        DeriverseRpcSubscriptionClient,
        tokio::net::TcpListener,
        mpsc::UnboundedReceiver<u64>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let client = DeriverseRpcSubscriptionClient::new(
            format!("ws://{}", listener.local_addr().expect("addr")),
            Commitment::Confirmed,
            None,
        )
        .expect("client");
        let slots = client.slot_subscribe();
        client.connect();
        (client, listener, slots)
    }

    /// The peer answers the upgrade only after `disconnect`: an actor still
    /// inside its connect would finish it and subscribe on a session that
    /// has ended.
    #[tokio::test]
    async fn disconnect_during_the_handshake_ends_the_actor_before_it_subscribes() {
        let (client, listener, _slots) = connecting_client().await;
        let (tcp, _) = listener.accept().await.expect("accept");
        client.disconnect();
        let Ok(mut socket) = tokio_tungstenite::accept_async(tcp).await else {
            return; // the client had gone before the upgrade
        };
        let frame = tokio::time::timeout(Duration::from_secs(1), socket.next()).await;
        assert!(
            !matches!(frame, Ok(Some(Ok(Message::Text(_))))),
            "a frame was sent after disconnect: {frame:?}"
        );
    }

    /// The peer accepts TCP and never answers the upgrade. On the paused
    /// clock every wait ends as soon as the runtime is idle, at its exact
    /// length: the actor's connect bound, then its reconnect delay, and
    /// this test's 60 s last. An unanswered connect is a failed attempt:
    /// the delay after the second is twice the delay after the first.
    #[tokio::test(start_paused = true)]
    async fn a_connect_the_peer_never_answers_is_abandoned_and_retried_with_a_growing_delay() {
        let (client, listener, _slots) = connecting_client().await;
        let mut held = Vec::new();
        let mut accepted_at = Vec::new();
        for nth in 1..=3 {
            let accepted = tokio::time::timeout(Duration::from_secs(60), listener.accept()).await;
            let Ok(socket) = accepted else {
                panic!("no connect number {nth} in 60 s: the actor is parked in the one before");
            };
            held.push(socket.expect("accept"));
            accepted_at.push(tokio::time::Instant::now());
        }
        client.disconnect();
        assert_eq!(
            [
                accepted_at[1] - accepted_at[0],
                accepted_at[2] - accepted_at[1]
            ],
            [
                CONNECT_TIMEOUT + RECONNECT_DELAY_MIN,
                CONNECT_TIMEOUT + 2 * RECONNECT_DELAY_MIN
            ]
        );
    }

    /// A client whose slot subscription (server id 9) and account
    /// subscription (server id 5551) are confirmed.
    fn client_with_slot_and_account_subs() -> (
        DeriverseRpcSubscriptionClient,
        mpsc::UnboundedReceiver<u64>,
        mpsc::UnboundedReceiver<AccountNotification>,
    ) {
        let client = DeriverseRpcSubscriptionClient::new(
            "wss://unused.invalid".to_string(),
            Commitment::Confirmed,
            None,
        )
        .expect("client");
        let slots = client.slot_subscribe();
        let accounts = client.account_subscribe("SomePubkey".to_string());
        {
            let mut reg = client.registry.lock().unwrap();
            reg.pending.insert(1, 0);
            reg.pending.insert(2, 1);
        }
        handle_text(r#"{"id":1,"result":9}"#, &client.registry);
        handle_text(r#"{"id":2,"result":5551}"#, &client.registry);
        (client, slots, accounts)
    }

    fn slot_frame(slot: u64) -> String {
        format!(
            r#"{{"method":"slotNotification","params":{{"subscription":9,"result":{{"parent":1,"root":1,"slot":{slot}}}}}}}"#
        )
    }

    fn account_frame(slot: u64) -> String {
        let b64 = base64::engine::general_purpose::STANDARD.encode(b"payload");
        format!(
            r#"{{"method":"accountNotification","params":{{"subscription":5551,"result":{{"context":{{"slot":{slot}}},"value":{{"data":["{b64}","base64"]}}}}}}}}"#
        )
    }

    /// A notification that named a far-future slot was routed: it became
    /// the instrument's `last_slot`, and every later quote and read of that
    /// instrument was stale.
    #[test]
    fn an_account_notification_far_past_the_slot_stream_is_dropped() {
        let (client, _slots, mut accounts) = client_with_slot_and_account_subs();
        handle_text(&slot_frame(361_000_200), &client.registry);
        handle_text(&account_frame(u64::MAX), &client.registry);
        assert!(
            accounts.try_recv().is_err(),
            "a slot the slot stream is nowhere near was routed"
        );
        handle_text(&account_frame(361_000_200), &client.registry);
        let routed = accounts.try_recv().expect("at the slot stream's newest");
        assert_eq!(routed.slot, 361_000_200);
    }

    #[test]
    fn a_logs_notification_is_carried_as_endpoint_text() {
        let client = DeriverseRpcSubscriptionClient::new(
            "wss://unused.invalid".to_string(),
            Commitment::Confirmed,
            None,
        )
        .expect("client");
        let mut rx = client.logs_subscribe("Program".to_string());
        client.registry.lock().unwrap().pending.insert(1, 0);
        handle_text(r#"{"id":1,"result":3}"#, &client.registry);
        handle_text(
            r#"{"method":"logsNotification","params":{"subscription":3,"result":{"context":{"slot":5},"value":{"signature":"sig\u001b[31m","logs":["one\ntwo"]}}}}"#,
            &client.registry,
        );
        let n = rx.try_recv().expect("routed");
        assert_eq!(
            (n.signature.as_str(), n.logs.as_slice()),
            (r"sig\u{1b}[31m", [r"one\ntwo".to_string()].as_slice())
        );
    }

    /// The bound is the slot stream's newest plus [`SLOT_LEAD_MAX`].
    #[test]
    fn an_account_notification_is_routed_up_to_the_lead_and_not_one_slot_past_it() {
        let (client, _slots, mut accounts) = client_with_slot_and_account_subs();
        handle_text(&slot_frame(1_000), &client.registry);
        handle_text(&slot_frame(900), &client.registry); // not the newest
        handle_text(&account_frame(1_000 + SLOT_LEAD_MAX), &client.registry);
        assert_eq!(
            accounts.try_recv().expect("at the lead").slot,
            1_000 + SLOT_LEAD_MAX
        );
        handle_text(&account_frame(1_001 + SLOT_LEAD_MAX), &client.registry);
        assert!(accounts.try_recv().is_err(), "one slot past the lead");
    }

    /// After a gap the socket before named slots far behind the chain: held
    /// against them, the new socket's first notification would be dropped.
    #[test]
    fn a_new_socket_is_not_held_against_the_slots_of_the_one_before() {
        let (client, _slots, mut accounts) = client_with_slot_and_account_subs();
        handle_text(&slot_frame(1_000), &client.registry);
        client.registry.lock().unwrap().new_socket();
        {
            let mut reg = client.registry.lock().unwrap();
            reg.live.insert(5551, 1);
        }
        handle_text(&account_frame(2_000_000), &client.registry);
        assert_eq!(accounts.try_recv().expect("routed").slot, 2_000_000);
    }

    /// A notification can come ahead of its socket's first slot
    /// notification: there is no slot to hold it against yet.
    #[test]
    fn a_socket_that_has_named_no_slot_bounds_no_notification() {
        let (client, _slots, mut accounts) = client_with_slot_and_account_subs();
        handle_text(&account_frame(361_000_200), &client.registry);
        assert_eq!(accounts.try_recv().expect("routed").slot, 361_000_200);
    }

    /// The peer upgrades and then reads nothing, and the client holds more
    /// subscribe requests than the connection takes: the resubscribe pass
    /// waits on a send. `disconnect` ended the loop at its next wait, and
    /// that send was not one: the actor and its socket outlived the session.
    #[tokio::test]
    async fn disconnect_ends_a_session_whose_resubscribe_pass_the_peer_does_not_read() {
        const SUBSCRIPTIONS: usize = 10_000;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let client = DeriverseRpcSubscriptionClient::new(
            format!("ws://{}", listener.local_addr().expect("addr")),
            Commitment::Confirmed,
            None,
        )
        .expect("client");
        // 2 kB a request, 20 MB in all.
        let _held: Vec<_> = (0..SUBSCRIPTIONS)
            .map(|i| client.account_subscribe(format!("{i:0>2000}")))
            .collect();
        client.connect();
        let (tcp, _) = listener.accept().await.expect("accept");
        let _unread = tokio_tungstenite::accept_async(tcp).await.expect("upgrade");
        // A request is pending from the moment its send begins: the pass has
        // stalled once that count stops growing.
        let pending = || client.registry.lock().unwrap().pending.len();
        let mut sent = 0;
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let now = pending();
            if now > 0 && now == sent {
                break;
            }
            sent = now;
        }
        assert!(
            sent < SUBSCRIPTIONS,
            "the connection took every request: the pass never waited"
        );
        client.disconnect();
        // The actor holds the registry until it ends.
        let ended = async {
            while Arc::strong_count(&client.registry) > 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        assert!(
            tokio::time::timeout(Duration::from_secs(2), ended)
                .await
                .is_ok(),
            "the actor outlived disconnect, waiting on a send of the pass"
        );
    }

    #[test]
    fn unknown_subscription_is_dropped_quietly() {
        let (client, mut rx) = client_with_account_sub();
        handle_text(
            r#"{"method":"accountNotification","params":{"subscription":404,"result":{"context":{"slot":1},"value":{"data":["","base64"]}}}}"#,
            &client.registry,
        );
        assert!(rx.try_recv().is_err());
    }
}
