//! The directory reads of a node's two clients, each built from its config
//! alone, against a local HTTP endpoint that counts what it is asked.
//! - Both on one endpoint make one program scan.
//! - A client at another commitment level makes its own.

mod common;

use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

use base64::Engine as _;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use nautilus_common::cache::{Cache, CacheView};
use nautilus_common::clients::{DataClient, ExecutionClient};
use nautilus_common::live::runner::{replace_data_event_sender, replace_exec_event_sender};
use nautilus_model::identifiers::ClientId;

use deriverse_nt::common::enums::Commitment;
use deriverse_nt::config::{DeriverseDataClientConfig, DeriverseExecClientConfig};
use deriverse_nt::data::DeriverseDataClient;
use deriverse_nt::execution::DeriverseExecutionClient;
use deriverse_nt::factories::DeriverseExecutionClientFactory;
use deriverse_nt::rpc::SolanaRpc;

use common::{account_id, signing_key, trader_id, Method, ScriptedRpc};

/// A websocket address nobody listens on: neither `connect` waits for one.
const NO_WS: &str = "ws://127.0.0.1:9";

fn slice_of(config: &Value) -> Option<(u64, u64)> {
    let slice = &config["dataSlice"];
    Some((slice["offset"].as_u64()?, slice["length"].as_u64()?))
}

fn account(bytes: &[u8]) -> Value {
    json!({"data": [base64::engine::general_purpose::STANDARD.encode(bytes), "base64"]})
}

/// `rpc`'s answer to one JSON-RPC read.
async fn answer(rpc: &ScriptedRpc, request: &Value) -> Value {
    let params = &request["params"];
    match request["method"].as_str().expect("method") {
        "getProgramAccounts" => {
            let bytes = params[1]["filters"][0]["memcmp"]["bytes"].as_str();
            let rows = rpc
                .get_program_accounts(bytes.expect("memcmp"), slice_of(&params[1]))
                .await
                .expect("scan");
            rows.iter()
                .map(|(pubkey, bytes)| json!({"pubkey": pubkey, "account": account(bytes)}))
                .collect()
        }
        "getMultipleAccounts" => {
            let keys: Vec<String> = serde_json::from_value(params[0].clone()).expect("keys");
            let (slot, rows) = rpc.get_multiple_accounts(&keys).await.expect("accounts");
            let value: Vec<_> = rows.iter().map(|b| b.as_deref().map(account)).collect();
            json!({"context": {"slot": slot}, "value": value})
        }
        "getAccountInfo" => {
            let key = params[0].as_str().expect("key");
            let read = rpc.get_account_info(key, slice_of(&params[1])).await;
            let (slot, bytes) = read.expect("account").unzip();
            json!({"context": {"slot": slot}, "value": bytes.as_deref().map(account)})
        }
        method => panic!("{method} is not scripted"),
    }
}

/// Answer the requests of one connection until its peer closes it.
async fn serve(mut socket: TcpStream, rpc: Arc<ScriptedRpc>) {
    let mut read = Vec::new();
    loop {
        let head = loop {
            if let Some(at) = read.windows(4).position(|w| w == b"\r\n\r\n") {
                break at + 4;
            }
            if socket.read_buf(&mut read).await.unwrap_or(0) == 0 {
                return;
            }
        };
        let headers = String::from_utf8_lossy(&read[..head]).to_ascii_lowercase();
        let length: usize = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .map_or(0, |v| v.trim().parse().expect("content-length"));
        while read.len() < head + length {
            if socket.read_buf(&mut read).await.unwrap_or(0) == 0 {
                return;
            }
        }
        let request: Value = serde_json::from_slice(&read[head..head + length]).expect("json");
        read.drain(..head + length);
        let result = answer(&rpc, &request).await;
        let body = json!({"jsonrpc": "2.0", "id": request["id"], "result": result}).to_string();
        let reply = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        if socket.write_all(reply.as_bytes()).await.is_err() {
            return;
        }
    }
}

/// The URL of an HTTP endpoint that answers from `rpc`.
async fn endpoint(rpc: &Arc<ScriptedRpc>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let rpc = Arc::clone(rpc);
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(serve(socket, Arc::clone(&rpc)));
        }
    });
    url
}

/// `signing_key()` as a keypair file under the OS temp dir.
fn keypair_file(test: &str) -> PathBuf {
    let key = signing_key();
    let mut bytes = key.to_bytes().to_vec();
    bytes.extend_from_slice(key.verifying_key().as_bytes());
    let path = std::env::temp_dir().join(format!("{}-directory-{test}", std::process::id()));
    std::fs::write(&path, serde_json::to_string(&bytes).expect("json")).expect("write");
    path
}

/// The program scans a node's data client, at `data`, then its execution
/// client, at `Confirmed`, make as they connect to one endpoint.
async fn scans(test: &str, data: Commitment) -> u64 {
    let (data_events, _data_rx) = tokio::sync::mpsc::unbounded_channel();
    replace_data_event_sender(data_events);
    let (exec_events, _exec_rx) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(exec_events);
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let url = endpoint(&rpc).await;

    let mut data_client = DeriverseDataClient::new(
        ClientId::from("DERIVERSE"),
        DeriverseDataClientConfig {
            rpc_url: Some(url.clone()),
            ws_url: Some(NO_WS.to_owned()),
            commitment: data,
            ..Default::default()
        },
    )
    .expect("data client");
    data_client.connect().await.expect("data connect");

    let keypair = keypair_file(test);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = DeriverseExecutionClientFactory::new(account_id()).core(
        trader_id(),
        "DERIVERSE",
        CacheView::new(cache),
    );
    let mut exec_client = DeriverseExecutionClient::new(
        core,
        DeriverseExecClientConfig {
            rpc_url: Some(url),
            ws_url: Some(NO_WS.to_owned()),
            keypair_path: Some(keypair.clone()),
            commitment: Commitment::Confirmed,
            ..Default::default()
        },
    )
    .expect("execution client");
    exec_client.start().expect("start");
    exec_client.connect().await.expect("execution connect");
    std::fs::remove_file(keypair).expect("remove");
    assert!(data_client.is_connected() && exec_client.is_connected());

    exec_client.disconnect().await.expect("disconnect");
    data_client.disconnect().await.expect("disconnect");
    rpc.calls(Method::GetProgramAccounts)
}

#[tokio::test]
async fn the_two_clients_of_a_node_share_one_program_scan() {
    assert_eq!(scans("one", Commitment::Confirmed).await, 1);
}

#[tokio::test]
async fn a_client_at_another_commitment_level_scans_for_itself() {
    assert_eq!(scans("two", Commitment::Finalized).await, 2);
}
